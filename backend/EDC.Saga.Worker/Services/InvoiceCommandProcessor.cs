using System.Text.Json;
using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public sealed class InvoiceCommandProcessor : BackgroundService
{
    private const string ConsumerName = "InvoiceCommandProcessor";

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ServiceBusClient _client;
    private readonly ILogger<InvoiceCommandProcessor> _logger;

    public InvoiceCommandProcessor(
        IServiceScopeFactory scopeFactory,
        ServiceBusClient client,
        ILogger<InvoiceCommandProcessor> logger)
    {
        _scopeFactory = scopeFactory;
        _client = client;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        await using var processor = _client.CreateProcessor(
            "invoice-commands",
            new ServiceBusProcessorOptions
            {
                AutoCompleteMessages = false,
                MaxConcurrentCalls = 1,
                MaxAutoLockRenewalDuration = TimeSpan.FromMinutes(10)
            });

        processor.ProcessMessageAsync += ProcessMessageAsync;
        processor.ProcessErrorAsync += ProcessErrorAsync;

        await processor.StartProcessingAsync(stoppingToken);

        try
        {
            await Task.Delay(
                Timeout.InfiniteTimeSpan,
                stoppingToken);
        }
        catch (OperationCanceledException)
            when (stoppingToken.IsCancellationRequested)
        {
        }

        await processor.StopProcessingAsync();
    }

    private async Task ProcessMessageAsync(
        ProcessMessageEventArgs args)
    {
        var message = args.Message;

        if (message.Subject != "GenerateInvoiceRequested")
        {
            await args.DeadLetterMessageAsync(
                message,
                "UnsupportedMessageType",
                $"Unexpected subject: {message.Subject}");
            return;
        }

        if (!Guid.TryParse(message.MessageId, out var messageId))
        {
            await args.DeadLetterMessageAsync(
                message,
                "InvalidMessageId");
            return;
        }

        try
        {
            using var scope = _scopeFactory.CreateScope();

            var db = scope.ServiceProvider
                .GetRequiredService<WriteDbContext>();

            var generator = scope.ServiceProvider
                .GetRequiredService<InvoiceGenerator>();

            var processed = await db.InboxMessages.AnyAsync(x =>
                x.Id == messageId &&
                x.Consumer == ConsumerName);

            if (processed)
            {
                await args.CompleteMessageAsync(message);
                return;
            }

            using var document =
                JsonDocument.Parse(message.Body.ToString());

            var orderId = document.RootElement
                .GetProperty("OrderId")
                .GetGuid();

            var order = await db.Orders
                .SingleAsync(x => x.Id == orderId);

            var invoicePath = await generator.GenerateAsync(
                order.Id,
                order.CustomerName,
                order.Amount);

            await using var transaction =
                await db.Database.BeginTransactionAsync();

            var eventId = Guid.NewGuid();

            var invoiceGeneratedEvent = new
            {
                EventId = eventId,
                OrderId = order.Id,
                InvoicePath = invoicePath,
                GeneratedAtUtc = DateTime.UtcNow
            };

            db.OutboxMessages.Add(new OutboxMessage
            {
                Id = eventId,
                EventType = "InvoiceGenerated",
                Destination = "invoice-events",
                Payload = JsonSerializer.Serialize(
                    invoiceGeneratedEvent),
                CreatedAtUtc = DateTime.UtcNow
            });

            db.InboxMessages.Add(new InboxMessage
            {
                Id = messageId,
                Consumer = ConsumerName,
                ProcessedAtUtc = DateTime.UtcNow
            });

            await db.SaveChangesAsync();
            await transaction.CommitAsync();

            await args.CompleteMessageAsync(message);

            _logger.LogInformation(
                "Invoice generated for Order {OrderId}",
                orderId);
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Invoice command processing failed.");

            await args.AbandonMessageAsync(message);
        }
    }

    private Task ProcessErrorAsync(
        ProcessErrorEventArgs args)
    {
        _logger.LogError(
            args.Exception,
            "Invoice processor Service Bus error.");

        return Task.CompletedTask;
    }
}