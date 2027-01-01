using System.Text.Json;
using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public sealed class InvoiceResultProcessor : BackgroundService
{
    private const string ConsumerName = "InvoiceResultProcessor";
    private const string QueueName = "invoice-events";

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ServiceBusClient _client;
    private readonly ILogger<InvoiceResultProcessor> _logger;

    public InvoiceResultProcessor(
        IServiceScopeFactory scopeFactory,
        ServiceBusClient client,
        ILogger<InvoiceResultProcessor> logger)
    {
        _scopeFactory = scopeFactory;
        _client = client;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        await using var processor = _client.CreateProcessor(
            QueueName,
            new ServiceBusProcessorOptions
            {
                AutoCompleteMessages = false,
                MaxConcurrentCalls = 1
            });

        processor.ProcessMessageAsync += ProcessMessageAsync;
        processor.ProcessErrorAsync += args =>
        {
            _logger.LogError(args.Exception, "Invoice result processor error.");
            return Task.CompletedTask;
        };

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

    private async Task ProcessMessageAsync(ProcessMessageEventArgs args)
    {
        var message = args.Message;

        if (message.Subject != "InvoiceGenerated" ||
            !Guid.TryParse(message.MessageId, out var messageId))
        {
            await args.DeadLetterMessageAsync(
                message,
                "InvalidInvoiceEvent");
            return;
        }

        try
        {
            using var document =
                JsonDocument.Parse(message.Body.ToString());

            var orderId = document.RootElement
                .GetProperty("OrderId").GetGuid();

            using var scope = _scopeFactory.CreateScope();

            var db = scope.ServiceProvider
                .GetRequiredService<WriteDbContext>();

            await using var transaction =
                await db.Database.BeginTransactionAsync(
                    System.Data.IsolationLevel.Serializable);

            if (await db.InboxMessages.AnyAsync(x =>
                x.Id == messageId && x.Consumer == ConsumerName))
            {
                await transaction.CommitAsync();
                await args.CompleteMessageAsync(message);
                return;
            }

            var saga = await db.SagaStates
                .SingleAsync(x => x.OrderId == orderId);

            var order = await db.Orders
                .SingleAsync(x => x.Id == orderId);

            if (saga.Status == "AwaitingInvoice")
            {
                saga.Status = "Completed";
                saga.UpdatedAtUtc = DateTime.UtcNow;
                order.Status = "Completed";

                var eventId = Guid.NewGuid();

                db.OutboxMessages.Add(new OutboxMessage
                {
                    Id = eventId,
                    EventType = "OrderCompleted",
                    Destination = "order-completed",
                    Payload = JsonSerializer.Serialize(new
                    {
                        EventId = eventId,
                        OrderId = orderId,
                        CompletedAtUtc = DateTime.UtcNow
                    }),
                    CreatedAtUtc = DateTime.UtcNow
                });
            }
            else if (saga.Status is not ("Completed" or "Compensated"))
            {
                throw new InvalidOperationException(
                    $"Unexpected Saga status: {saga.Status}");
            }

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
                "Invoice result processed for Order {OrderId}.",
                orderId);
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Invoice result processing failed.");

            await args.AbandonMessageAsync(message);
        }
    }
}