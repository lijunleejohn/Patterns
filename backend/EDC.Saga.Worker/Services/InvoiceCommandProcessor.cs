using System.Text.Json;
using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public sealed class InvoiceCommandProcessor : BackgroundService
{
    private const string ConsumerName = "InvoiceCommandProcessor";
    private const string QueueName = "invoice-commands";

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ServiceBusClient _client;
    private readonly IConfiguration _configuration;
    private readonly ILogger<InvoiceCommandProcessor> _logger;

    public InvoiceCommandProcessor(
        IServiceScopeFactory scopeFactory,
        ServiceBusClient client,
        IConfiguration configuration,
        ILogger<InvoiceCommandProcessor> logger)
    {
        _scopeFactory = scopeFactory;
        _client = client;
        _configuration = configuration;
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
                MaxConcurrentCalls = 1,
                MaxAutoLockRenewalDuration = TimeSpan.FromMinutes(10)
            });

        processor.ProcessMessageAsync += ProcessMessageAsync;
        processor.ProcessErrorAsync += args =>
        {
            _logger.LogError(args.Exception, "Invoice processor error.");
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

        if (message.Subject != "GenerateInvoiceRequested" ||
            !Guid.TryParse(message.MessageId, out var messageId))
        {
            await args.DeadLetterMessageAsync(
                message,
                "InvalidInvoiceCommand");
            return;
        }

        Guid orderId;

        try
        {
            using var document =
                JsonDocument.Parse(message.Body.ToString());

            orderId = document.RootElement
                .GetProperty("OrderId")
                .GetGuid();

            if (orderId == Guid.Empty)
                throw new JsonException("Empty OrderId.");
        }
        catch (Exception ex) when (
            ex is JsonException ||
            ex is KeyNotFoundException ||
            ex is FormatException)
        {
            await args.DeadLetterMessageAsync(
                message,
                "InvalidInvoicePayload");
            return;
        }

        try
        {
            using var scope = _scopeFactory.CreateScope();

            var db = scope.ServiceProvider
                .GetRequiredService<WriteDbContext>();

            var generator = scope.ServiceProvider
                .GetRequiredService<InvoiceGenerator>();

            if (await db.InboxMessages.AnyAsync(x =>
                x.Id == messageId && x.Consumer == ConsumerName))
            {
                await args.CompleteMessageAsync(message);
                return;
            }

            var order = await db.Orders
                .SingleAsync(x => x.Id == orderId);

            var saga = await db.SagaStates
                .SingleAsync(x => x.OrderId == orderId);

            if (saga.Status != "AwaitingInvoice")
            {
                if (saga.Status is "Completed" or "Compensated")
                {
                    await RecordTerminalCommandAsync(
                        db, messageId, args.CancellationToken);

                    await args.CompleteMessageAsync(message);
                    return;
                }

                throw new InvalidOperationException(
                    $"Unexpected Saga status: {saga.Status}");
            }

            var maxAttempts = Math.Max(
                1,
                _configuration.GetValue<int?>(
                    "Saga:InvoiceMaxAttempts") ?? 3);

            string eventType;
            string destination;
            object payload;

            var eventId = Guid.NewGuid();
            var now = DateTime.UtcNow;

            try
            {
                var invoicePath = await generator.GenerateAsync(
                    order.Id,
                    order.CustomerName,
                    order.Amount,
                    args.CancellationToken);

                eventType = "InvoiceGenerated";
                destination = "invoice-events";

                payload = new
                {
                    EventId = eventId,
                    OrderId = orderId,
                    InvoicePath = invoicePath,
                    GeneratedAtUtc = now
                };
            }
            catch (Exception ex) when (
                ex is not OperationCanceledException)
            {
                _logger.LogWarning(
                    ex,
                    "Invoice generation failed for {OrderId}, attempt {Attempt}.",
                    orderId,
                    message.DeliveryCount);

                if (message.DeliveryCount < maxAttempts)
                {
                    await args.AbandonMessageAsync(message);
                    return;
                }

                eventType = "InvoiceGenerationFailed";
                destination = "invoice-failed";

                payload = new
                {
                    EventId = eventId,
                    OrderId = orderId,
                    Reason = "Invoice generation failed after retries.",
                    FailedAtUtc = now
                };
            }

            await using var transaction =
                await db.Database.BeginTransactionAsync(
                    args.CancellationToken);

            db.OutboxMessages.Add(new OutboxMessage
            {
                Id = eventId,
                EventType = eventType,
                Destination = destination,
                Payload = JsonSerializer.Serialize(payload),
                CreatedAtUtc = now
            });

            db.InboxMessages.Add(new InboxMessage
            {
                Id = messageId,
                Consumer = ConsumerName,
                ProcessedAtUtc = now
            });

            await db.SaveChangesAsync(args.CancellationToken);
            await transaction.CommitAsync(args.CancellationToken);

            await args.CompleteMessageAsync(message);

            _logger.LogInformation(
                "Invoice outcome {EventType} recorded for {OrderId}.",
                eventType,
                orderId);
        }
        catch (OperationCanceledException)
            when (args.CancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Invoice command failed for {OrderId}.",
                orderId);

            await args.AbandonMessageAsync(message);
        }
    }

    private static async Task RecordTerminalCommandAsync(
        WriteDbContext db,
        Guid messageId,
        CancellationToken ct)
    {
        await using var transaction =
            await db.Database.BeginTransactionAsync(ct);

        db.InboxMessages.Add(new InboxMessage
        {
            Id = messageId,
            Consumer = ConsumerName,
            ProcessedAtUtc = DateTime.UtcNow
        });

        await db.SaveChangesAsync(ct);
        await transaction.CommitAsync(ct);
    }
}