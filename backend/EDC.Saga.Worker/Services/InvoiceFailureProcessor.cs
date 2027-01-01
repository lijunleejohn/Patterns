using System.Text.Json;
using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public sealed class InvoiceFailureProcessor : BackgroundService
{
    private const string ConsumerName = "InvoiceFailureProcessor";
    private const string QueueName = "invoice-failed";

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ServiceBusClient _client;
    private readonly ILogger<InvoiceFailureProcessor> _logger;

    public InvoiceFailureProcessor(
        IServiceScopeFactory scopeFactory,
        ServiceBusClient client,
        ILogger<InvoiceFailureProcessor> logger)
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
            _logger.LogError(args.Exception, "Compensation processor error.");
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

        if (message.Subject != "InvoiceGenerationFailed" ||
            !Guid.TryParse(message.MessageId, out var messageId))
        {
            await args.DeadLetterMessageAsync(
                message,
                "InvalidInvoiceFailureEvent");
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

            // Serialize competing success/failure transitions for this
            // order within the write database.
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
                saga.Status = "Compensated";
                saga.UpdatedAtUtc = DateTime.UtcNow;
                order.Status = "Cancelled";

                var eventId = Guid.NewGuid();

                db.OutboxMessages.Add(new OutboxMessage
                {
                    Id = eventId,
                    EventType = "OrderCancelled",
                    Destination = "order-cancelled",
                    Payload = JsonSerializer.Serialize(new
                    {
                        EventId = eventId,
                        OrderId = orderId,
                        CancelledAtUtc = DateTime.UtcNow,
                        Reason = "Invoice generation failed."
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
                "Failure outcome processed for Order {OrderId}.",
                orderId);
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Compensation failed for message {MessageId}.",
                message.MessageId);

            await args.AbandonMessageAsync(message);
        }
    }
}