using System.Text.Json;
using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public sealed class OrderCreatedProjectionProcessor : BackgroundService
{
    private const string ConsumerName =
        "OrderCreatedProjectionProcessor";

    private const string QueueName =
        "order-created-projection";

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ServiceBusClient _client;
    private readonly ILogger<OrderCreatedProjectionProcessor> _logger;

    public OrderCreatedProjectionProcessor(
        IServiceScopeFactory scopeFactory,
        ServiceBusClient client,
        ILogger<OrderCreatedProjectionProcessor> logger)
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
            _logger.LogError(
                args.Exception,
                "OrderCreated projection processor error.");

            return Task.CompletedTask;
        };

        await processor.StartProcessingAsync(stoppingToken);

        _logger.LogInformation(
            "OrderCreated projection listening on {Queue}",
            QueueName);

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

        if (message.Subject != "OrderCreated" ||
            !Guid.TryParse(message.MessageId, out var messageId))
        {
            await args.DeadLetterMessageAsync(
                message,
                "InvalidOrderCreatedEvent");
            return;
        }

        try
        {
            using var scope = _scopeFactory.CreateScope();

            var readDb = scope.ServiceProvider
                .GetRequiredService<ReadDbContext>();

            var alreadyProcessed = await readDb.InboxMessages
                .AnyAsync(x =>
                    x.Id == messageId &&
                    x.Consumer == ConsumerName);

            if (alreadyProcessed)
            {
                await args.CompleteMessageAsync(message);
                return;
            }

            using var document =
                JsonDocument.Parse(message.Body.ToString());

            var root = document.RootElement;

            var orderId = root.GetProperty("OrderId").GetGuid();
            var customerName = root.GetProperty("CustomerName").GetString()
                ?? string.Empty;
            var amount = root.GetProperty("Amount").GetDecimal();
            var createdAtUtc = root.GetProperty("CreatedAtUtc").GetDateTime();

            await using var transaction =
                await readDb.Database.BeginTransactionAsync();

            var existing = await readDb.Orders
                .SingleOrDefaultAsync(x => x.Id == orderId);

            if (existing == null)
            {
                readDb.Orders.Add(new OrderReadModel
                {
                    Id = orderId,
                    CustomerName = customerName,
                    Amount = amount,
                    Status = "Pending",
                    CreatedAtUtc = createdAtUtc,
                    UpdatedAtUtc = DateTime.UtcNow
                });
            }

            // Do not overwrite an existing Completed projection with Pending.

            readDb.InboxMessages.Add(new InboxMessage
            {
                Id = messageId,
                Consumer = ConsumerName,
                ProcessedAtUtc = DateTime.UtcNow
            });

            await readDb.SaveChangesAsync();
            await transaction.CommitAsync();

            await args.CompleteMessageAsync(message);

            _logger.LogInformation(
                "OrderCreated projected for Order {OrderId}",
                orderId);
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "OrderCreated projection failed.");

            await args.AbandonMessageAsync(message);
        }
    }
}