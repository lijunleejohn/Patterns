using System.Text.Json;
using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public sealed class OrderCreatedProjectionProcessor : BackgroundService
{
    private const string ConsumerName = "OrderCreatedProjectionProcessor";
    private const string QueueName = "order-created-projection";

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
            _logger.LogError(args.Exception, "Created projection error.");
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
            using var document =
                JsonDocument.Parse(message.Body.ToString());

            var root = document.RootElement;
            var orderId = root.GetProperty("OrderId").GetGuid();

            using var scope = _scopeFactory.CreateScope();

            var readDb = scope.ServiceProvider
                .GetRequiredService<ReadDbContext>();

            await using var transaction =
                await readDb.Database.BeginTransactionAsync(
                    System.Data.IsolationLevel.Serializable);

            if (await readDb.InboxMessages.AnyAsync(x =>
                x.Id == messageId && x.Consumer == ConsumerName))
            {
                await transaction.CommitAsync();
                await args.CompleteMessageAsync(message);
                return;
            }

            var exists = await readDb.Orders
                .AnyAsync(x => x.Id == orderId);

            if (!exists)
            {
                readDb.Orders.Add(new OrderReadModel
                {
                    Id = orderId,
                    CustomerName = root.GetProperty("CustomerName")
                        .GetString() ?? string.Empty,
                    Amount = root.GetProperty("Amount").GetDecimal(),
                    Status = "Pending",
                    CreatedAtUtc = root.GetProperty("CreatedAtUtc")
                        .GetDateTime(),
                    UpdatedAtUtc = DateTime.UtcNow
                });
            }

            // Existing terminal status is never reset to Pending.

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
                "Pending projection processed for {OrderId}.",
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