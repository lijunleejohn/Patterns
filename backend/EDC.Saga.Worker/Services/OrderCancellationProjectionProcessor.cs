using System.Text.Json;
using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public sealed class OrderCancellationProjectionProcessor : BackgroundService
{
    private const string ConsumerName =
        "OrderCancellationProjectionProcessor";

    private const string QueueName = "order-cancelled";

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ServiceBusClient _client;
    private readonly ILogger<OrderCancellationProjectionProcessor> _logger;

    public OrderCancellationProjectionProcessor(
        IServiceScopeFactory scopeFactory,
        ServiceBusClient client,
        ILogger<OrderCancellationProjectionProcessor> logger)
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
                "Cancellation projection error.");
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

        if (message.Subject != "OrderCancelled" ||
            !Guid.TryParse(message.MessageId, out var messageId))
        {
            await args.DeadLetterMessageAsync(
                message,
                "InvalidOrderCancelledEvent");
            return;
        }

        try
        {
            using var document =
                JsonDocument.Parse(message.Body.ToString());

            var orderId = document.RootElement
                .GetProperty("OrderId").GetGuid();

            using var scope = _scopeFactory.CreateScope();

            var writeDb = scope.ServiceProvider
                .GetRequiredService<WriteDbContext>();

            var readDb = scope.ServiceProvider
                .GetRequiredService<ReadDbContext>();

            var order = await writeDb.Orders
                .AsNoTracking()
                .SingleAsync(x => x.Id == orderId);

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

            var model = await readDb.Orders
                .SingleOrDefaultAsync(x => x.Id == orderId);

            if (model is null)
            {
                readDb.Orders.Add(new OrderReadModel
                {
                    Id = order.Id,
                    CustomerName = order.CustomerName,
                    Amount = order.Amount,
                    Status = order.Status,
                    CreatedAtUtc = order.CreatedAtUtc,
                    UpdatedAtUtc = DateTime.UtcNow
                });
            }
            else
            {
                model.CustomerName = order.CustomerName;
                model.Amount = order.Amount;
                model.Status = order.Status;
                model.UpdatedAtUtc = DateTime.UtcNow;
            }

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
                "Cancellation projection synchronized for {OrderId}.",
                orderId);
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Cancellation projection failed.");

            await args.AbandonMessageAsync(message);
        }
    }
}