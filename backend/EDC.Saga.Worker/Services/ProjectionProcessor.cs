using System.Text.Json;
using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public sealed class ProjectionProcessor : BackgroundService
{
    private const string ConsumerName = "OrderProjectionProcessor";
    private const string QueueName = "order-completed";

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ServiceBusClient _serviceBusClient;
    private readonly ILogger<ProjectionProcessor> _logger;

    public ProjectionProcessor(
        IServiceScopeFactory scopeFactory,
        ServiceBusClient serviceBusClient,
        ILogger<ProjectionProcessor> logger)
    {
        _scopeFactory = scopeFactory;
        _serviceBusClient = serviceBusClient;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        await using var processor =
            _serviceBusClient.CreateProcessor(
                QueueName,
                new ServiceBusProcessorOptions
                {
                    AutoCompleteMessages = false,
                    MaxConcurrentCalls = 1
                });

        processor.ProcessMessageAsync += ProcessMessageAsync;
        processor.ProcessErrorAsync += ProcessErrorAsync;

        await processor.StartProcessingAsync(stoppingToken);

        _logger.LogInformation(
            "ProjectionProcessor listening on {Queue}",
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

        if (message.Subject != "OrderCompleted")
        {
            _logger.LogWarning(
                "Unsupported projection message: {Subject}",
                message.Subject);

            await args.DeadLetterMessageAsync(
                message,
                "UnsupportedMessageType");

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

            var writeDb = scope.ServiceProvider
                .GetRequiredService<WriteDbContext>();

            var readDb = scope.ServiceProvider
                .GetRequiredService<ReadDbContext>();

            var alreadyProcessed =
                await readDb.InboxMessages.AnyAsync(x =>
                    x.Id == messageId &&
                    x.Consumer == ConsumerName);

            if (alreadyProcessed)
            {
                _logger.LogInformation(
                    "Projection message {MessageId} already processed.",
                    messageId);

                await args.CompleteMessageAsync(message);
                return;
            }

            using var document =
                JsonDocument.Parse(message.Body.ToString());

            var orderId = document.RootElement
                .GetProperty("OrderId")
                .GetGuid();

            var order = await writeDb.Orders
                .AsNoTracking()
                .SingleAsync(x => x.Id == orderId);

            await using var transaction =
                await readDb.Database.BeginTransactionAsync();

            var readModel = await readDb.Orders
                .SingleOrDefaultAsync(x => x.Id == orderId);

            if (readModel == null)
            {
                readModel = new OrderReadModel
                {
                    Id = order.Id,
                    CustomerName = order.CustomerName,
                    Amount = order.Amount,
                    Status = order.Status,
                    CreatedAtUtc = order.CreatedAtUtc,
                    UpdatedAtUtc = DateTime.UtcNow
                };

                readDb.Orders.Add(readModel);
            }
            else
            {
                readModel.CustomerName = order.CustomerName;
                readModel.Amount = order.Amount;
                readModel.Status = order.Status;
                readModel.UpdatedAtUtc = DateTime.UtcNow;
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
                "Read model synchronized for Order {OrderId}",
                orderId);
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Projection failed for message {MessageId}",
                message.MessageId);

            await args.AbandonMessageAsync(message);
        }
    }

    private Task ProcessErrorAsync(
        ProcessErrorEventArgs args)
    {
        _logger.LogError(
            args.Exception,
            "Projection Service Bus error.");

        return Task.CompletedTask;
    }
}