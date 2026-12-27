using System.Text.Json;
using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public class OrderSagaProcessor : BackgroundService
{
    private const string ConsumerName = "OrderSagaProcessor";

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ServiceBusClient _serviceBusClient;
    private readonly IConfiguration _configuration;
    private readonly ILogger<OrderSagaProcessor> _logger;

    public OrderSagaProcessor(
        IServiceScopeFactory scopeFactory,
        ServiceBusClient serviceBusClient,
        IConfiguration configuration,
        ILogger<OrderSagaProcessor> logger)
    {
        _scopeFactory = scopeFactory;
        _serviceBusClient = serviceBusClient;
        _configuration = configuration;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        var queueName =
            _configuration["ServiceBus:QueueName"] ?? "order-events";

        await using var processor =
            _serviceBusClient.CreateProcessor(
                queueName,
                new ServiceBusProcessorOptions
                {
                    AutoCompleteMessages = false,
                    MaxConcurrentCalls = 1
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

        if (message.Subject != "OrderCreated")
        {
            _logger.LogWarning(
                "Skipping unsupported message type {Subject}",
                message.Subject);

            await args.AbandonMessageAsync(message);
            return;
        }

        using var scope = _scopeFactory.CreateScope();

        var dbContext =
            scope.ServiceProvider.GetRequiredService<WriteDbContext>();

        var messageId = Guid.Parse(message.MessageId);

        var alreadyProcessed = await dbContext.InboxMessages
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

        var orderId =
            document.RootElement.GetProperty("OrderId").GetGuid();

        await using var transaction =
            await dbContext.Database.BeginTransactionAsync();

        var saga = new SagaState
        {
            Id = Guid.NewGuid(),
            OrderId = orderId,
            Status = "AwaitingInvoice",
            CreatedAtUtc = DateTime.UtcNow,
            UpdatedAtUtc = DateTime.UtcNow
        };

        var commandId = Guid.NewGuid();

        var invoiceCommand = new
        {
            CommandId = commandId,
            OrderId = orderId,
            RequestedAtUtc = DateTime.UtcNow
        };

        var outboxMessage = new OutboxMessage
        {
            Id = commandId,
            EventType = "GenerateInvoiceRequested",
            Destination = "invoice-commands",
            Payload = JsonSerializer.Serialize(invoiceCommand),
            CreatedAtUtc = DateTime.UtcNow
        };

        dbContext.SagaStates.Add(saga);

        dbContext.InboxMessages.Add(new InboxMessage
        {
            Id = messageId,
            Consumer = ConsumerName,
            ProcessedAtUtc = DateTime.UtcNow
        });

        dbContext.OutboxMessages.Add(outboxMessage);

        await dbContext.SaveChangesAsync();

        await transaction.CommitAsync();

        await args.CompleteMessageAsync(message);

        _logger.LogInformation(
            "Saga created for Order {OrderId}",
            orderId);
    }

    private Task ProcessErrorAsync(
        ProcessErrorEventArgs args)
    {
        _logger.LogError(
            args.Exception,
            "Service Bus processing error.");

        return Task.CompletedTask;
    }
}