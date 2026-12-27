using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Worker.Services;

public class OutboxPublisher
{
    private readonly WriteDbContext _dbContext;
    private readonly ServiceBusClient _serviceBusClient;
    private readonly ILogger<OutboxPublisher> _logger;

    public OutboxPublisher(
        WriteDbContext dbContext,
        ServiceBusClient serviceBusClient,
        ILogger<OutboxPublisher> logger)
    {
        _dbContext = dbContext;
        _serviceBusClient = serviceBusClient;
        _logger = logger;
    }

    public async Task PublishPendingMessagesAsync(
        CancellationToken cancellationToken = default)
    {
        var pendingMessages = await _dbContext.OutboxMessages
            .Where(x => x.PublishedAtUtc == null)
            .OrderBy(x => x.CreatedAtUtc)
            .Take(20)
            .ToListAsync(cancellationToken);

        if (pendingMessages.Count == 0)
        {
            _logger.LogDebug("No pending Outbox messages.");
            return;
        }

        _logger.LogInformation(
            "Found {Count} pending Outbox messages.",
            pendingMessages.Count);

        foreach (var message in pendingMessages)
        {
            try
            {
                // Determine destination queue
                var destination = message.Destination;

                if (string.IsNullOrWhiteSpace(destination))
                {
                    throw new InvalidOperationException(
                        $"Outbox message {message.Id} has no destination.");
                }

                // Create sender for the destination
                await using var sender =
                    _serviceBusClient.CreateSender(destination);

                // Create Service Bus message
                var serviceBusMessage =
                    new ServiceBusMessage(message.Payload)
                    {
                        MessageId = message.Id.ToString(),
                        Subject = message.EventType,
                        ContentType = "application/json",
                        CorrelationId = message.Id.ToString()
                    };

                // Publish message
                await sender.SendMessageAsync(
                    serviceBusMessage,
                    cancellationToken);

                // Mark Outbox message as published
                message.PublishedAtUtc = DateTime.UtcNow;

                await _dbContext.SaveChangesAsync(
                    cancellationToken);

                _logger.LogInformation(
                    "Published {EventType} to {Destination}. MessageId: {MessageId}",
                    message.EventType,
                    destination,
                    message.Id);
            }
            catch (OperationCanceledException)
                when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                message.RetryCount++;

                await _dbContext.SaveChangesAsync(
                    cancellationToken);

                _logger.LogError(
                    ex,
                    "Failed to publish message {MessageId}. Retry: {RetryCount}",
                    message.Id,
                    message.RetryCount);
            }
        }
    }
}