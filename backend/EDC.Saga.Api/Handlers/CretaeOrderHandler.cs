using EDC.Saga.Domain.Entities;
using EDC.Saga.Api.DTOs;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using System.Text.Json;

namespace EDC.Saga.Api.Handlers;

public class CreateOrderHandler
{
    private readonly WriteDbContext _dbContext;

    public CreateOrderHandler(WriteDbContext dbContext)
    {
        _dbContext = dbContext;
    }

    public async Task<Guid> HandleAsync(
        CreateOrderRequest request,
        CancellationToken cancellationToken = default)
    {
        var order = new Order
        {
            Id = Guid.NewGuid(),
            CustomerName = request.CustomerName.Trim(),
            Amount = request.Amount,
            Status = "Pending",
            CreatedAtUtc = DateTime.UtcNow
        };

        var orderCreatedEvent = new
        {
            EventId = Guid.NewGuid(),
            OrderId = order.Id,
            CustomerName = order.CustomerName,
            Amount = order.Amount,
            CreatedAtUtc = order.CreatedAtUtc
        };

        var outboxMessage = new OutboxMessage
        {
            Id = orderCreatedEvent.EventId,
            EventType = "OrderCreated",
            Destination = "order-events",
            Payload = JsonSerializer.Serialize(orderCreatedEvent),
            CreatedAtUtc = DateTime.UtcNow
        };

        var projectionMessage = new OutboxMessage
        {
            Id = Guid.NewGuid(),
            EventType = "OrderCreated",
            Destination = "order-created-projection",
            Payload = JsonSerializer.Serialize(orderCreatedEvent),
            CreatedAtUtc = DateTime.UtcNow
        };

        await using var transaction =
            await _dbContext.Database.BeginTransactionAsync(
                cancellationToken);

        _dbContext.Orders.Add(order);
        _dbContext.OutboxMessages.Add(outboxMessage);
    
        await _dbContext.SaveChangesAsync(cancellationToken);

        await transaction.CommitAsync(cancellationToken);

        return order.Id;
    }
}