using System.Text.Json;
using EDC.Saga.Api.DTOs;
using EDC.Saga.Domain.Entities;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;

namespace EDC.Saga.Api.Handlers;

public sealed class CreateOrderHandler
{
    private readonly WriteDbContext _db;

    public CreateOrderHandler(WriteDbContext db)
    {
        _db = db;
    }

    public async Task<Guid> HandleAsync(
        CreateOrderRequest request,
        CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;

        var order = new Order
        {
            Id = Guid.NewGuid(),
            CustomerName = request.CustomerName.Trim(),
            Amount = request.Amount,
            Status = "Pending",
            CreatedAtUtc = now
        };

        var sagaEventId = Guid.NewGuid();
        var projectionEventId = Guid.NewGuid();

        var sagaEvent = new
        {
            EventId = sagaEventId,
            OrderId = order.Id,
            CustomerName = order.CustomerName,
            Amount = order.Amount,
            CreatedAtUtc = now
        };

        var projectionEvent = new
        {
            EventId = projectionEventId,
            OrderId = order.Id,
            CustomerName = order.CustomerName,
            Amount = order.Amount,
            CreatedAtUtc = now
        };

        await using var transaction =
            await _db.Database.BeginTransactionAsync(cancellationToken);

        _db.Orders.Add(order);

        _db.OutboxMessages.AddRange(
            new OutboxMessage
            {
                Id = sagaEventId,
                EventType = "OrderCreated",
                Destination = "order-events",
                Payload = JsonSerializer.Serialize(sagaEvent),
                CreatedAtUtc = now
            },
            new OutboxMessage
            {
                Id = projectionEventId,
                EventType = "OrderCreated",
                Destination = "order-created-projection",
                Payload = JsonSerializer.Serialize(projectionEvent),
                CreatedAtUtc = now
            });

        await _db.SaveChangesAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);

        return order.Id;
    }
}