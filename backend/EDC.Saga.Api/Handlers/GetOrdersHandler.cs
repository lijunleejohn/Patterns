using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Api.Handlers;

public sealed class GetOrdersHandler
{
    private readonly ReadDbContext _readDb;

    public GetOrdersHandler(ReadDbContext readDb)
    {
        _readDb = readDb;
    }

    public async Task<List<OrderReadModel>> HandleAsync(
        CancellationToken cancellationToken = default)
    {
        return await _readDb.Orders
            .AsNoTracking()
            .OrderByDescending(x => x.CreatedAtUtc)
            .ToListAsync(cancellationToken);
    }
}