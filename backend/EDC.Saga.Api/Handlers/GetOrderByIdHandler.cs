using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Api.Handlers;

public sealed class GetOrderByIdHandler
{
    private readonly ReadDbContext _readDb;

    public GetOrderByIdHandler(ReadDbContext readDb)
    {
        _readDb = readDb;
    }

    public async Task<OrderReadModel?> HandleAsync(
        Guid orderId,
        CancellationToken cancellationToken = default)
    {
        return await _readDb.Orders
            .AsNoTracking()
            .SingleOrDefaultAsync(
                x => x.Id == orderId,
                cancellationToken);
    }
}