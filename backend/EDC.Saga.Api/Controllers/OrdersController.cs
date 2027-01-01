using EDC.Saga.Api.DTOs;
using EDC.Saga.Api.Handlers;
using EDC.Saga.Infrastructure.Data;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Api.Controllers;

[ApiController]
[Route("api/orders")]
public sealed class OrdersController : ControllerBase
{
    private readonly CreateOrderHandler _handler;
    private readonly ReadDbContext _readDb;
    private readonly WriteDbContext _writeDb;
    private readonly IConfiguration _configuration;

    public OrdersController(
        CreateOrderHandler handler,
        ReadDbContext readDb,
        WriteDbContext writeDb,
        IConfiguration configuration)
    {
        _handler = handler;
        _readDb = readDb;
        _writeDb = writeDb;
        _configuration = configuration;
    }

    [HttpPost]
    public async Task<IActionResult> Create(
        [FromBody] CreateOrderRequest request,
        CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(request.CustomerName))
            return BadRequest("CustomerName is required.");

        var id = await _handler.HandleAsync(request, ct);

        return Accepted(new
        {
            OrderId = id,
            Status = "Pending"
        });
    }

    [HttpGet]
    public async Task<IActionResult> GetAll(CancellationToken ct)
    {
        var orders = await _readDb.Orders
            .AsNoTracking()
            .OrderByDescending(x => x.CreatedAtUtc)
            .Select(x => new
            {
                x.Id,
                x.CustomerName,
                x.Amount,
                x.Status,
                x.CreatedAtUtc,
                x.UpdatedAtUtc
            })
            .ToListAsync(ct);

        return Ok(orders);
    }

    [HttpGet("{id:guid}")]
    public async Task<IActionResult> GetById(
        Guid id,
        CancellationToken ct)
    {
        var order = await _readDb.Orders
            .AsNoTracking()
            .SingleOrDefaultAsync(x => x.Id == id, ct);

        return order is null ? NotFound() : Ok(order);
    }

    [HttpGet("{id:guid}/status")]
    public async Task<IActionResult> GetStatus(
        Guid id,
        CancellationToken ct)
    {
        var order = await _writeDb.Orders
            .AsNoTracking()
            .SingleOrDefaultAsync(x => x.Id == id, ct);

        if (order is null)
            return NotFound();

        var saga = await _writeDb.SagaStates
            .AsNoTracking()
            .SingleOrDefaultAsync(x => x.OrderId == id, ct);

        return Ok(new
        {
            OrderId = id,
            OrderStatus = order.Status,
            SagaStatus = saga?.Status ?? "NotStarted",
            SagaUpdatedAtUtc = saga?.UpdatedAtUtc
        });
    }

    [HttpGet("{id:guid}/invoice")]
    public async Task<IActionResult> DownloadInvoice(
        Guid id,
        CancellationToken ct)
    {
        var order = await _writeDb.Orders
            .AsNoTracking()
            .SingleOrDefaultAsync(x => x.Id == id, ct);

        if (order is null)
            return NotFound("Order not found.");

        if (order.Status != "Completed")
            return Conflict("Invoice is not available yet.");

        var directory = _configuration["Invoices:OutputDirectory"];

        if (string.IsNullOrWhiteSpace(directory) ||
            !Path.IsPathFullyQualified(directory))
        {
            return StatusCode(
                500,
                "A fully qualified invoice directory is required.");
        }

        var path = Path.Combine(directory, $"{id}.pdf");

        if (!System.IO.File.Exists(path))
            return NotFound("Invoice PDF not found.");

        var stream = new FileStream(
            path,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read);

        return File(
            stream,
            "application/pdf",
            $"Invoice-{id}.pdf");
    }
}