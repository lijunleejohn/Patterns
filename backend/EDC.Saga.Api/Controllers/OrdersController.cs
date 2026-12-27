using EDC.Saga.Api.DTOs;
using EDC.Saga.Api.Handlers;
using Microsoft.AspNetCore.Mvc;

namespace EDC.Saga.Api.Controllers;

[ApiController]
[Route("api/orders")]
public class OrdersController : ControllerBase
{
    private readonly CreateOrderHandler _createOrderHandler;

    public OrdersController(CreateOrderHandler createOrderHandler)
    {
        _createOrderHandler = createOrderHandler;
    }

    [HttpPost]
    public async Task<IActionResult> CreateOrder(
        [FromBody] CreateOrderRequest request,
        CancellationToken cancellationToken)
    {
        var orderId = await _createOrderHandler.HandleAsync(
            request,
            cancellationToken);

        return Accepted(new
        {
            OrderId = orderId,
            Status = "Pending"
        });
    }
}