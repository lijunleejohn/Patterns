using EDC.Saga.Api.DTOs;
using EDC.Saga.Api.Handlers;
using Microsoft.AspNetCore.Mvc;

namespace EDC.Saga.Api.Controllers;

[ApiController]
[Route("api/orders")]
public class OrdersController : ControllerBase
{
    private readonly CreateOrderHandler _createOrderHandler;
    private readonly GetOrdersHandler _getOrdersHandler;
    private readonly GetOrderByIdHandler _getOrderByIdHandler;

    public OrdersController(
        CreateOrderHandler createOrderHandler,
        GetOrdersHandler getOrdersHandler,
        GetOrderByIdHandler getOrderByIdHandler)
    {
        _createOrderHandler = createOrderHandler;
        _getOrdersHandler = getOrdersHandler;
        _getOrderByIdHandler = getOrderByIdHandler;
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

    [HttpGet]
    public async Task<IActionResult> GetOrders(
        CancellationToken cancellationToken)
    {
        var orders = await _getOrdersHandler.HandleAsync(
            cancellationToken);

        return Ok(orders);
    }

    [HttpGet("{id:guid}")]
    public async Task<IActionResult> GetOrderById(
        Guid id,
        CancellationToken cancellationToken)
    {
        var order = await _getOrderByIdHandler.HandleAsync(
            id,
            cancellationToken);

        if (order == null)
        {
            return NotFound(new
            {
                Message = "Order not found in read database.",
                OrderId = id
            });
        }

        return Ok(order);
    }
}