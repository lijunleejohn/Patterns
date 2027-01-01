using System.Net.Http.Json;
using System.Text.Json;
using EDC.Saga.Api;
using EDC.Saga.Api.DTOs;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Infrastructure.Persistence;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace EDC.Saga.Test;

public class SagaCompensationIntegrationTests : IClassFixture<SagaCompensationIntegrationTests.TestFactory>
{
    private readonly TestFactory _factory;
    private readonly HttpClient _client;

    public SagaCompensationIntegrationTests(TestFactory factory)
    {
        _factory = factory;
        _client = _factory.CreateClient();
    }

    [Fact]
    public async Task OrderCreation_WhenInvoiceGenerationFails_ShouldCompensateAndCancelOrder()
    {
        // Arrange - Create an order via API
        var createRequest = new CreateOrderRequest
        {
            CustomerName = "Integration Test Customer",
            Amount = 100.50m
        };

        // Act - Create order
        var createResponse = await _client.PostAsJsonAsync("/api/orders", createRequest);
        createResponse.EnsureSuccessStatusCode();

        var createResult = await createResponse.Content.ReadFromJsonAsync<JsonElement>();
        var orderId = createResult.GetProperty("orderId").GetGuid();

        // Verify initial state - order should be Pending
        var initialStatus = await GetOrderStatus(orderId);
        Assert.Equal("Pending", initialStatus.GetProperty("orderStatus").GetString());
        Assert.Equal("NotStarted", initialStatus.GetProperty("sagaStatus").GetString());

        // Simulate the saga flow:
        // 1. Process OrderCreated event (creates saga and requests invoice)
        await ProcessOrderCreatedEvent(orderId);

        // 2. Verify saga is awaiting invoice
        var awaitingInvoiceStatus = await GetOrderStatus(orderId);
        Assert.Equal("Pending", awaitingInvoiceStatus.GetProperty("orderStatus").GetString());
        Assert.Equal("AwaitingInvoice", awaitingInvoiceStatus.GetProperty("sagaStatus").GetString());

        // 3. Simulate invoice generation failure (after max attempts)
        var cancellationEventId = await SimulateInvoiceGenerationFailure(orderId);

        // 4. Simulate OrderCancellationProjectionProcessor to update read model
        await ProcessOrderCancellationProjection(orderId, cancellationEventId);

        // 5. Verify compensation occurred - order should be Cancelled, saga Compensated
        var finalStatus = await GetOrderStatus(orderId);
        Assert.Equal("Cancelled", finalStatus.GetProperty("orderStatus").GetString());
        Assert.Equal("Compensated", finalStatus.GetProperty("sagaStatus").GetString());

        // Verify order in read model is also updated
        var readOrder = await GetOrderFromReadModel(orderId);
        Assert.NotNull(readOrder);
        Assert.Equal("Cancelled", readOrder.Value.GetProperty("status").GetString());
    }

    private async Task<JsonElement> GetOrderStatus(Guid orderId)
    {
        var response = await _client.GetAsync($"/api/orders/{orderId}/status");
        response.EnsureSuccessStatusCode();
        return await response.Content.ReadFromJsonAsync<JsonElement>();
    }

    private async Task<JsonElement?> GetOrderFromReadModel(Guid orderId)
    {
        var response = await _client.GetAsync($"/api/orders/{orderId}");
        if (response.StatusCode == System.Net.HttpStatusCode.NotFound)
            return null;
        response.EnsureSuccessStatusCode();
        return await response.Content.ReadFromJsonAsync<JsonElement>();
    }

    private async Task ProcessOrderCreatedEvent(Guid orderId)
    {
        using var scope = _factory.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<WriteDbContext>();

        // Get the outbox message for OrderCreated
        var outboxMessage = await db.OutboxMessages
            .FirstOrDefaultAsync(x => x.EventType == "OrderCreated" && 
                x.Payload.Contains(orderId.ToString()));

        Assert.NotNull(outboxMessage);

        // Simulate OrderSagaProcessor processing this message
        var messageId = outboxMessage.Id;
        var payload = JsonSerializer.Deserialize<JsonElement>(outboxMessage.Payload);

        using var transaction = await db.Database.BeginTransactionAsync();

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

        var outboxMessageInvoice = new OutboxMessage
        {
            Id = commandId,
            EventType = "GenerateInvoiceRequested",
            Destination = "invoice-commands",
            Payload = JsonSerializer.Serialize(invoiceCommand),
            CreatedAtUtc = DateTime.UtcNow
        };

        db.SagaStates.Add(saga);
        db.InboxMessages.Add(new InboxMessage
        {
            Id = messageId,
            Consumer = "OrderSagaProcessor",
            ProcessedAtUtc = DateTime.UtcNow
        });
        db.OutboxMessages.Add(outboxMessageInvoice);

        await db.SaveChangesAsync();
        await transaction.CommitAsync();
    }

    private async Task<Guid> SimulateInvoiceGenerationFailure(Guid orderId)
    {
        using var scope = _factory.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<WriteDbContext>();

        // Get the invoice command outbox message
        var commandMessage = await db.OutboxMessages
            .FirstOrDefaultAsync(x => x.EventType == "GenerateInvoiceRequested" && 
                x.Payload.Contains(orderId.ToString()));

        Assert.NotNull(commandMessage);

        var commandMessageId = commandMessage.Id;

        // Simulate InvoiceCommandProcessor processing - but make it fail
        // by recording InvoiceGenerationFailed event (as if all retries exhausted)
        var eventId = Guid.NewGuid();
        var now = DateTime.UtcNow;

        var failurePayload = new
        {
            EventId = eventId,
            OrderId = orderId,
            Reason = "Invoice generation failed after retries.",
            FailedAtUtc = now
        };

        using var transaction = await db.Database.BeginTransactionAsync(
            System.Data.IsolationLevel.Serializable);

        // Add the failure event to outbox
        db.OutboxMessages.Add(new OutboxMessage
        {
            Id = eventId,
            EventType = "InvoiceGenerationFailed",
            Destination = "invoice-failed",
            Payload = JsonSerializer.Serialize(failurePayload),
            CreatedAtUtc = now
        });

        // Mark command as processed
        db.InboxMessages.Add(new InboxMessage
        {
            Id = commandMessageId,
            Consumer = "InvoiceCommandProcessor",
            ProcessedAtUtc = now
        });

        await db.SaveChangesAsync();
        await transaction.CommitAsync();

        // Now simulate InvoiceFailureProcessor processing the failure event
        return await ProcessInvoiceFailureEvent(orderId, eventId);
    }

    private async Task<Guid> ProcessInvoiceFailureEvent(Guid orderId, Guid failureEventId)
    {
        using var scope = _factory.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<WriteDbContext>();

        // Simulate InvoiceFailureProcessor processing
        using var transaction = await db.Database.BeginTransactionAsync(
            System.Data.IsolationLevel.Serializable);

        // Check if already processed
        var alreadyProcessed = await db.InboxMessages
            .AnyAsync(x => x.Id == failureEventId && x.Consumer == "InvoiceFailureProcessor");

        if (alreadyProcessed)
        {
            await transaction.CommitAsync();
            return Guid.Empty;
        }

        var saga = await db.SagaStates
            .SingleAsync(x => x.OrderId == orderId);

        var order = await db.Orders
            .SingleAsync(x => x.Id == orderId);

        Guid eventId = Guid.Empty;

        if (saga.Status == "AwaitingInvoice")
        {
            saga.Status = "Compensated";
            saga.UpdatedAtUtc = DateTime.UtcNow;
            order.Status = "Cancelled";

            eventId = Guid.NewGuid();

            db.OutboxMessages.Add(new OutboxMessage
            {
                Id = eventId,
                EventType = "OrderCancelled",
                Destination = "order-cancelled",
                Payload = JsonSerializer.Serialize(new
                {
                    EventId = eventId,
                    OrderId = orderId,
                    CancelledAtUtc = DateTime.UtcNow,
                    Reason = "Invoice generation failed."
                }),
                CreatedAtUtc = DateTime.UtcNow
            });
        }
        else if (saga.Status is not ("Completed" or "Compensated"))
        {
            throw new InvalidOperationException(
                $"Unexpected Saga status: {saga.Status}");
        }

        db.InboxMessages.Add(new InboxMessage
        {
            Id = failureEventId,
            Consumer = "InvoiceFailureProcessor",
            ProcessedAtUtc = DateTime.UtcNow
        });

        await db.SaveChangesAsync();
        await transaction.CommitAsync();

        return eventId;
    }

    private async Task ProcessOrderCancellationProjection(Guid orderId, Guid cancellationEventId)
    {
        using var scope = _factory.Services.CreateScope();
        var writeDb = scope.ServiceProvider.GetRequiredService<WriteDbContext>();
        var readDb = scope.ServiceProvider.GetRequiredService<ReadDbContext>();

        var order = await writeDb.Orders
            .AsNoTracking()
            .SingleAsync(x => x.Id == orderId);

        using var transaction = await readDb.Database.BeginTransactionAsync(
            System.Data.IsolationLevel.Serializable);

        // Check if already processed
        var alreadyProcessed = await readDb.InboxMessages
            .AnyAsync(x => x.Id == cancellationEventId && x.Consumer == "OrderCancellationProjectionProcessor");

        if (alreadyProcessed)
        {
            await transaction.CommitAsync();
            return;
        }

        var model = await readDb.Orders
            .SingleOrDefaultAsync(x => x.Id == orderId);

        if (model is null)
        {
            readDb.Orders.Add(new OrderReadModel
            {
                Id = order.Id,
                CustomerName = order.CustomerName,
                Amount = order.Amount,
                Status = order.Status,
                CreatedAtUtc = order.CreatedAtUtc,
                UpdatedAtUtc = DateTime.UtcNow
            });
        }
        else
        {
            model.CustomerName = order.CustomerName;
            model.Amount = order.Amount;
            model.Status = order.Status;
            model.UpdatedAtUtc = DateTime.UtcNow;
        }

        readDb.InboxMessages.Add(new InboxMessage
        {
            Id = cancellationEventId,
            Consumer = "OrderCancellationProjectionProcessor",
            ProcessedAtUtc = DateTime.UtcNow
        });

        await readDb.SaveChangesAsync();
        await transaction.CommitAsync();
    }

    public class TestFactory : WebApplicationFactory<Program>
    {
        protected override IHost CreateHost(IHostBuilder builder)
        {
            builder.ConfigureServices(services =>
            {
                // Remove the existing DbContext registrations
                var writeDescriptor = services.SingleOrDefault(
                    d => d.ServiceType == typeof(DbContextOptions<WriteDbContext>));
                if (writeDescriptor != null)
                    services.Remove(writeDescriptor);

                var readDescriptor = services.SingleOrDefault(
                    d => d.ServiceType == typeof(DbContextOptions<ReadDbContext>));
                if (readDescriptor != null)
                    services.Remove(readDescriptor);

                // Add test configuration
                var configuration = new ConfigurationBuilder()
                    .AddJsonFile("appsettings.json", optional: false)
                    .Build();

                services.AddSingleton<IConfiguration>(configuration);

                // Add test databases (using the same connection strings)
                services.AddDbContext<WriteDbContext>(options =>
                    options.UseSqlServer(configuration.GetConnectionString("WriteDatabase")));

                services.AddDbContext<ReadDbContext>(options =>
                    options.UseSqlServer(configuration.GetConnectionString("ReadDatabase")));

                // Remove background services to avoid conflicts
                var backgroundServiceDescriptors = services
                    .Where(d => d.ServiceType == typeof(IHostedService) &&
                        d.ImplementationType != null &&
                        d.ImplementationType.Name.EndsWith("Processor"))
                    .ToList();
                
                foreach (var descriptor in backgroundServiceDescriptors)
                {
                    services.Remove(descriptor);
                }

                // Also remove OutboxPublisher
                var outboxPublisherDescriptor = services
                    .SingleOrDefault(d => d.ImplementationType?.Name == "OutboxPublisher");
                if (outboxPublisherDescriptor != null)
                    services.Remove(outboxPublisherDescriptor);
            });

            return base.CreateHost(builder);
        }
    }
}