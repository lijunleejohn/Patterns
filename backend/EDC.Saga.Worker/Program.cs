using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Worker;
using EDC.Saga.Worker.Services;
using Microsoft.EntityFrameworkCore;

var builder = Host.CreateApplicationBuilder(args);

// SQL Server: shared WriteDbContext
builder.Services.AddDbContext<WriteDbContext>(options =>
{
    var connectionString =
        builder.Configuration.GetConnectionString("WriteDatabase")
        ?? throw new InvalidOperationException(
            "WriteDatabase connection string is missing.");

    options.UseSqlServer(connectionString);
});

builder.Services.AddDbContext<ReadDbContext>(options =>
{
    var connectionString =
        builder.Configuration.GetConnectionString("ReadDatabase")
        ?? throw new InvalidOperationException(
            "ReadDatabase connection string is missing.");

    options.UseSqlServer(connectionString);
});

// Azure Service Bus Emulator
var serviceBusConnectionString =
    builder.Configuration["ServiceBus:ConnectionString"]
    ?? throw new InvalidOperationException(
        "ServiceBus connection string is missing.");

var queueName =
    builder.Configuration["ServiceBus:QueueName"]
    ?? "order-events";

// ServiceBusClient is thread-safe and should be reused.
builder.Services.AddSingleton(
    new ServiceBusClient(serviceBusConnectionString));

builder.Services.AddScoped<InvoiceGenerator>();

// Application services
builder.Services.AddScoped<OutboxPublisher>();
builder.Services.AddHostedService<OrderSagaProcessor>();
builder.Services.AddHostedService<InvoiceCommandProcessor>();
builder.Services.AddHostedService<InvoiceResultProcessor>();
builder.Services.AddHostedService<ProjectionProcessor>();
builder.Services.AddHostedService<OrderCreatedProjectionProcessor>();

// Background worker
builder.Services.AddHostedService<Worker>();

var host = builder.Build();

host.Run();