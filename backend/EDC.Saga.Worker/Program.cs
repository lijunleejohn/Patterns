using Azure.Messaging.ServiceBus;
using EDC.Saga.Infrastructure.Data;
using EDC.Saga.Worker;
using EDC.Saga.Worker.Services;
using Microsoft.EntityFrameworkCore;

var builder = Host.CreateApplicationBuilder(args);

var writeConnectionString =
    builder.Configuration.GetConnectionString("WriteDatabase")
    ?? throw new InvalidOperationException(
        "WriteDatabase connection string is missing.");

var readConnectionString =
    builder.Configuration.GetConnectionString("ReadDatabase")
    ?? throw new InvalidOperationException(
        "ReadDatabase connection string is missing.");

var serviceBusConnectionString =
    builder.Configuration["ServiceBus:ConnectionString"]
    ?? throw new InvalidOperationException(
        "ServiceBus connection string is missing.");

builder.Services.AddDbContext<WriteDbContext>(options =>
    options.UseSqlServer(writeConnectionString));

builder.Services.AddDbContext<ReadDbContext>(options =>
    options.UseSqlServer(readConnectionString));

builder.Services.AddSingleton(
    new ServiceBusClient(serviceBusConnectionString));

builder.Services.AddScoped<InvoiceGenerator>();
builder.Services.AddScoped<OutboxPublisher>();

builder.Services.AddHostedService<OrderSagaProcessor>();
builder.Services.AddHostedService<InvoiceCommandProcessor>();
builder.Services.AddHostedService<InvoiceResultProcessor>();
builder.Services.AddHostedService<InvoiceFailureProcessor>();

builder.Services.AddHostedService<OrderCreatedProjectionProcessor>();
builder.Services.AddHostedService<ProjectionProcessor>();
builder.Services.AddHostedService<OrderCancellationProjectionProcessor>();

builder.Services.AddHostedService<Worker>();

var host = builder.Build();

await host.RunAsync();