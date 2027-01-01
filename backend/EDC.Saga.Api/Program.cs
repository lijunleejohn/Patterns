using EDC.Saga.Api.Handlers;
using EDC.Saga.Infrastructure.Data;
using Microsoft.EntityFrameworkCore;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();
builder.Services.AddOpenApi();

var writeConnectionString =
    builder.Configuration.GetConnectionString("WriteDatabase")
    ?? throw new InvalidOperationException(
        "WriteDatabase connection string is missing.");

var readConnectionString =
    builder.Configuration.GetConnectionString("ReadDatabase")
    ?? throw new InvalidOperationException(
        "ReadDatabase connection string is missing.");

builder.Services.AddDbContext<WriteDbContext>(options =>
    options.UseSqlServer(writeConnectionString));

builder.Services.AddDbContext<ReadDbContext>(options =>
    options.UseSqlServer(readConnectionString));

builder.Services.AddScoped<CreateOrderHandler>();

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
}

app.UseHttpsRedirection();
app.UseAuthorization();

app.MapControllers();

app.Run();