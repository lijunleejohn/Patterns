using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Configuration;
using System.Linq;
using System.Text.Json;

var environment =
    Environment.GetEnvironmentVariable("DOTNET_ENVIRONMENT")
    ?? "Development";

var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: true)
    .AddJsonFile(
        $"appsettings.{environment}.json",
        optional: false)
    .AddEnvironmentVariables()
    .Build();

var connectionString =
    configuration["ServiceBus:ConnectionString"]
    ?? throw new InvalidOperationException(
        "ServiceBus connection string is missing.");

var queues = configuration
    .GetSection("ServiceBus:Queues")
    .GetChildren()
    .Select(child => child.Value)
    .OfType<string>()
    .ToArray();

if (queues.Length == 0)
{
    throw new InvalidOperationException(
        "No Service Bus queues configured.");
}

var maxMessages =
    configuration.GetValue<int?>(
        "ServiceBus:MaxMessagesPerQueue") ?? 20;

maxMessages = Math.Clamp(maxMessages, 1, 100);

await using var client =
    new ServiceBusClient(connectionString);

Console.WriteLine("======================================");
Console.WriteLine(" EDC Saga - Service Bus Message Inspector");
Console.WriteLine("======================================");

Console.WriteLine($"Environment: {environment}");
Console.WriteLine($"Queues configured: {queues.Length}");
Console.WriteLine($"Max messages per queue: {maxMessages}");

var totalMessages = 0;

foreach (var queueName in queues)
{
    Console.WriteLine();
    Console.WriteLine($"========== QUEUE: {queueName} ==========");

    try
    {
        await using var receiver =
            client.CreateReceiver(queueName);

        var messages = await receiver.PeekMessagesAsync(
            maxMessages: maxMessages);

        if (messages.Count == 0)
        {
            Console.WriteLine("No messages found.");
            continue;
        }

        foreach (var message in messages)
        {
            Console.WriteLine("--------------------------------------");
            Console.WriteLine($"Message ID : {message.MessageId}");
            Console.WriteLine($"Subject    : {message.Subject}");
            Console.WriteLine($"Sequence   : {message.SequenceNumber}");
            Console.WriteLine($"Enqueued   : {message.EnqueuedTime:O}");
            Console.WriteLine($"Delivery   : {message.DeliveryCount}");
            Console.WriteLine($"ContentType: {message.ContentType}");

            Console.WriteLine("Body:");

            var body = message.Body.ToString();

            try
            {
                using var document = JsonDocument.Parse(body);

                var formattedJson = JsonSerializer.Serialize(
                    document.RootElement,
                    new JsonSerializerOptions
                    {
                        WriteIndented = true
                    });

                Console.WriteLine(formattedJson);
            }
            catch (JsonException)
            {
                Console.WriteLine(body);
            }
        }

        Console.WriteLine(
            $"Messages peeked from {queueName}: {messages.Count}");

        totalMessages += messages.Count;
    }
    catch (ServiceBusException ex)
    {
        Console.WriteLine(
            $"Service Bus error for {queueName}: {ex.Reason}");

        Console.WriteLine(ex.Message);
    }
    catch (Exception ex)
    {
        Console.WriteLine(
            $"Unexpected error for {queueName}: {ex.Message}");
    }
}

Console.WriteLine();
Console.WriteLine("======================================");
Console.WriteLine($"Total messages peeked: {totalMessages}");
Console.WriteLine("Inspection completed.");