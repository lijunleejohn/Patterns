namespace EDC.Saga.Infrastructure.Persistence;

public class OutboxMessage
{
    public Guid Id { get; set; } = Guid.NewGuid();

    public string EventType { get; set; } = string.Empty;

    public string Payload { get; set; } = string.Empty;

    public DateTime CreatedAtUtc { get; set; } = DateTime.UtcNow;

    public DateTime? PublishedAtUtc { get; set; }

    public int RetryCount { get; set; } = 0;
    public string Destination { get; set; } = string.Empty;
}