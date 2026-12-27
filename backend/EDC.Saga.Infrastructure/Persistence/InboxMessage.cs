namespace EDC.Saga.Infrastructure.Persistence;

public class InboxMessage
{
    public Guid Id { get; set; }

    public string Consumer { get; set; } = string.Empty;

    public DateTime ProcessedAtUtc { get; set; } = DateTime.UtcNow;
}