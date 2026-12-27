using Microsoft.EntityFrameworkCore;
using EDC.Saga.Domain.Entities;
using EDC.Saga.Infrastructure.Persistence;

namespace EDC.Saga.Infrastructure.Data;

public class WriteDbContext : DbContext
{
    public WriteDbContext(DbContextOptions<WriteDbContext> options)
        : base(options)
    {
    }

    public DbSet<Order> Orders => Set<Order>();

    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    public DbSet<SagaState> SagaStates => Set<SagaState>();

    public DbSet<InboxMessage> InboxMessages => Set<InboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<Order>(entity =>
        {
            entity.ToTable("Orders");

            entity.HasKey(x => x.Id);

            entity.Property(x => x.CustomerName)
                .IsRequired()
                .HasMaxLength(200);

            entity.Property(x => x.Amount)
                .HasPrecision(18, 2);

            entity.Property(x => x.Status)
                .IsRequired()
                .HasMaxLength(50);

            entity.Property(x => x.CreatedAtUtc)
                .IsRequired();
        });

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable("OutboxMessages");

            entity.HasKey(x => x.Id);

            entity.Property(x => x.EventType)
                .IsRequired()
                .HasMaxLength(200);

            entity.Property(x => x.Destination)
                .IsRequired()
                .HasMaxLength(200)
                .HasDefaultValue("order-events");                

            entity.Property(x => x.Payload)
                .IsRequired();

            entity.Property(x => x.CreatedAtUtc)
                .IsRequired();

            entity.HasIndex(x => x.PublishedAtUtc);
        });

        modelBuilder.Entity<SagaState>(entity =>
        {
            entity.ToTable("SagaStates");

            entity.HasKey(x => x.Id);

            entity.HasIndex(x => x.OrderId)
                .IsUnique();

            entity.Property(x => x.Status)
                .IsRequired()
                .HasMaxLength(50);
        });

        modelBuilder.Entity<InboxMessage>(entity =>
        {
            entity.ToTable("InboxMessages");

            entity.HasKey(x => new { x.Id, x.Consumer });

            entity.Property(x => x.Consumer)
                .HasMaxLength(100)
                .IsRequired();
        });        
    }
}