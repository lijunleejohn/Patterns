using EDC.Saga.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace EDC.Saga.Infrastructure.Data;

public class ReadDbContext : DbContext
{
    public ReadDbContext(
        DbContextOptions<ReadDbContext> options)
        : base(options)
    {
    }

    public DbSet<OrderReadModel> Orders =>
        Set<OrderReadModel>();

    // Read-side Inbox for idempotent projection processing
    public DbSet<InboxMessage> InboxMessages =>
        Set<InboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<OrderReadModel>(entity =>
        {
            entity.ToTable("OrderReadModels");

            entity.HasKey(x => x.Id);

            entity.Property(x => x.CustomerName)
                .IsRequired()
                .HasMaxLength(200);

            entity.Property(x => x.Amount)
                .HasPrecision(18, 2);

            entity.Property(x => x.Status)
                .IsRequired()
                .HasMaxLength(50);
        });

        modelBuilder.Entity<InboxMessage>(entity =>
        {
            entity.ToTable("InboxMessages");

            entity.HasKey(x => new
            {
                x.Id,
                x.Consumer
            });

            entity.Property(x => x.Consumer)
                .IsRequired()
                .HasMaxLength(100);
        });
    }
}