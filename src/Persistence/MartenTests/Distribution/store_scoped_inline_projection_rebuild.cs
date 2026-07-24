using IntegrationTests;
using JasperFx.Core.Reflection;
using JasperFx.Events;
using JasperFx.Events.Projections;
using Marten;
using MartenTests.Distribution.TripDomain;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using Shouldly;
using Weasel.Postgresql;
using Wolverine;
using Wolverine.Marten;
using Wolverine.Runtime.Agents;
using Wolverine.Tracking;
using Xunit;

namespace MartenTests.Distribution;

// GH-3618: when the same Inline projection name is registered in more than one store and neither has a
// live agent, the store-aware TryRebuildRegisteredProjectionAsync overload must rebuild only the store
// the caller selected — the unscoped overload walks every store first-match-wins and cannot narrow it.
public class store_scoped_inline_projection_rebuild : IAsyncLifetime
{
    private IHost _host = null!;

    public async Task InitializeAsync()
    {
        await using (var conn = new NpgsqlConnection(Servers.PostgresConnectionString))
        {
            await conn.OpenAsync();
            await conn.DropSchemaAsync("scoped_rebuild_main");
            await conn.DropSchemaAsync("scoped_rebuild_anc");
            await conn.CloseAsync();
        }

        _host = await Host.CreateDefaultBuilder()
            .UseWolverine(opts =>
            {
                opts.Services.AddMarten(m =>
                    {
                        m.DisableNpgsqlLogging = true;
                        m.Connection(Servers.PostgresConnectionString);
                        m.DatabaseSchemaName = "scoped_rebuild_main";
                        m.Projections.Add<TripProjection>(ProjectionLifecycle.Inline);
                    })
                    .IntegrateWithWolverine(m => m.UseWolverineManagedEventSubscriptionDistribution = true);

                opts.Services.AddMartenStore<IStoreScopedRebuildStore>(m =>
                    {
                        m.DisableNpgsqlLogging = true;
                        m.Connection(Servers.PostgresConnectionString);
                        m.DatabaseSchemaName = "scoped_rebuild_anc";
                        m.Projections.Add<TripProjection>(ProjectionLifecycle.Inline);
                    })
                    .IntegrateWithWolverine();

                opts.Discovery.DisableConventionalDiscovery();
            }).StartAsync();
    }

    public async Task DisposeAsync()
    {
        _host.GetRuntime().Agents.DisableHealthChecks();
        await _host.StopAsync();
        _host.Dispose();
    }

    [Fact]
    public async Task store_scoped_rebuild_only_touches_the_targeted_store()
    {
        var main = _host.Services.GetRequiredService<IDocumentStore>();
        var ancillary = _host.Services.GetRequiredService<IStoreScopedRebuildStore>();
        var mainIdentity = main.As<IEventStore>().Identity;
        var ancillaryIdentity = ancillary.As<IEventStore>().Identity;

        var mainStreamId = Guid.NewGuid();
        var ancillaryStreamId = Guid.NewGuid();

        await using (var session = main.LightweightSession())
        {
            session.Events.StartStream<Trip>(mainStreamId, new TripStarted { Day = 1 }, new TripEnded { Day = 2 });
            await session.SaveChangesAsync();
        }

        await using (var session = ancillary.LightweightSession())
        {
            session.Events.StartStream<Trip>(ancillaryStreamId, new TripStarted { Day = 1 }, new TripEnded { Day = 2 });
            await session.SaveChangesAsync();
        }

        await wipeTripsAsync(main);
        await wipeTripsAsync(ancillary);

        var family = _host.Services.GetServices<IAgentFamily>()
            .OfType<EventSubscriptionAgentFamily>().Single();

        // Rebuild only the main store — ancillary must stay empty.
        (await family.TryRebuildRegisteredProjectionAsync(mainIdentity, "Trip:All", null, CancellationToken.None))
            .ShouldBeTrue();

        await using (var session = main.QuerySession())
        {
            (await session.LoadAsync<Trip>(mainStreamId)).ShouldNotBeNull(
                "Main-store scoped rebuild should restore the main Inline projection.");
        }

        await using (var session = ancillary.QuerySession())
        {
            (await session.LoadAsync<Trip>(ancillaryStreamId)).ShouldBeNull(
                "Main-store scoped rebuild must not touch the ancillary store's read model.");
        }

        // Rebuild only the ancillary store — restores just that store.
        (await family.TryRebuildRegisteredProjectionAsync(ancillaryIdentity, "Trip:All", null,
                CancellationToken.None))
            .ShouldBeTrue();

        await using (var session = ancillary.QuerySession())
        {
            (await session.LoadAsync<Trip>(ancillaryStreamId)).ShouldNotBeNull(
                "Ancillary-store scoped rebuild should restore the ancillary Inline projection.");
        }
    }

    [Fact]
    public async Task returns_false_for_an_unknown_store_identity()
    {
        var family = _host.Services.GetServices<IAgentFamily>()
            .OfType<EventSubscriptionAgentFamily>().Single();

        (await family.TryRebuildRegisteredProjectionAsync(
                new EventStoreIdentity("does-not-exist", "marten"),
                "Trip:All",
                null,
                CancellationToken.None))
            .ShouldBeFalse("An unknown store must report no match so the caller can try other families.");
    }

    private static async Task wipeTripsAsync(IDocumentStore store)
    {
        await using var session = store.LightweightSession();
        session.DeleteWhere<Trip>(_ => true);
        await session.SaveChangesAsync();
    }
}

public interface IStoreScopedRebuildStore : IDocumentStore;
