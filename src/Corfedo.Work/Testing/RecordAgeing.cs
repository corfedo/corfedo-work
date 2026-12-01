using Microsoft.Extensions.DependencyInjection;

namespace Corfedo.Work.Testing;

/// <summary>
/// Ages one record for tests against a store that takes its time from the database's clock, the per-record counterpart
/// of advancing the in-memory store's clock: ageing a record by a span makes it look to every operation as if the span
/// had passed for it. Ageing by the lease duration plus the takeover backoff makes a held record claimable by a
/// takeover, ageing by the time left until its due time makes it due, and a negative span postpones it. Records of
/// other sources and the domain's own fields keep their times.
/// </summary>
/// <remarks>
/// It writes fields the framework owns outside of any rule; production code must not use it. Each call runs in a
/// transaction of its own, so it waits for a transaction that holds the record's lock to end: age a record outside the
/// test's own open transactions. A process's expiry passes learn an aged expiry at their next read, up to the polling
/// interval or the lease duration later, since production expiries only move later. Ageing through
/// <see cref="ForHost"/> makes that host's expiry passes read again at once, so a test that waits for an aged lease's
/// settlement by that host needs no short polling interval.
/// </remarks>
public sealed class RecordAgeing
{
    private readonly IWorkStore store;
    private readonly WorkHost? host;

    /// <summary>Ages records of <paramref name="store"/>; expiry passes learn an aged expiry at their next read.</summary>
    public RecordAgeing(IWorkStore store)
        : this(store, null)
    {
    }

    private RecordAgeing(IWorkStore store, WorkHost? host)
    {
        ArgumentNullException.ThrowIfNull(store);
        this.store = store;
        this.host = host;
    }

    /// <summary>
    /// Ages records of the store of the host whose services are <paramref name="services"/>, and makes the host's
    /// expiry passes read again when a record of a source that settles expiry is aged by a positive span, whether or not
    /// it holds a lease; a pass that finds nothing expired only reads. Other processes still learn an aged expiry at
    /// their next read.
    /// </summary>
    public static RecordAgeing ForHost(IServiceProvider services)
    {
        ArgumentNullException.ThrowIfNull(services);
        return new(services.GetRequiredService<IWorkStore>(), services.GetRequiredService<WorkHost>());
    }

    /// <summary>The longest span a record is aged by, either way: what every store adds to a time in one step.</summary>
    public static readonly TimeSpan MaximumSpan = TimeSpan.FromSeconds(int.MaxValue);

    private ILeaseAgeing Ageing => store.Leases as ILeaseAgeing
        ?? throw new NotSupportedException($"The store's lease store, {store.Leases.GetType().Name}, does not age records.");

    /// <inheritdoc cref="ILeaseAgeing.AgeAsync{TKey}"/>
    public ValueTask<bool> AgeAsync<TKey>(LeaseSource<TKey> source, TKey key, TimeSpan by, CancellationToken cancellationToken = default)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(source);
        if (by > MaximumSpan || by < -MaximumSpan)
        {
            throw new ArgumentOutOfRangeException(nameof(by), by, $"A record is aged by at most {MaximumSpan} either way.");
        }
        return source.Job is { } job
            ? throw new ArgumentException($"Lease source {source.Name} holds jobs of definition {job.Definition}; jobs are not aged.", nameof(source))
            : AgeAndWakeAsync(source, key, by, cancellationToken);
    }

    private async ValueTask<bool> AgeAndWakeAsync<TKey>(LeaseSource<TKey> source, TKey key, TimeSpan by, CancellationToken cancellationToken)
        where TKey : notnull
    {
        var aged = await Ageing.AgeAsync(source, key, by, cancellationToken);
        if (aged && by > TimeSpan.Zero && source.Settles)
        {
            host?.WakeExpiryPasses();
        }
        return aged;
    }

    /// <inheritdoc cref="ILeaseAgeing.AgeAsync{TKey}"/>
    public ValueTask<bool> AgeAsync<TKey>(ReconcileSource<TKey> source, TKey key, TimeSpan by, CancellationToken cancellationToken = default)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(source);
        return AgeAsync(source.Leases, key, by, cancellationToken);
    }
}
