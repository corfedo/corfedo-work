<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/corfedo-logo-dark.svg">
    <img src="docs/images/corfedo-logo-light.svg" alt="Corfedo" width="280">
  </picture>
</p>

<h1 align="center">Corfedo Work</h1>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0"></a>
  <a href="https://dotnet.microsoft.com/"><img src="https://img.shields.io/badge/.NET-10-512BD4.svg" alt=".NET 10"></a>
  <a href="https://www.nuget.org/packages/Corfedo.Work"><img src="https://img.shields.io/nuget/v/Corfedo.Work.svg" alt="NuGet"></a>
  <a href="https://github.com/corfedo/corfedo-work/actions/workflows/ci.yml"><img src="https://github.com/corfedo/corfedo-work/actions/workflows/ci.yml/badge.svg" alt="Tests"></a>
</p>

**Background work for .NET that lives in your database and commits in your transactions.** You request work in the
same transaction as the change that needs it, so a rollback leaves nothing behind. There is no broker, no scheduler
process and no second database. It runs on PostgreSQL and SQL Server.

## Leases, fences and wake-ups

Work is stored as rows in your database, and the processes that run it wake when a transaction makes it due.

- **Crashed workers.** If a worker dies, another replica can reclaim its work when the short lease expires. You run no
  cleanup job for stuck work.
- **Stale workers.** A transaction that calls `GuardAsync` fails once the worker has lost its lease, even if the
  worker keeps running.
- **Prompt start.** The commit of a transaction that makes work due wakes the workers at once, and work starts as
  capacity allows. If a wake-up is missed, it starts later on a slower schedule.

Jobs, cron schedules, leases on your own tables and reconciliation all work this way.

## A first job

```sh
dotnet add package Corfedo.Work.PostgreSql   # or Corfedo.Work.SqlServer
dotnet add package Npgsql.DependencyInjection   # PostgreSQL: registers the NpgsqlDataSource
```

**Define the job:** its arguments, a definition with a stable key, and a handler.

```csharp
public sealed record WelcomeArgs(long UserId);

public static class Jobs
{
    public static readonly JobDefinition<WelcomeArgs> Welcome = JobDefinition.Create<WelcomeArgs>("users.welcome");
}

public sealed class SendWelcome : IJobHandler<WelcomeArgs>
{
    public async ValueTask<JobDisposition> RunAsync(WelcomeArgs args, JobRun run, CancellationToken ct)
    {
        // Send the email. A thrown exception retries the job after a backoff, three attempts by default.
        return JobResult.Completed;
    }
}
```

Job arguments must serialize to JSON. A definition with a policy (attempts, backoff, limits) also takes a revision: increase it
whenever the policy changes, so replicas on different releases agree on one policy.

**Register the store and the job** in `Program.cs`. The store uses the `NpgsqlDataSource` in the container and creates
its tables in the `work` schema at startup.

```csharp
builder.Services.AddNpgsqlDataSource(builder.Configuration.GetConnectionString("app")!);   // Npgsql.DependencyInjection
builder.Services.AddPostgreSqlWorkStore();
// or: builder.Services.AddSqlServerWorkStore(builder.Configuration.GetConnectionString("app")!);
builder.Services.AddWork(work => work.AddJob<WelcomeArgs, SendWelcome>(Jobs.Welcome));
```

**Request it in the transaction that creates the user.** If the transaction rolls back, the job was never requested.

```csharp
await using var transaction = await connection.BeginTransactionAsync(ct);
// INSERT INTO users ...
await jobs.RequestAsync(transaction, Jobs.Welcome, new WelcomeArgs(42), cancellationToken: ct);
await transaction.CommitAsync(ct);
```

`jobs` is `JobOperations` from dependency injection. With EF Core, add `Corfedo.Work.EntityFrameworkCore` and pass
`db.Database.WorkTransaction()` instead; see [transactions](docs/guides/transactions.md).

## When Corfedo Work fits

It is a good fit if you have seen any of these:

- A job ran before the row it needed was committed, or a rollback left the job behind.
- A killed pod left a job "processing" until someone reset it.
- A worker whose lock had expired kept writing after another worker took over.
- Two replicas both ran the nightly cron job.
- One tenant's backlog starved every other tenant.
- A status column in your table drifted from the job framework's own state.

Limits:

- Work runs at least once. Writes to the same database that check the lease are safe from a stale worker, but an email or an HTTP call
  cannot be taken back. Deduplicate them with the run's stable execution id.
- It is not a message bus and not a workflow engine that replays code.
- It has no dashboard. Status, history and incidents are APIs and OpenTelemetry signals.

## Jobs, leases, reconciliation and signals

| You want to | Use | Guide |
|---|---|---|
| Run jobs now, later or on a cron schedule, with retries, merging, chains and calendars | Jobs | [Jobs](docs/guides/jobs.md) |
| Run long work on a row you own, such as an import or an agent run, with crash recovery and fenced writes | Leases | [Leases](docs/guides/leases.md) |
| Bring a row in line with its latest settings, merging rapid changes into one run | Reconciliation | [Reconciliation](docs/guides/reconciliation.md) |
| Wake `BackgroundService`s in every replica when a transaction commits | Signals | [Signals](docs/guides/signals.md) |

Each part works alone: signals need no framework tables, and leases need no jobs.

A lease on your own table looks like this. The handler holds the row while it runs. `GuardAsync` checks the lease in your transaction and throws if another worker took over:

```csharp
public static readonly LeaseSource<long> Imports = LeaseSource.Define("imports",
    StoreLocation.Table("public", "imports"), KeyCodec.Int64("id"),
    new LeasePolicy { Duration = TimeSpan.FromMinutes(2) });

public sealed class ImportRunner(AppDb db) : ILeaseHandler<long>
{
    public async ValueTask RunAsync(LeaseRun<long> run, CancellationToken ct)
    {
        await using var transaction = await db.Database.BeginTransactionAsync(ct);
        var work = db.Database.WorkTransaction();
        await run.GuardAsync(work, ct);   // throws if another worker took over
        // ... import and write the results ...
        await db.SaveChangesAsync(ct);
        await run.EndAsync(work, cancellationToken: ct);
        await transaction.CommitAsync(ct);
    }

    // Called when a row took its worker down LeasePolicy.MaximumTakeovers times, if the policy sets a limit.
    public ValueTask ExhaustedAsync(LeaseRun<long> run, CancellationToken ct) => ValueTask.CompletedTask;
}
```

## Packages

| Package | Contents |
|---|---|
| `Corfedo.Work.PostgreSql` | The PostgreSQL store. Install it, and it brings in `Corfedo.Work`. |
| `Corfedo.Work.SqlServer` | The SQL Server store, for SQL Server 2022 and later. Install it, and it brings in `Corfedo.Work`. |
| `Corfedo.Work` | Jobs, leases, reconciliation, signals and the host integration. |
| `Corfedo.Work.EntityFrameworkCore` | Optional: `DbContext` transactions, lease columns on entities, wake-ups on save. |
| `Corfedo.Work.InMemory` | An in-memory store with a controllable clock, for tests. |
| `Corfedo.Work.Conformance` | The test suite a store provider must pass. |

The packages depend on each other's exact version, so update them together.

## Coming from another scheduler

Each guide maps the concepts and shows one job rewritten:

- [Hangfire](docs/guides/migrating/hangfire.md): `Enqueue`, `Schedule` and `RecurringJob` become typed job requests.
- [Quartz.NET](docs/guides/migrating/quartz.md): jobs, triggers and cron expressions, including the differences in cron
  syntax.
- [TickerQ](docs/guides/migrating/tickerq.md): ticker functions, time and cron tickers.

## Documentation

- [Guides](docs/README.md#guides): getting started, jobs, leases, reconciliation, signals, transactions, testing and
  production.
- [Design](docs/README.md#design): the guarantees, the decisions behind them and the measurements.

## Status and license

This is version 0.12.0, and the API may change before 1.0. All packages support trimming and Native AOT except
`Corfedo.Work.EntityFrameworkCore`, `Corfedo.Work.SqlServer` and `Corfedo.Work.Conformance`, see
[trimming and Native AOT](docs/guides/native-aot.md). Contributions are welcome through issues and pull requests;
see [CONTRIBUTING](CONTRIBUTING.md).

Corfedo Work is licensed under [Apache-2.0](LICENSE). See [NOTICE](NOTICE) for the reservation of Corfedo names,
logos and brand assets.

## Part of Corfedo

Corfedo Work is developed by [Corfedo](https://github.com/corfedo), which builds code search and dependency security
across all your repositories for developers and AI coding agents.
