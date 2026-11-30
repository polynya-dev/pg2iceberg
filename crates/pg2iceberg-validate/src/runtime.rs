//! Production handler-tick orchestration, lifted from the binary so
//! the fault-DST exercises the *same* code paths as `pg2iceberg run`.
//!
//! The binary's main `select!` loop owns SIGINT/SIGTERM/sleep
//! plumbing — that part stays in the binary. Everything inside the
//! `for h in ticker.fire_due(now)` block lives here, so changes to
//! handler semantics (compaction policy, watcher cadence, etc.) are
//! tested by the fault-DST automatically.
//!
//! ## Provided ticks
//!
//! - [`run_materialize_tick`] — `Materializer::cycle` plus inline
//!   compaction (when `CompactionConfig` is supplied; only its
//!   delete-file backstop while the cycle left a backlog), with the same
//!   "warn-and-continue on compact_cycle Err" behavior the binary
//!   uses. Returns counts so callers can log.
//! - [`run_watcher_tick`] — builds [`WatcherInputs`] and calls
//!   `InvariantWatcher::check`. Returns the violations vec.
//!
//! Both are async free functions, generic over the Pipeline's
//! Coordinator and Materializer's Catalog. Crash-and-restart, signal
//! handling, and the `select!` itself stay in the binary.

use crate::instrument::Instrumented;
use crate::watcher::{record_slot_health, InvariantViolation, InvariantWatcher, WatcherInputs};
use crate::{validate_startup, SlotState, StartupValidation, TableExistence};
use pg2iceberg_coord::{CoordError, Coordinator};
use pg2iceberg_core::metrics::{labels, names, Labels};
use pg2iceberg_core::{Clock, IdGen, Lsn, Metrics, Phase, TableIdent, TableSchema, Timestamp};
use pg2iceberg_iceberg::{Catalog, CompactionConfig, CompactionOutcome};
use pg2iceberg_logical::spans::record_outcome;
use pg2iceberg_logical::standby::Standby;
use pg2iceberg_logical::work_span;
use pg2iceberg_logical::{
    materializer::{CompactionJob, CompactionPass, MaterializerNamer},
    pipeline::BlobNamer,
    replication_start_lsn,
    runner::{Handler, Schedule, Ticker},
    Materializer, MaterializerError, Pipeline, PipelineError,
};
use pg2iceberg_pg::{DecodedMessage, PgClient, PgError, ReplicationStream, SlotMonitor};
use pg2iceberg_snapshot::{run_snapshot_phase, SnapshotPhaseOutcome, SnapshotSource};
use pg2iceberg_stream::BlobStore;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tracing::field::Empty;
use tracing::Instrument as _;

/// Outcome of one [`run_materialize_tick`] call. The binary logs
/// these counts; the fault-DST asserts on them under faults.
#[derive(Debug, Default)]
pub struct MaterializeTickOutcome {
    /// Rows materialized to Iceberg in this cycle.
    pub rows_committed: usize,
    /// Per-table compaction outcomes, in the order tables were walked.
    /// Empty when compaction was disabled or every table was below
    /// threshold.
    pub compaction: Vec<(TableIdent, CompactionOutcome)>,
    /// Set when compaction failed mid-cycle. The binary logs at warn
    /// (compaction is non-fatal — replication keeps progressing).
    pub compaction_error: Option<String>,
}

/// Run one materializer tick — `cycle()` plus optional inline
/// compaction. Mirrors the binary's `Handler::Materialize` arm.
///
/// **Failure semantics:**
/// - `cycle()` failure → propagates `MaterializerError`. In
///   [`run_logical_main_loop`], transient failures are logged and retried
///   on the next materializer tick while fatal errors (such as a staged-log
///   gap) still stop the loop.
/// - `compact_cycle()` failure → captured in
///   `MaterializeTickOutcome::compaction_error` and returned `Ok`.
///   Compaction is intentionally best-effort: a transient blob-store
///   blip shouldn't kill the pipeline.
pub async fn run_materialize_tick<Cat>(
    materializer: &mut Materializer<Cat>,
    compaction: Option<&CompactionConfig>,
) -> std::result::Result<MaterializeTickOutcome, MaterializerError>
where
    Cat: Catalog + 'static,
{
    let rows_committed = materializer.cycle().await?;

    let mut outcome = MaterializeTickOutcome {
        rows_committed,
        compaction: Vec::new(),
        compaction_error: None,
    };
    if let Some(cfg) = compaction {
        // With a backlog the next tick follows straight away, and dirties
        // again what a pass rewrites: until it's applied, only the
        // delete-file backstop, which readers can't wait for.
        let deferring;
        let cfg = if materializer.backlogged() {
            deferring = cfg.backstop_only();
            &deferring
        } else {
            cfg
        };
        match materializer.compact_cycle(cfg).await {
            Ok(c) => outcome.compaction = c,
            Err(e) => outcome.compaction_error = Some(e.to_string()),
        }
    }
    Ok(outcome)
}

/// A tick while compaction runs beside the materializer ([`Ticks`]):
/// commit the passes prepared since the last one, then a cycle. Failures
/// as for [`run_materialize_tick`]: a pass that fails to commit is
/// captured in the outcome, and leaves its outputs to orphan cleanup.
async fn run_tick_committing<Cat>(
    materializer: &mut Materializer<Cat>,
    passes: Vec<CompactionPass>,
) -> std::result::Result<MaterializeTickOutcome, MaterializerError>
where
    Cat: Catalog + 'static,
{
    let mut compaction = Vec::new();
    let mut compaction_error = None;
    if !passes.is_empty() {
        let span = work_span!(parent: None, "compaction.commit");
        let committed = async {
            for pass in passes {
                let ident = pass.ident().clone();
                match materializer.commit_compaction_pass(pass).await {
                    Ok(Some(outcome)) => compaction.push((ident, outcome)),
                    Ok(None) => {}
                    Err(e) => {
                        compaction_error.get_or_insert_with(|| e.to_string());
                    }
                }
            }
        };
        committed.instrument(span).await;
    }
    let rows_committed = materializer.cycle().await?;
    Ok(MaterializeTickOutcome {
        rows_committed,
        compaction,
        compaction_error,
    })
}

/// Prepare a compaction pass per table, one after another.
async fn prepare_passes<Cat: Catalog + 'static>(
    jobs: Vec<CompactionJob<Cat>>,
) -> Vec<CompactionPass> {
    let mut passes = Vec::with_capacity(jobs.len());
    for job in jobs {
        let span = work_span!("compaction.table", table = %job.ident(), rewritten = Empty);
        passes.push(job.run().instrument(span).await);
    }
    passes
}

/// Run one watcher tick — builds [`WatcherInputs`] and calls
/// [`InvariantWatcher::check`]. Mirrors the binary's
/// `Handler::Watcher` arm.
#[allow(clippy::too_many_arguments)]
pub async fn run_watcher_tick(
    watcher: &InvariantWatcher,
    pipeline_flushed_lsn: Lsn,
    slot_confirmed_flush_lsn: Lsn,
    coord_flushed_lsn: Lsn,
    slot_wal_status: Option<pg2iceberg_pg::WalStatus>,
    slot_safe_wal_size: Option<i64>,
    slot_restart_lsn: Lsn,
    slot_conflicting: bool,
    slot_name: &str,
    group: &str,
    watched_tables: &[TableIdent],
) -> Vec<InvariantViolation> {
    let inputs = WatcherInputs {
        pipeline_flushed_lsn,
        slot_confirmed_flush_lsn,
        coord_flushed_lsn,
        group: group.to_string(),
        watched_tables: watched_tables.to_vec(),
        slot_wal_status,
        slot_safe_wal_size,
        slot_name: slot_name.to_string(),
        slot_restart_lsn,
        slot_conflicting,
    };
    watcher.check(&inputs).await
}

// ── full lifecycle ────────────────────────────────────────────────

#[derive(Debug, Error)]
pub enum LifecycleError {
    #[error("startup validation: {0}")]
    Validation(String),
    #[error("pipeline.flush: {0}")]
    Flush(#[from] PipelineError),
    #[error("materializer.cycle: {0}")]
    Materialize(#[from] MaterializerError),
    #[error("snapshot phase: {0}")]
    Snapshot(#[from] pg2iceberg_snapshot::SnapshotError),
    #[error("replication recv: {0}")]
    Recv(String),
    #[error("pipeline.process: {0}")]
    Process(String),
    #[error("pg client: {0}")]
    Pg(#[from] pg2iceberg_pg::PgError),
    #[error("coord: {0}")]
    Coord(String),
    #[error("catalog: {0}")]
    Catalog(String),
    #[error("config: {0}")]
    Config(String),
    /// Mid-run slot health regression that's unrecoverable from the
    /// pipeline's perspective. Distinct from `Validation` (startup)
    /// so operators can tell "I started cleanly but the slot got
    /// killed under me" from "I refused to start." The watcher
    /// surfaces this when `wal_status` transitions to `Lost` or
    /// `conflicting` flips to true; the main loop propagates it.
    #[error("slot health regressed: {0}")]
    SlotHealth(String),
    /// A background snapshot task (the mid-stream-add path) failed
    /// for one of the configured tables. Surfaced from the main
    /// loop's pending-snapshot channel arm. Distinct from
    /// `Snapshot` (which wraps `pg2iceberg_snapshot::SnapshotError`
    /// from the synchronous fresh-slot path) so operators can tell
    /// "the boot snapshot blew up" from "the live add-table
    /// backfill blew up."
    #[error("background snapshot failed for {ident}: {error}")]
    BackgroundSnapshot { ident: String, error: String },
    /// A materializer tick's task ended without finishing: the runtime
    /// shut down under it.
    #[error("materializer tick: {0}")]
    Tick(String),
    /// The source failed over: the replication stream came back on another
    /// timeline. What the process holds in memory and its work in flight
    /// may rest on coordinator writes the failover lost; a new process
    /// starts from what the coordinator holds.
    #[error("the source failed over from timeline {from} to {to}")]
    FailedOver { from: u32, to: u32 },
}

/// Type alias for backwards-compat — the previous loop-only error
/// variant is now subsumed by [`LifecycleError`].
pub type MainLoopError = LifecycleError;

/// Inputs for [`run_logical_lifecycle`]. The binary builds this with
/// prod components; the fault-DST builds it with sim components — both
/// then call the same lifecycle function. Slot setup, table
/// registration, snapshot phase, main loop, and shutdown drain are
/// *all* in the helper.
#[allow(clippy::type_complexity)]
pub struct LogicalLifecycle<Cat: Catalog + 'static> {
    /// Source PG. Used for slot existence check, publication creation,
    /// slot creation, and `start_replication`.
    pub pg: Arc<dyn PgClient>,
    /// Slot inspection for the watcher. Same impl as `pg` for prod /
    /// sim, but threaded separately so callers don't pay for trait
    /// upcasting (still flaky in stable Rust through 1.86 for
    /// non-supertrait-cast scenarios).
    pub slot_monitor: Arc<dyn SlotMonitor>,
    /// Coordinator. Already migrated by the caller (since `migrate()`
    /// is on the concrete type, not the trait).
    pub coord: Arc<dyn Coordinator>,
    pub catalog: Arc<Cat>,
    pub blob: Arc<dyn BlobStore>,
    pub clock: Arc<dyn Clock>,
    pub id_gen: Arc<dyn IdGen>,
    /// Pre-resolved table schemas. The binary resolves via
    /// `PgClient::discover_schema` (PG-specific); the DST passes
    /// schemas directly. Either way, the lifecycle takes them
    /// pre-resolved.
    pub schemas: Vec<TableSchema>,
    /// Subset of `schemas` whose tables should NOT be snapshotted
    /// (per-table `skip_snapshot: true` in YAML).
    pub skip_snapshot_idents: BTreeSet<TableIdent>,
    /// Slot name + publication name. The lifecycle creates the
    /// publication + slot if absent, then opens replication.
    pub slot_name: String,
    pub publication_name: String,
    /// Make the slot a failover slot, kept on standbys that sync slots
    /// so it survives a failover to one, where the source has them (PG
    /// 17+); elsewhere this does nothing. The lifecycle creates the slot
    /// so, or alters an existing one to match.
    pub slot_failover: bool,
    pub group: String,
    pub schedule: Schedule,
    pub compaction: Option<CompactionConfig>,
    /// Who maintains the tables: pg2iceberg, or their catalog (see
    /// [`pg2iceberg_logical::Maintenance`]).
    pub maintenance: pg2iceberg_logical::Maintenance,
    pub flush_rows: usize,
    /// Materializer step size in change events — the bound on its memory
    /// (see [`Materializer::new`]).
    pub mat_batch_rows: usize,
    /// Most tables the materializer applies at once
    /// ([`Materializer::with_table_concurrency`]).
    pub mat_table_concurrency: usize,
    /// Most bytes of a table's keys the materializer holds
    /// ([`Materializer::with_pk_index_memory`]).
    pub pk_index_memory: usize,
    /// Most tables the initial snapshot reads at once, each on a task of
    /// its own ([`pg2iceberg_snapshot::Snapshotter::run_concurrently`]);
    /// the snapshot source serves them all at once.
    pub snapshot_concurrency: usize,
    /// Built lazily — only invoked if the snapshot phase actually
    /// needs to run (fresh slot, snapshot not already complete). The
    /// binary's factory builds a `PgSnapshotSource`; the DST's factory
    /// returns the harness's `SimPostgres` clone wrapped as a trait
    /// object.
    pub snapshot_source_factory: SnapshotSourceFactory,
    /// Materializer namer. Prod uses `CounterMaterializerNamer`
    /// (counter-suffixed); tests can pass a deterministic namer.
    pub materializer_namer: Arc<dyn MaterializerNamer>,
    /// Pipeline blob namer.
    pub blob_namer: Arc<dyn BlobNamer>,
    /// Metrics surface: the binary's [`Registry`](pg2iceberg_core::Registry),
    /// tests' `InMemoryMetrics`. The lifecycle records the requests it
    /// makes of `coord`, `catalog` and `blob` into it too ([`Instrumented`]).
    pub metrics: Arc<dyn Metrics>,
    /// Blue-green marker mode. When `Some(meta_namespace)`,
    /// pg2iceberg watches `_pg2iceberg.markers` in the source PG
    /// (auto-included in the publication) and emits
    /// `(uuid, table_name, snapshot_id)` rows to a meta-marker
    /// Iceberg table at `<meta_namespace>.markers`. Each marker
    /// observation also triggers an immediate flush+materialize so
    /// the meta-marker rows on blue and green converge to the same
    /// WAL point regardless of timer skew.
    ///
    /// `None` disables marker mode (default).
    pub meta_namespace: Option<String>,
}

/// Boxed future returning the snapshot source. Awkward but unavoidable
/// — we want the factory to be async (PG snapshot tx setup is async)
/// AND to be `dyn`-callable.
pub type SnapshotSourceFactoryFut =
    std::pin::Pin<Box<dyn Future<Output = Result<Box<dyn SnapshotSource>, LifecycleError>> + Send>>;

/// Type alias for the snapshot-source factory closure. The
/// `LogicalLifecycle` field and the helper that consumes it both
/// reference this; named here so clippy's type-complexity lint
/// doesn't fire at every call site.
pub type SnapshotSourceFactory = Box<dyn FnOnce(&[TableSchema]) -> SnapshotSourceFactoryFut + Send>;

/// Run the *complete* logical-replication lifecycle from already-built
/// IO components to clean shutdown. Steps:
///
/// 1. Validate startup (Go's 8 invariants from `pipeline/validate.go`).
/// 2. Check slot existence; if absent, create publication + slot.
/// 3. `start_replication`.
/// 4. Build pipeline + materializer + watcher.
/// 5. Register every schema on the materializer.
/// 6. If slot was fresh, run the snapshot phase via
///    [`pg2iceberg_snapshot::run_snapshot_phase`] using the supplied
///    factory; ack the slot at the snapshot LSN; run a materialize
///    cycle to publish snapshot rows to Iceberg.
/// 7. Run the main loop until `shutdown` resolves (handler dispatch).
/// 8. Drain: final flush, send_standby.
///
/// The lifecycle deliberately does **not** register in the
/// `_pg2iceberg.consumer` group. That registry is the membership list
/// `materializer-only` workers round-robin tables over; in
/// `stream-only` mode an entry for this process would be assigned a
/// share of tables it never materializes. In single-process `run`
/// mode nothing reads it at all.
///
/// **Fault-DST coverage:** every step above is exercised by sim
/// plumbing. Bugs in any step (e.g. forgetting to create the
/// publication, advancing the slot before the snapshot is durable)
/// surface in fault tests automatically.
pub async fn run_logical_lifecycle<Cat, F>(
    lc: LogicalLifecycle<Cat>,
    shutdown: F,
) -> Result<(), LifecycleError>
where
    Cat: Catalog + 'static,
    F: Future<Output = ()> + Unpin + Send,
{
    Phase::Starting.set(lc.metrics.as_ref());
    run_instrumented_lifecycle(instrument(lc), shutdown).await
}

/// `lc`, recording the requests it makes of its catalog, object store
/// and coordinator into its metrics (see [`Instrumented`]).
fn instrument<Cat: Catalog + 'static>(
    lc: LogicalLifecycle<Cat>,
) -> LogicalLifecycle<Instrumented<Cat>> {
    let LogicalLifecycle {
        pg,
        slot_monitor,
        coord,
        catalog,
        blob,
        clock,
        id_gen,
        schemas,
        skip_snapshot_idents,
        slot_name,
        publication_name,
        slot_failover,
        group,
        schedule,
        compaction,
        maintenance,
        flush_rows,
        mat_batch_rows,
        mat_table_concurrency,
        pk_index_memory,
        snapshot_concurrency,
        snapshot_source_factory,
        materializer_namer,
        blob_namer,
        metrics,
        meta_namespace,
    } = lc;
    LogicalLifecycle {
        pg,
        slot_monitor,
        coord: Arc::new(Instrumented::new(coord, metrics.clone(), clock.clone())),
        catalog: Arc::new(Instrumented::new(catalog, metrics.clone(), clock.clone())),
        blob: Arc::new(Instrumented::new(blob, metrics.clone(), clock.clone())),
        clock,
        id_gen,
        schemas,
        skip_snapshot_idents,
        slot_name,
        publication_name,
        slot_failover,
        group,
        schedule,
        compaction,
        maintenance,
        flush_rows,
        mat_batch_rows,
        mat_table_concurrency,
        pk_index_memory,
        snapshot_concurrency,
        snapshot_source_factory,
        materializer_namer,
        blob_namer,
        metrics,
        meta_namespace,
    }
}

async fn run_instrumented_lifecycle<Cat, F>(
    lc: LogicalLifecycle<Cat>,
    shutdown: F,
) -> Result<(), LifecycleError>
where
    Cat: Catalog + 'static,
    F: Future<Output = ()> + Unpin + Send,
{
    // The snapshot phase within makes traces of its own: a snapshot can
    // take hours.
    let started = {
        // Closed here, when startup ends: a span is exported once closed.
        let span = work_span!("startup");
        let started = start(lc).instrument(span.clone()).await;
        record_outcome(&span, &started);
        started
    };
    run_logical_main_loop(started?, shutdown).await
}

/// Everything before the main loop: steps 1-7 of
/// [`run_logical_lifecycle`].
async fn start<Cat: Catalog + 'static>(
    lc: LogicalLifecycle<Cat>,
) -> Result<LogicalLoop<dyn Coordinator, Cat>, LifecycleError> {
    // 1. Fingerprint the source cluster. `IDENTIFY_SYSTEM`'s systemid
    //    is unique per `initdb` and survives clone/replication, so a
    //    stale resume against the wrong cluster (accidental DSN swap,
    //    or blue/green mid-cutover) gets caught here instead of
    //    silently re-using one cluster's LSN against another
    //    cluster's WAL. Sim's `identify_system_id` returns 0, in
    //    which case the stamp + check both no-op.
    // Factory is `FnOnce` — exactly one of the snapshot paths
    // (synchronous fresh-slot OR background mid-stream-add) consumes
    // it. Stash in an `Option` so the compiler can see each branch
    // does its own `take()` rather than tracking a moved field
    // through a runtime mutex of mutually-exclusive blocks.
    let mut factory_slot: Option<SnapshotSourceFactory> = Some(lc.snapshot_source_factory);

    let connected_system_id = lc.pg.identify_system_id().await?;
    if connected_system_id != 0 {
        tracing::info!(
            system_id = connected_system_id,
            "source cluster fingerprinted"
        );
        // Stamp once at startup. Idempotent: matching value is a
        // no-op; mismatch returns SystemIdMismatch and we fail fast
        // before any data writes happen.
        lc.coord
            .set_pipeline_system_identifier(connected_system_id)
            .await
            .map_err(|e| LifecycleError::Coord(e.to_string()))?;
    }
    // One schema serves one consumer group: refuse another before it
    // reads or moves a cursor.
    lc.coord
        .claim_group(&lc.group)
        .await
        .map_err(|e| LifecycleError::Coord(e.to_string()))?;

    // 2. Startup validation. Refuses to start on any of the
    //    invariants `pipeline/validate.go` enforces. Cluster
    //    fingerprint mismatch is now caught above by
    //    `set_pipeline_system_identifier`, so this only runs the
    //    other invariants.
    let server_version_num = lc.pg.server_version_num().await?;
    run_startup_validation(
        lc.pg.as_ref(),
        lc.coord.as_ref(),
        lc.catalog.as_ref(),
        &lc.schemas,
        &lc.slot_name,
        &lc.publication_name,
        server_version_num,
    )
    .await?;
    let failover_supported = pg2iceberg_pg::failover_slots_supported(server_version_num);
    if lc.slot_failover && !failover_supported {
        tracing::info!(
            server_version_num,
            "failover slots need PostgreSQL 17 or later; the replication slot \
             won't survive a failover to a standby"
        );
    }

    // 2. Slot setup. Don't `start_replication` yet — we want the
    //    snapshot phase to run first so we can pass `snap_lsn` as
    //    the stream's start LSN. That way the server-side fence
    //    skips events in `[consistent_point, snap_lsn]` which are
    //    already covered by the snapshot view. Mirrors the
    //    snapshot↔CDC marker-row fence pattern from Go's
    //    `pg2iceberg`, but uses the snapshot tx's
    //    `pg_current_wal_lsn()` directly instead of a real WAL
    //    marker row — same correctness guarantee, simpler wire
    //    format.
    let slot_was_fresh = !lc.pg.slot_exists(&lc.slot_name).await?;
    // Iceberg-side identifiers — used for coord state, watcher,
    // catalog ops. The PG-side counterpart is `s.pg_ident()` and is
    // built only at the publication / table-OID call sites below.
    let table_idents: Vec<TableIdent> = lc.schemas.iter().map(|s| s.ident.clone()).collect();
    // Auto-include `_pg2iceberg.markers` in the publication when
    // marker mode is enabled. The bluegreen replication
    // publication (between blue and green PGs) must ALSO include
    // it — that's the operator's responsibility, documented in
    // the blue-green example README.
    let markers_table_ident = TableIdent {
        namespace: pg2iceberg_core::Namespace(vec!["_pg2iceberg".into()]),
        name: "markers".into(),
    };
    // PG-side idents for the publication — namespace = source PG
    // schema, not Iceberg `sink.namespace`.
    let mut pub_table_idents: Vec<TableIdent> = lc.schemas.iter().map(|s| s.pg_ident()).collect();
    if lc.meta_namespace.is_some() {
        pub_table_idents.push(markers_table_ident.clone());
    }
    if slot_was_fresh {
        if let Err(e) = lc
            .pg
            .create_publication(&lc.publication_name, &pub_table_idents)
            .await
        {
            tracing::warn!(error = %e, "create_publication failed; assuming it exists");
        }
        let failover = lc.slot_failover && failover_supported;
        let cp = lc.pg.create_slot(&lc.slot_name, failover).await?;
        tracing::info!(slot = %lc.slot_name, ?cp, failover, "replication slot created");
        // Bootstrap the tamper-detection baseline. PG sets the new
        // slot's `confirmed_flush_lsn` to its `consistent_point`;
        // stamping that value into our record means subsequent
        // startup checks have a real baseline (zero would skip the
        // check). Failing here is fatal — a fresh slot without a
        // stamped baseline is a tamper-detection blind spot.
        lc.coord
            .set_flushed_lsn(cp)
            .await
            .map_err(|e| LifecycleError::Coord(e.to_string()))?;
    } else {
        tracing::info!(slot = %lc.slot_name, "replication slot exists, resuming");
        if failover_supported {
            reconcile_slot_failover(lc.pg.as_ref(), &lc.slot_name, lc.slot_failover).await;
        }
    }

    // 2.5. Reconcile publication membership. pg2iceberg fully owns
    //      the publication — the operator's YAML is the source of
    //      truth, and on every restart the lifecycle ensures the
    //      publication contains every configured table. New tables
    //      added to YAML get an `ALTER PUBLICATION ADD TABLE` here
    //      (fresh-slot path's `create_publication` covers them
    //      already; this also fills in any gap left by an earlier
    //      `create_publication failed; assuming it exists` warn).
    //      Idempotent at the trait surface — already-member is
    //      treated as success, so a crash between ALTER and the
    //      downstream snapshot stamp resumes cleanly.
    let pub_members_now: BTreeSet<TableIdent> = lc
        .pg
        .publication_tables(&lc.publication_name)
        .await
        .map(|v| v.into_iter().collect())
        .unwrap_or_default();
    for pg_ident in &pub_table_idents {
        if !pub_members_now.contains(pg_ident) {
            lc.pg
                .alter_publication_add_table(&lc.publication_name, pg_ident)
                .await?;
            tracing::info!(
                publication = %lc.publication_name,
                table = %pg_ident,
                "publication extended (operator added table to YAML)"
            );
        }
    }

    // 3. Build pipeline + materializer + register tables.
    let mut pipeline = Pipeline::with_metrics(
        Arc::clone(&lc.coord),
        Arc::clone(&lc.blob),
        Arc::clone(&lc.blob_namer),
        lc.flush_rows,
        Arc::clone(&lc.metrics),
    );
    // It consumes the replication stream; a restart resumes past what
    // it staged.
    pipeline.track_replication();
    // Staged with each schema change, for columns added with a default.
    pipeline.read_column_defaults(Arc::new(Arc::clone(&lc.pg)));
    // Register per-table primary keys so the pipeline can split
    // `UPDATE` events that change the PK into `Delete(old)` +
    // `Update(new)` — otherwise the old PK would stay orphaned in
    // Iceberg.
    for s in &lc.schemas {
        let pk_cols: Vec<pg2iceberg_core::ColumnName> = s
            .primary_key_columns()
            .map(|c| pg2iceberg_core::ColumnName(c.name.clone()))
            .collect();
        if !pk_cols.is_empty() {
            pipeline.register_primary_keys(s.ident.clone(), pk_cols);
        }
        // Register the PG → Iceberg ident translation so pgoutput
        // ChangeEvents (keyed by PG schema) get retagged to the
        // Iceberg-side ident before staging. No-op when the two
        // idents are equal (legacy `sink.namespace = pg_schema`
        // configs).
        let pg_ident = s.pg_ident();
        if pg_ident != s.ident {
            pipeline.register_table_translation(pg_ident, s.ident.clone());
        }
    }
    if lc.meta_namespace.is_some() {
        pipeline.enable_markers(markers_table_ident.clone());
    }
    let mut materializer: Materializer<Cat> = Materializer::with_metrics(
        Arc::clone(&lc.coord),
        Arc::clone(&lc.blob),
        Arc::clone(&lc.catalog),
        Arc::clone(&lc.materializer_namer),
        &lc.group,
        lc.mat_batch_rows,
        Arc::clone(&lc.metrics),
    )
    .with_table_concurrency(lc.mat_table_concurrency)
    .with_pk_index_memory(lc.pk_index_memory);
    materializer.set_catalog_cache_ttl(
        Arc::clone(&lc.clock),
        pg2iceberg_logical::CachingCatalog::<Cat>::DEFAULT_TTL,
    );
    materializer.set_maintenance(lc.maintenance);
    // Its commits and deletes of staged files wait for the standby the
    // source fails over to, once replication starts.
    let standby = Arc::new(StreamStandby::new(Arc::clone(&lc.pg)));
    materializer.set_standby(standby.clone());
    // Tables that need a backfill snapshot before any of their CDC
    // events are applied to Iceberg. Computed here so we can register
    // each schema with the right gate (`register_table_pending` vs
    // `register_table`). The list drives the spawn-background-task
    // logic later — empty when there's nothing to backfill.
    let mut pending_backfill: Vec<TableSchema> = Vec::new();
    for schema in &lc.schemas {
        // skip_snapshot=true is the operator's "I've already
        // populated this table externally; don't backfill" toggle —
        // these tables are never pending. Fresh-slot path runs the
        // synchronous snapshot phase below, so non-skip tables
        // there also aren't pending. Only the non-fresh-slot case
        // with a missing or incomplete coord row counts as pending.
        let needs_backfill = !slot_was_fresh
            && !lc.skip_snapshot_idents.contains(&schema.ident)
            && lc
                .coord
                .table_state(&schema.ident)
                .await
                .map_err(|e| LifecycleError::Coord(e.to_string()))?
                .map(|s| !s.snapshot_complete)
                .unwrap_or(true);
        if needs_backfill {
            materializer
                .register_table_pending(schema.clone())
                .await
                .map_err(|e| LifecycleError::Catalog(e.to_string()))?;
            pending_backfill.push(schema.clone());
            tracing::info!(
                table = %schema.ident,
                "table needs backfill snapshot (gated until background task completes)"
            );
        } else {
            materializer
                .register_table(schema.clone())
                .await
                .map_err(|e| LifecycleError::Catalog(e.to_string()))?;
        }
        // Same PG → Iceberg ident translation as the pipeline,
        // applied here so schema-evolution Relation messages from
        // pgoutput find their target table when `sink.namespace`
        // differs from the PG schema.
    }
    if let Some(meta_ns) = &lc.meta_namespace {
        // Enable meta-marker emission. The materializer creates the
        // meta-marker Iceberg table in `<meta_namespace>.markers`
        // if missing.
        let meta_schema =
            pg2iceberg_logical::materializer::meta_marker_table_schema(meta_ns, "markers");
        materializer
            .enable_meta_markers(meta_schema)
            .await
            .map_err(|e| LifecycleError::Catalog(e.to_string()))?;
        // Enable the four control-plane meta tables (commits,
        // checkpoints, compactions, maintenance). They share the
        // same `meta_ns` as the markers table — a single config
        // toggle (`sink.meta_namespace`) opts in to the full
        // observability surface. Worker id stays empty in the
        // single-process port; distributed mode (gap #3) will
        // populate it.
        materializer
            .enable_meta_recording(meta_ns, "")
            .await
            .map_err(|e| LifecycleError::Catalog(e.to_string()))?;
    }
    tracing::info!(count = lc.schemas.len(), "tables registered");

    // 5. Snapshot phase (only on fresh slot). Returns the snapshot
    //    LSN we'll use as the replication start LSN — this is the
    //    snapshot↔CDC fence.
    let snap_lsn: Option<Lsn> = if slot_was_fresh {
        let to_snapshot: Vec<TableSchema> = lc
            .schemas
            .iter()
            .filter(|s| !lc.skip_snapshot_idents.contains(&s.ident))
            .cloned()
            .collect();
        if to_snapshot.is_empty() {
            tracing::info!(
                "snapshot phase: every configured table is skip_snapshot=true; nothing to do"
            );
            None
        } else {
            let source: Arc<dyn pg2iceberg_snapshot::SnapshotSource> = (factory_slot
                .take()
                .expect("factory_slot consumed before fresh-slot snapshot path"))(
                &to_snapshot
            )
            .await?
            .into();
            tracing::info!(
                count = to_snapshot.len(),
                snap_lsn = ?source.snapshot_lsn().await?,
                "snapshot phase starting"
            );
            Phase::Snapshotting.set(lc.metrics.as_ref());
            // Look up `pg_class.oid` for each schema so the snapshotter
            // can stamp `cp.snapshoted_table_oids` on completion. This
            // is what powers startup invariant 11 (TableIdentityChanged)
            // on subsequent runs.
            let mut table_oids: std::collections::BTreeMap<TableIdent, u32> =
                std::collections::BTreeMap::new();
            for s in &lc.schemas {
                let oid = lc.pg.table_oid(s.pg_schema(), &s.ident.name).await?;
                if let Some(v) = oid {
                    table_oids.insert(s.ident.clone(), v);
                }
            }
            // Written straight to the tables, not staged: Postgres serves
            // the rows again should it fail.
            match run_snapshot_phase(
                source,
                Arc::clone(&lc.coord),
                &lc.schemas,
                &lc.skip_snapshot_idents,
                &table_oids,
                &mut materializer,
                // A chunk is what the pipeline holds of changes.
                lc.flush_rows,
                Some(pg2iceberg_snapshot::Concurrency {
                    tables: lc.snapshot_concurrency,
                    // A task of its own, for its CPU: reading and staging a
                    // chunk is mostly decoding and encoding rows.
                    spawn: Arc::new(|table| {
                        tokio::spawn(table.in_current_span());
                    }),
                }),
            )
            .await?
            {
                SnapshotPhaseOutcome::Skipped => {
                    tracing::info!("snapshot phase: skipped (checkpoint says complete)");
                    None
                }
                SnapshotPhaseOutcome::Completed { snapshot_lsn } => {
                    tracing::info!(?snapshot_lsn, "snapshot phase complete");
                    Some(snapshot_lsn)
                }
            }
        }
    } else {
        None
    };

    // 5b. Background snapshot for mid-stream-added tables. Triggered
    //     when the slot already exists (so step 5's synchronous
    //     fresh-slot snapshot didn't run) and at least one configured
    //     table has no `snapshot_complete = true` row in coord. The
    //     task runs concurrently with the main loop's CDC processing —
    //     existing tables don't pause for the new table's backfill.
    //     The materializer's per-table `gated_until_snapshot` gate
    //     keeps CDC events for the pending tables out of Iceberg
    //     until the task signals completion via the channel.
    let (pending_snapshot_handle, pending_snapshot_rx) = if !slot_was_fresh
        && !pending_backfill.is_empty()
    {
        let mut table_oids: std::collections::BTreeMap<TableIdent, u32> =
            std::collections::BTreeMap::new();
        for s in &pending_backfill {
            if let Some(oid) = lc.pg.table_oid(s.pg_schema(), &s.ident.name).await? {
                table_oids.insert(s.ident.clone(), oid);
            }
        }
        // Per-table primary keys + ident translations the
        // background pipeline needs to mirror the main pipeline's
        // configuration. Computed once here so the spawned task
        // closure stays `'static`.
        let pk_per_table: std::collections::BTreeMap<TableIdent, Vec<pg2iceberg_core::ColumnName>> =
            pending_backfill
                .iter()
                .map(|s| {
                    (
                        s.ident.clone(),
                        s.primary_key_columns()
                            .map(|c| pg2iceberg_core::ColumnName(c.name.clone()))
                            .collect(),
                    )
                })
                .collect();
        let translation_per_table: std::collections::BTreeMap<TableIdent, TableIdent> =
            pending_backfill
                .iter()
                .map(|s| (s.pg_ident(), s.ident.clone()))
                .collect();

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<PendingSnapshotMsg>();
        let factory = factory_slot
            .take()
            .expect("factory_slot consumed before background snapshot path");
        let coord_for_task = Arc::clone(&lc.coord);
        let blob_for_task = Arc::clone(&lc.blob);
        let blob_namer_for_task = Arc::clone(&lc.blob_namer);
        let metrics_for_task = Arc::clone(&lc.metrics);
        let flush_rows = lc.flush_rows;
        let pending_for_task = pending_backfill.clone();
        let handle = tokio::spawn(async move {
            run_pending_snapshot_task(
                factory,
                pending_for_task,
                coord_for_task,
                blob_for_task,
                blob_namer_for_task,
                metrics_for_task,
                flush_rows,
                pk_per_table,
                translation_per_table,
                table_oids,
                flush_rows,
                tx,
            )
            .await;
        });
        tracing::info!(
            count = pending_backfill.len(),
            "background snapshot task spawned for mid-stream-added tables"
        );
        (Some(handle), Some(rx))
    } else {
        (None, None)
    };

    // 6. start_replication AT the right LSN. Snapshot↔CDC fence:
    //    - Fresh slot + snapshot ran: start at snap_lsn. Server
    //      skips events in [consistent_point, snap_lsn] which are
    //      already covered by the snapshot. No duplicates.
    //    - Fresh slot + snapshot skipped: start at consistent_point
    //      (Lsn 0 = "use confirmed_flush_lsn", which is the slot's
    //      initial position).
    //    - Resuming slot: start past what the pipeline already
    //      staged, which can lead the slot's confirmed_flush_lsn (see
    //      `replication_start_lsn`).
    let start_lsn = replication_start_lsn(&*lc.coord, snap_lsn).await?;
    let timeline = lc.pg.timeline().await?;
    let stream = lc
        .pg
        .start_replication(&lc.slot_name, start_lsn, &lc.publication_name)
        .await?;
    // Positions the stream sent before: what was staged (not the snapshot
    // LSN, which it didn't send), and what the slot was acked to.
    let staged = lc
        .coord
        .replicated_lsn()
        .await
        .map_err(|e| LifecycleError::Coord(e.to_string()))?;
    let confirmed = lc.pg.slot_confirmed_flush_lsn(&lc.slot_name).await?;
    standby.sent(staged.max(confirmed.unwrap_or(Lsn::ZERO)));
    standby.streaming();
    // 7. Record the snapshot LSN as flushed, so the main loop's first
    //    acks advance the slot's confirmed_flush_lsn to it — once a
    //    standby has the record (see [`AckGate`]) — and the server can
    //    recycle WAL behind it.
    if let Some(snapshot_lsn) = snap_lsn {
        lc.coord
            .set_flushed_lsn(snapshot_lsn)
            .await
            .map_err(|e| LifecycleError::Coord(e.to_string()))?;
    }
    let recorded_lsn = lc
        .coord
        .flushed_lsn()
        .await
        .map_err(|e| LifecycleError::Coord(e.to_string()))?;

    // 8-9. Main loop + drain.
    let watched_tables = table_idents.clone();
    let watcher = InvariantWatcher::new(Arc::clone(&lc.coord), Arc::clone(&lc.metrics));
    let slot_monitor = lc.slot_monitor.clone();
    Phase::Running.set(lc.metrics.as_ref());
    let loop_state = LogicalLoop {
        pipeline,
        materializer: Some(materializer),
        stream,
        pg: Arc::clone(&lc.pg),
        publication_name: lc.publication_name,
        snapshot_lsn: snap_lsn,
        recorded_lsn,
        ack_gate: AckGate::default(),
        standby,
        timeline,
        coord: Arc::clone(&lc.coord),
        slot_monitor,
        watcher,
        clock: Arc::clone(&lc.clock),
        watched_tables,
        group: lc.group,
        slot_name: lc.slot_name,
        schedule: lc.schedule,
        compaction: lc.compaction,
        pending_snapshot_rx,
        pending_snapshot_handle,
        metrics: lc.metrics,
    };
    Ok(loop_state)
}

/// Make an existing slot a failover slot, or stop it being one, as
/// `want` says, on a source that has them. Not fatal: a slot that can't
/// be altered — a dead connection's walsender still holds it, say —
/// replicates all the same, only not to standbys, and the next start
/// tries again.
async fn reconcile_slot_failover(pg: &dyn PgClient, slot: &str, want: bool) {
    let current = match pg.slot_health(slot).await {
        Ok(health) => health.and_then(|h| h.failover),
        Err(e) => {
            tracing::warn!(slot, error = %e, "couldn't read the replication slot's failover");
            return;
        }
    };
    if current.is_none_or(|failover| failover == want) {
        return;
    }
    match pg.set_slot_failover(slot, want).await {
        Ok(()) => tracing::info!(slot, failover = want, "replication slot failover changed"),
        Err(e) => tracing::warn!(
            slot,
            failover = want,
            error = %e,
            "couldn't change the replication slot's failover; the next start tries again"
        ),
    }
}

/// Bridge between [`crate::validate_startup`] (sync) and the lifecycle
/// helper. Reads each registered table's per-row state from coord,
/// queries catalog + slot state, runs the invariants. Errors with
/// [`LifecycleError::Validation`] on any violation.
#[allow(clippy::too_many_arguments)]
async fn run_startup_validation<Cat: Catalog + ?Sized>(
    pg: &dyn PgClient,
    coord: &dyn Coordinator,
    catalog: &Cat,
    schemas: &[TableSchema],
    slot_name: &str,
    publication_name: &str,
    server_version_num: i32,
) -> Result<(), LifecycleError> {
    // One round-trip lookup of the publication's current tables;
    // we'll cross-reference each schema below. Empty list when the
    // publication doesn't exist (covered by the OrphanedSlot /
    // create_publication paths in step 2 of the lifecycle).
    let pub_members: std::collections::BTreeSet<TableIdent> = pg
        .publication_tables(publication_name)
        .await
        .map(|v| v.into_iter().collect())
        .unwrap_or_default();
    let mut tables: Vec<TableExistence> = Vec::with_capacity(schemas.len());
    for schema in schemas {
        let meta = catalog
            .load_table(&schema.ident)
            .await
            .map_err(|e| LifecycleError::Catalog(e.to_string()))?;
        let iceberg_name = format!("{}.{}", schema.ident.namespace, schema.ident.name);
        let pg_ident = schema.pg_ident();
        let pg_oid = pg.table_oid(schema.pg_schema(), &schema.ident.name).await?;
        // Per-table snapshot state from `_pg2iceberg.tables`. Cheap
        // single-row reads — one per registered table at startup.
        let stored_state = coord
            .table_state(&schema.ident)
            .await
            .map_err(|e| LifecycleError::Coord(e.to_string()))?;
        tables.push(TableExistence {
            pg_table: pg_ident.clone(),
            iceberg_name,
            existed: meta.is_some(),
            current_snapshot_id: meta.and_then(|m| m.current_snapshot_id),
            current_pg_oid: pg_oid,
            in_publication: pub_members.contains(&pg_ident),
            stored_state,
        });
    }
    // One round-trip combined slot probe — covers exists,
    // restart_lsn, confirmed_flush_lsn, wal_status, conflicting,
    // safe_wal_size.
    let slot = match pg.slot_health(slot_name).await? {
        Some(h) => SlotState {
            exists: true,
            restart_lsn: h.restart_lsn,
            confirmed_flush_lsn: h.confirmed_flush_lsn,
            wal_status: h.wal_status,
            conflicting: h.conflicting,
        },
        None => SlotState {
            exists: false,
            restart_lsn: Lsn::ZERO,
            confirmed_flush_lsn: Lsn::ZERO,
            wal_status: None,
            conflicting: false,
        },
    };
    // Our durable record of the highest LSN we've ever told the slot
    // to flush past. `Lsn::ZERO` means no record yet (fresh install
    // / no slot baseline) — the validator skips the tamper check
    // in that case.
    let coord_flushed_lsn = coord
        .flushed_lsn()
        .await
        .map_err(|e| LifecycleError::Coord(e.to_string()))?;
    let v = StartupValidation {
        tables,
        slot,
        slot_name: slot_name.to_string(),
        publication_name: publication_name.to_string(),
        coord_flushed_lsn,
        server_version_num,
    };
    validate_startup(&v).map_err(|e| LifecycleError::Validation(e.to_string()))
}

/// Owned bundle of the post-construction state the main loop runs
/// against. The binary builds this with prod components; the
/// fault-DST builds it with sim components — both then call
/// [`run_logical_main_loop`] to execute the same handler-dispatch +
/// drain logic.
pub struct LogicalLoop<C: Coordinator + ?Sized + 'static, Cat: Catalog + 'static> {
    pub pipeline: Pipeline<C>,
    /// `None` while a materializer tick, on a task of its own, has it
    /// (see [`run_logical_main_loop`]).
    pub materializer: Option<Materializer<Cat>>,
    pub stream: Box<dyn ReplicationStream>,
    /// Source PG, to reopen `stream` when it drops (see
    /// [`run_logical_main_loop`]).
    pub pg: Arc<dyn PgClient>,
    pub publication_name: String,
    /// The snapshot LSN `stream` started at, if the snapshot phase just
    /// ran: a reopened stream starts past it too.
    pub snapshot_lsn: Option<Lsn>,
    /// [`Coordinator::flushed_lsn`] as this process last stamped or read
    /// it: how far the slot may be acked (see [`record_and_ack`]).
    pub recorded_lsn: Lsn,
    /// How far of `recorded_lsn` a standby surely has (see [`AckGate`]).
    pub ack_gate: AckGate,
    /// The standby the source fails over to, as the stream shows it.
    pub standby: Arc<StreamStandby>,
    /// The source's timeline as replication started (see
    /// [`LifecycleError::FailedOver`]).
    pub timeline: u32,
    pub coord: Arc<dyn Coordinator>,
    pub slot_monitor: Arc<dyn SlotMonitor>,
    pub watcher: InvariantWatcher,
    pub clock: Arc<dyn Clock>,
    pub watched_tables: Vec<TableIdent>,
    pub group: String,
    pub slot_name: String,
    pub schedule: Schedule,
    pub compaction: Option<CompactionConfig>,
    /// Optional channel: a background snapshot task pumps
    /// per-table completion notifications here. The main loop calls
    /// [`Materializer::mark_snapshot_complete`] to lift the gate
    /// installed by [`Materializer::register_table_pending`] so
    /// CDC events for that table start flowing into Iceberg.
    /// `None` when no mid-stream snapshots are in flight.
    pub pending_snapshot_rx: Option<tokio::sync::mpsc::UnboundedReceiver<PendingSnapshotMsg>>,
    /// Background snapshot task handle. Awaited on graceful
    /// shutdown so the task gets a chance to flush its final
    /// chunks; aborted on hard shutdown if we can't wait.
    pub pending_snapshot_handle: Option<tokio::task::JoinHandle<()>>,
    /// Where the loop records how its handlers and the stream fare. The
    /// pipeline, materializer and watcher record into their own.
    pub metrics: Arc<dyn Metrics>,
}

/// Per-table completion message from a background snapshot task to
/// the main loop. `result.Ok` means the table is fully snapshotted +
/// `coord.tables.snapshot_complete = true` is stamped; main loop
/// then calls [`Materializer::mark_snapshot_complete`]. `result.Err`
/// surfaces a fatal failure; main loop propagates it as
/// [`MainLoopError::Snapshot`] so the operator sees the regression.
pub struct PendingSnapshotMsg {
    pub ident: TableIdent,
    pub result: std::result::Result<(), String>,
}

/// Run the full replication main loop until `shutdown` resolves.
///
/// Drives the same select-loop pattern as the binary used to:
///
/// 1. `select!` on shutdown / replication recv / next-tick sleep.
/// 2. On replication event → [`Pipeline::process`].
/// 3. On a replication error — Postgres restarted, the network dropped
///    the connection, the walsender was terminated — reopen the stream
///    (see [`reopen_stream`]).
/// 4. On tick → fire due handlers. A materializer tick
///    ([`run_materialize_tick`]) runs on a task of its own (see
///    [`Ticks`]): replication goes on while it does. One that stops at
///    its row budget is followed by the next as soon as it ends.
/// 5. On shutdown → wait for a tick in flight, then final flush +
///    send_standby.
///
/// **Why this is a library function:** the production binary's
/// `run_inner` used to inline this whole loop (~80 lines), which
/// meant the fault-DST had to maintain a parallel hand-rolled copy.
/// Extracting it here means binary and DST exercise the *same code
/// path*. Bugs in the loop surface in fault-injection automatically.
pub async fn run_logical_main_loop<C, Cat, F>(
    mut loop_state: LogicalLoop<C, Cat>,
    shutdown: F,
) -> Result<(), MainLoopError>
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
    F: Future<Output = ()> + Unpin + Send,
{
    // Flushes on a task of their own, as ticks: encoding, uploading and
    // claiming a flush's changes would hold up the loop otherwise. (The
    // snapshot phase, before, flushes inline: it records its progress
    // only once a chunk is claimed.) A `tokio::spawn` for the reason
    // `Ticks` gives; the DSTs drive it the same way.
    loop_state.pipeline.flush_in_background(Arc::new(|flush| {
        tokio::spawn(flush.in_current_span());
    }));
    let mut ticks = Ticks::default();
    let out = main_loop(&mut loop_state, &mut ticks, shutdown).await;
    // A tick waiting for the standby, after an error, waits no more: it
    // ends unmade, and the next process makes it.
    let standby = loop_state.standby.clone();
    if out.is_err() {
        standby.stop();
    }
    // However the loop ended, a tick and a flush in flight end first:
    // nothing may run beside them — the drain's final cycle and flush,
    // or, after an error, the next process. They, and the drain, may wait
    // for the standby, which only the stream shows.
    let mut stream = std::mem::replace(&mut loop_state.stream, Box::new(Disconnected));
    let (ended, flushed) = with_stream_positions(&mut *stream, &standby, async {
        let ended = ticks.wait(&mut loop_state).await;
        (ended, loop_state.pipeline.wait_flushed().await)
    })
    .await;
    loop_state.stream = stream;
    let drained = match (out, ended, flushed) {
        (Err(e), _, _) | (_, Err(e), _) => Err(e),
        (_, _, Err(e)) => Err(e.into()),
        _ => drain_and_shutdown(loop_state).await,
    };
    standby.stop();
    drained
}

async fn main_loop<C, Cat, F>(
    loop_state: &mut LogicalLoop<C, Cat>,
    ticks: &mut Ticks<Cat>,
    shutdown: F,
) -> Result<(), MainLoopError>
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
    F: Future<Output = ()> + Unpin + Send,
{
    let mut ticker = Ticker::new(loop_state.clock.now(), loop_state.schedule.clone());
    let mut outage = Outage::default();
    tokio::pin!(shutdown);

    loop {
        let now = loop_state.clock.now();
        let next = ticker.next_due();
        let tick_sleep = micros_to_duration(next, now);

        // Recv from the pending-snapshot channel without holding a
        // mutable borrow across the select! arm (the `if`-guard reads
        // the option, then the arm body re-borrows). When the
        // channel is `None` (no background snapshot task), the
        // future never resolves and the arm never fires.
        tokio::select! {
            biased;
            _ = &mut shutdown => break,
            Some(msg) = async {
                match loop_state.pending_snapshot_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => None,
                }
            } => {
                match msg.result {
                    Ok(()) => {
                        ticks.ungate(loop_state, msg.ident.clone());
                        tracing::info!(
                            table = %msg.ident,
                            "background snapshot complete; materializer ungated"
                        );
                    }
                    Err(error) => {
                        return Err(MainLoopError::BackgroundSnapshot {
                            ident: format!("{}", msg.ident),
                            error,
                        });
                    }
                }
            }
            joined = join_task(&mut ticks.compacting), if ticks.compacting() => {
                ticks.finish_compacting(loop_state, joined);
            }
            joined = join_task(&mut ticks.running), if ticks.running() => {
                ticks.finish(loop_state, joined)?;
                // The next tick is due an interval after this one ended.
                ticker.finished(Handler::Materialize, loop_state.clock.now());
                ticks.start_if_wanted(loop_state);
            }
            res = loop_state.stream.recv() => match res {
                Ok(msg) => {
                    loop_state.standby.received(&msg);
                    process_message(&mut loop_state.pipeline, msg).await?
                }
                Err(e) => {
                    if !reopen_stream(loop_state, &mut outage, e, shutdown.as_mut()).await? {
                        break;
                    }
                }
            },
            _ = tokio::time::sleep(tick_sleep) => {}
        }
        outage.end_if_stable(loop_state.clock.now());

        // Blue-green marker fast-path. When the pipeline observes a
        // marker INSERT in a committed tx, drive flush + materialize
        // immediately — don't wait for the next periodic Flush /
        // Materialize tick. This is what aligns blue and green
        // pg2iceberg instances even when their materializer
        // intervals differ wildly: each one acts on the marker as
        // soon as its WAL stream delivers it, and the meta-marker
        // emission ends up pointing at the same logical
        // (uuid, table, snapshot) tuple on both sides. A tick already
        // running may have read the log before the marker's flush:
        // then another runs as soon as it ends.
        if loop_state.pipeline.has_pending_marker() {
            // Claimed before the tick starts, which reads it.
            loop_state.pipeline.flush().await?;
            ticks.want(loop_state);
        }

        let now = loop_state.clock.now();
        for h in ticker.fire_due(now) {
            match h {
                // Finished when its task ends; skipped while one runs.
                Handler::Materialize => ticks.start(loop_state),
                h => {
                    dispatch_handler(loop_state, h).await?;
                    ticker.finished(h, loop_state.clock.now());
                }
            }
        }
    }
    Ok(())
}

/// `task`'s end. Pending forever without one, as a `select!` arm guarded
/// by whether there is never polls it. By field, so the loop can wait on
/// a tick and compaction at once.
async fn join_task<T>(
    task: &mut Option<tokio::task::JoinHandle<T>>,
) -> std::result::Result<T, tokio::task::JoinError> {
    match task.as_mut() {
        Some(task) => task.await,
        None => std::future::pending().await,
    }
}

type TickTask<Cat> = tokio::task::JoinHandle<(
    Materializer<Cat>,
    std::result::Result<MaterializeTickOutcome, MaterializerError>,
)>;

/// The main loop's materializer ticks. Each runs on a task of its own,
/// holding the materializer until it ends: a tick against a distant
/// catalog, or one that compacts a large table, takes minutes, and
/// replication must go on meanwhile — or the slot falls behind and the
/// source's WAL piles up. The pipeline and the materializer share only
/// what the coordinator, the blob store and the catalog hold, as a
/// `stream-only` and a `materializer-only` process do.
///
/// Why a task (a `tokio::spawn`, besides the background snapshot's): a
/// tick's compaction is CPU-bound, so on the loop's own task it would
/// stall replication between its awaits all the same. The DSTs drive
/// the loop under tokio runtimes — `current_thread`, paused time — where
/// the task interleaves with the loop deterministically.
///
/// Compaction runs beside the ticks, on a task of its own too: passes
/// over every table, prepared — read, rewritten, uploaded — from the
/// materializer's FileIndex as a tick left it, then committed by the next
/// tick after they're done ([`run_tick_committing`]). Catching up, the
/// materializer doesn't stop for them; and it stays the one committer,
/// so its index follows each commit in order. The next passes start
/// once those are committed: planned before, they could rewrite the
/// same files again.
struct Ticks<Cat: Catalog + 'static> {
    running: Option<TickTask<Cat>>,
    /// The passes being prepared.
    compacting: Option<tokio::task::JoinHandle<Vec<CompactionPass>>>,
    /// Passes prepared, for the next tick to commit.
    prepared: Vec<CompactionPass>,
    /// Another tick as soon as the running one ends: a blue-green marker
    /// arrived meanwhile ([`Self::want`]), or it stopped at its row budget
    /// with log left to read — a backlog doesn't wait an interval a tick.
    again: bool,
    /// Tables whose background snapshot completed while a tick had the
    /// materializer: ungated when it's back.
    ungated: Vec<TableIdent>,
}

impl<Cat: Catalog + 'static> Default for Ticks<Cat> {
    fn default() -> Self {
        Self {
            running: None,
            compacting: None,
            prepared: Vec::new(),
            again: false,
            ungated: Vec::new(),
        }
    }
}

impl<Cat: Catalog + 'static> Ticks<Cat> {
    fn running(&self) -> bool {
        self.running.is_some()
    }

    /// Start a tick, unless one is running.
    fn start<C: Coordinator + ?Sized>(&mut self, loop_state: &mut LogicalLoop<C, Cat>) {
        let Some(mut materializer) = loop_state.materializer.take() else {
            return;
        };
        let background = loop_state.compaction.is_some();
        let passes = std::mem::take(&mut self.prepared);
        let tick = async move {
            let out = if background {
                run_tick_committing(&mut materializer, passes).await
            } else {
                run_materialize_tick(&mut materializer, None).await
            };
            (materializer, out)
        };
        self.running = Some(tokio::spawn(tick.in_current_span()));
    }

    fn compacting(&self) -> bool {
        self.compacting.is_some()
    }

    /// Start preparing compaction passes from `materializer` as it is, if
    /// none are under way or waiting to be committed.
    fn compact(&mut self, materializer: &Materializer<Cat>, config: Option<&CompactionConfig>) {
        let Some(config) = config else {
            return;
        };
        if self.compacting() || !self.prepared.is_empty() {
            return;
        }
        // With a backlog the ticks follow one another straight away, and
        // dirty again what a pass rewrites: until it's applied, only the
        // delete-file backstop, which readers can't wait for.
        let deferring;
        let config = if materializer.backlogged() {
            deferring = config.backstop_only();
            &deferring
        } else {
            config
        };
        let jobs = materializer.compaction_jobs(config);
        if jobs.is_empty() {
            return;
        }
        // A `tokio::spawn` for the reason `Ticks` gives: rewriting files
        // is CPU-bound, and the passes take as long as their tables are
        // large.
        let span = work_span!(parent: None, "compaction.cycle");
        self.compacting = Some(tokio::spawn(prepare_passes(jobs).instrument(span)));
    }

    /// Keep the passes that ended with `joined` for the next tick, and
    /// start the next ones if the materializer is here.
    fn finish_compacting<C: Coordinator + ?Sized>(
        &mut self,
        loop_state: &LogicalLoop<C, Cat>,
        joined: std::result::Result<Vec<CompactionPass>, tokio::task::JoinError>,
    ) {
        self.compacting = None;
        match joined {
            Ok(passes) => self.prepared = passes,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => tracing::warn!(error = %e, "compaction task failed"),
        }
        if let Some(materializer) = loop_state.materializer.as_ref() {
            self.compact(materializer, loop_state.compaction.as_ref());
        }
    }

    /// Start a tick now, or as soon as the running one ends.
    fn want<C: Coordinator + ?Sized>(&mut self, loop_state: &mut LogicalLoop<C, Cat>) {
        if self.running() {
            self.again = true;
        } else {
            self.start(loop_state);
        }
    }

    fn start_if_wanted<C: Coordinator + ?Sized>(&mut self, loop_state: &mut LogicalLoop<C, Cat>) {
        if std::mem::take(&mut self.again) {
            self.start(loop_state);
        }
    }

    /// Take the materializer back from the tick that ended with `joined`.
    fn finish<C: Coordinator + ?Sized>(
        &mut self,
        loop_state: &mut LogicalLoop<C, Cat>,
        joined: std::result::Result<
            (
                Materializer<Cat>,
                std::result::Result<MaterializeTickOutcome, MaterializerError>,
            ),
            tokio::task::JoinError,
        >,
    ) -> Result<(), MainLoopError> {
        self.running = None;
        let (mut materializer, out) = match joined {
            Ok(ended) => ended,
            // As if it had panicked on the loop's own task.
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => return Err(MainLoopError::Tick(e.to_string())),
        };
        for ident in self.ungated.drain(..) {
            materializer.mark_snapshot_complete(&ident);
        }
        // Unrecoverable cycle errors propagate; transient catalog, blob, or
        // coord failures are logged and retried on the next materializer tick,
        // matching `materializer-only`, while replication keeps staging.
        let outcome = match out {
            Ok(outcome) => {
                self.again |= materializer.backlogged();
                self.compact(&materializer, loop_state.compaction.as_ref());
                loop_state.materializer = Some(materializer);
                outcome
            }
            Err(e) if is_fatal_cycle_error(&e) => {
                loop_state.materializer = Some(materializer);
                return Err(e.into());
            }
            Err(e) => {
                // Wait out the next interval rather than spinning on a backlog
                // or marker while the catalog or store is down.
                self.again = false;
                loop_state.materializer = Some(materializer);
                tracing::warn!(error = %e, "materializer cycle failed; will retry next interval");
                return Ok(());
            }
        };
        if let Some(err) = outcome.compaction_error {
            tracing::warn!(error = %err, "materializer.compact_cycle failed");
        }
        succeeded(loop_state, "materialize");
        Ok(())
    }

    /// Lift `ident`'s snapshot gate, now or when the running tick ends.
    fn ungate<C: Coordinator + ?Sized>(
        &mut self,
        loop_state: &mut LogicalLoop<C, Cat>,
        ident: TableIdent,
    ) {
        match loop_state.materializer.as_mut() {
            Some(materializer) => materializer.mark_snapshot_complete(&ident),
            None => self.ungated.push(ident),
        }
    }

    /// Wait for the running tick, if any, to end. Compaction under way is
    /// dropped, and passes not yet committed: their outputs are left to
    /// orphan cleanup.
    async fn wait<C: Coordinator + ?Sized>(
        &mut self,
        loop_state: &mut LogicalLoop<C, Cat>,
    ) -> Result<(), MainLoopError> {
        self.again = false;
        if let Some(task) = self.compacting.take() {
            task.abort();
        }
        self.prepared.clear();
        if !self.running() {
            return Ok(());
        }
        let joined = join_task(&mut self.running).await;
        self.finish(loop_state, joined)
    }
}

/// Cycle errors that retrying cannot fix: a staged-log gap (missing entries
/// past the cursor that require a re-snapshot), a catalog restored to before
/// commits it took, or cluster/group fencing.
fn is_fatal_cycle_error(err: &MaterializerError) -> bool {
    matches!(
        err,
        MaterializerError::LogGap { .. }
            | MaterializerError::CatalogBehind { .. }
            | MaterializerError::Coord(
                CoordError::SystemIdMismatch { .. } | CoordError::GroupMismatch { .. }
            )
    )
}

async fn process_message<C: Coordinator + ?Sized + 'static>(
    pipeline: &mut Pipeline<C>,
    msg: DecodedMessage,
) -> Result<(), MainLoopError> {
    // Relation messages too: the pipeline stages schema changes in order
    // with the rows, and the materializer applies them there.
    pipeline
        .process(msg)
        .await
        .map_err(|e| MainLoopError::Process(e.to_string()))
}

/// Attempts to reopen a dropped replication stream before giving up.
/// With [`reconnect_delay`]'s backoff they span about two and a half
/// minutes: past `wal_sender_timeout`'s default of 60s, about how long a
/// dead connection's walsender can hold the slot against the new one.
pub const RECONNECT_ATTEMPTS: u32 = 10;

/// A reopened stream that stays up this long ends the outage: the next
/// drop starts a fresh budget of [`RECONNECT_ATTEMPTS`]. One that fails
/// sooner — on a message that can't be decoded, say — keeps counting,
/// so a persistent error still stops the process.
const RECONNECT_STABLE: Duration = Duration::from_secs(60);

/// Wait before reconnect attempt `attempt` (from 1): 0.5s, doubling, at
/// most 30s.
fn reconnect_delay(attempt: u32) -> Duration {
    let backoff = Duration::from_millis(500) * 2u32.pow(attempt.saturating_sub(1).min(6));
    backoff.min(Duration::from_secs(30))
}

/// The main loop's record of a replication outage.
#[derive(Default)]
struct Outage {
    /// Reconnect attempts since the stream last stayed up for
    /// [`RECONNECT_STABLE`].
    attempts: u32,
    /// When the stream was last reopened, until it has stayed up.
    reopened_at: Option<Timestamp>,
}

impl Outage {
    fn end_if_stable(&mut self, now: Timestamp) {
        if let Some(at) = self.reopened_at {
            if now.0.saturating_sub(at.0) >= RECONNECT_STABLE.as_micros() as i64 {
                *self = Self::default();
            }
        }
    }
}

/// Reopen a replication stream that failed with `cause`, as a restart
/// would — the pipeline's session reset, the stream started at
/// [`replication_start_lsn`] — but keeping everything else: the
/// materializer and its FileIndex, the watcher, a background snapshot.
/// Backs off between attempts and gives up after [`RECONNECT_ATTEMPTS`]
/// in one outage. Returns `false` if `shutdown` resolved first.
async fn reopen_stream<C, Cat, F>(
    loop_state: &mut LogicalLoop<C, Cat>,
    outage: &mut Outage,
    cause: PgError,
    mut shutdown: Pin<&mut F>,
) -> Result<bool, MainLoopError>
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
    F: Future<Output = ()>,
{
    tracing::warn!(error = %cause, "replication stream lost; reconnecting");
    let mut cause = cause.to_string();
    // Drop the old stream, and with it its connection, first: if that is
    // still up (the stream failed on a message, not the connection), its
    // walsender holds the slot against the new one.
    loop_state.stream = Box::new(Disconnected);
    // A flush in flight lands before the new stream picks its start: past
    // what it claimed. One that failed — the outage took it too — is
    // harmless here: the new stream starts before its changes, and sends
    // them again.
    if let Err(e) = loop_state.pipeline.wait_flushed().await {
        tracing::warn!(error = %e, "flush failed as the stream dropped; its changes come again");
    }
    loop_state.pipeline.reset_session();
    loop {
        if outage.attempts == RECONNECT_ATTEMPTS {
            return Err(MainLoopError::Recv(format!(
                "{cause} (gave up after {RECONNECT_ATTEMPTS} reconnect attempts)"
            )));
        }
        outage.attempts += 1;
        tokio::select! {
            biased;
            _ = shutdown.as_mut() => return Ok(false),
            _ = tokio::time::sleep(reconnect_delay(outage.attempts)) => {}
        }
        // The stream drops when the source fails over. Then work waiting
        // for the standby may wait for positions the new timeline never
        // reaches, on coordinator writes the failover may have lost: a
        // new process starts over from what the coordinator holds.
        match loop_state.pg.timeline().await {
            Ok(to) if to != loop_state.timeline => {
                return Err(MainLoopError::FailedOver {
                    from: loop_state.timeline,
                    to,
                })
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(error = %e, attempt = outage.attempts, "replication reconnect failed");
                cause = e.to_string();
                continue;
            }
        }
        let span = work_span!("replication.reconnect", attempt = outage.attempts);
        let opened = open_stream(loop_state).instrument(span.clone()).await;
        record_outcome(&span, &opened);
        let outcome = labels([("outcome", if opened.is_ok() { "ok" } else { "error" })]);
        loop_state
            .metrics
            .counter(names::REPLICATION_RECONNECTS_TOTAL, &outcome, 1);
        match opened {
            Ok(stream) => {
                loop_state.stream = stream;
                outage.reopened_at = Some(loop_state.clock.now());
                tracing::info!(attempt = outage.attempts, "replication stream reopened");
                return Ok(true);
            }
            Err(e) => {
                tracing::warn!(error = %e, attempt = outage.attempts, "replication reconnect failed");
                cause = e;
            }
        }
    }
}

async fn open_stream<C, Cat>(
    loop_state: &LogicalLoop<C, Cat>,
) -> Result<Box<dyn ReplicationStream>, String>
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
{
    let start = replication_start_lsn(&*loop_state.coord, loop_state.snapshot_lsn)
        .await
        .map_err(|e| e.to_string())?;
    loop_state
        .pg
        .start_replication(&loop_state.slot_name, start, &loop_state.publication_name)
        .await
        .map_err(|e| e.to_string())
}

/// The stream while it's being reopened. Only a shutdown during the
/// reconnect sees it: the drain's final ack fails, as on the dead
/// stream.
struct Disconnected;

#[async_trait::async_trait]
impl ReplicationStream for Disconnected {
    async fn recv(&mut self) -> pg2iceberg_pg::Result<DecodedMessage> {
        Err(PgError::Connection(
            "replication stream not connected".into(),
        ))
    }

    async fn send_standby(&mut self, _flushed: Lsn, _applied: Lsn) -> pg2iceberg_pg::Result<()> {
        Err(PgError::Connection(
            "replication stream not connected".into(),
        ))
    }
}

/// Dispatch one Handler arm. Pure function — no select loop, no
/// shutdown plumbing — so the fault-DST can call it directly with
/// scripted faults.
async fn dispatch_handler<C, Cat>(
    loop_state: &mut LogicalLoop<C, Cat>,
    h: Handler,
) -> Result<(), MainLoopError>
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
{
    match h {
        // In the background (see `run_logical_main_loop`), unless one is
        // still running; one that failed fails the loop.
        Handler::Flush => {
            loop_state.pipeline.start_flush().await?;
            loop_state.metrics.gauge(
                names::REPLICATION_BUFFERED_MESSAGES,
                &Labels::new(),
                loop_state.stream.buffered() as f64,
            );
            succeeded(loop_state, "flush");
        }
        Handler::Standby => {
            // A failed ack is retried next tick; a dropped stream, the
            // next recv reopens.
            if record_and_ack(loop_state).await.1.is_ok() {
                succeeded(loop_state, "ack");
            }
        }
        // On a task of its own: see `Ticks`.
        Handler::Materialize => {}
        Handler::Watcher => {
            let span = work_span!("watcher.check", violations = Empty);
            let out = watch(loop_state).instrument(span.clone()).await;
            record_outcome(&span, &out);
            out?;
            succeeded(loop_state, "watch");
        }
    }
    Ok(())
}

/// Check the invariants against the slot, the coordinator and the
/// pipeline (see [`InvariantWatcher`]), gauging the slot as it goes.
async fn watch<C, Cat>(loop_state: &mut LogicalLoop<C, Cat>) -> Result<(), MainLoopError>
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
{
    // One combined slot probe per tick covers every health
    // field the watcher needs:
    //   - confirmed_flush_lsn → invariant 1 (SlotAheadOfRecord)
    //   - wal_status=Unreserved → invariant 4 (warn-only)
    //   - wal_status=Lost → invariant 5 (fatal)
    //   - conflicting=true → invariant 6 (fatal)
    // Fatal violations break the loop with
    // `LifecycleError::SlotHealth` so the operator gets the
    // actionable message instead of a confusing
    // `recv()` error a few ticks later.
    let health = loop_state
        .slot_monitor
        .slot_health_for_watcher(&loop_state.slot_name)
        .await
        .ok()
        .flatten();
    record_slot_health(loop_state.metrics.as_ref(), health.as_ref());
    let confirmed = health
        .as_ref()
        .map(|h| h.confirmed_flush_lsn)
        .unwrap_or(Lsn::ZERO);
    let wal_status = health.as_ref().and_then(|h| h.wal_status);
    let safe_wal_size = health.as_ref().and_then(|h| h.safe_wal_size);
    let restart_lsn = health.as_ref().map(|h| h.restart_lsn).unwrap_or(Lsn::ZERO);
    let conflicting = health.as_ref().map(|h| h.conflicting).unwrap_or(false);
    // The durable record, unread if the coordinator is down: the
    // invariant then skips.
    let recorded = loop_state.coord.flushed_lsn().await.unwrap_or(Lsn::ZERO);
    let violations = run_watcher_tick(
        &loop_state.watcher,
        loop_state.pipeline.flushed_lsn(),
        confirmed,
        recorded,
        wal_status,
        safe_wal_size,
        restart_lsn,
        conflicting,
        &loop_state.slot_name,
        &loop_state.group,
        &loop_state.watched_tables,
    )
    .await;
    tracing::Span::current().record("violations", violations.len());
    // Log all, then fail fast on the first fatal one.
    for v in &violations {
        tracing::warn!(violation = %v, "invariant violation");
    }
    if let Some(fatal) = violations.iter().find(|v| v.is_fatal()) {
        return Err(MainLoopError::SlotHealth(fatal.to_string()));
    }
    Ok(())
}

/// Record that `stage` just completed ([`names::LAST_SUCCESS`]).
fn succeeded<C, Cat>(loop_state: &LogicalLoop<C, Cat>, stage: &str)
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
{
    loop_state.metrics.gauge(
        names::LAST_SUCCESS,
        &labels([("stage", stage)]),
        loop_state.clock.now().0 as f64 / 1e6,
    );
}

/// Record how far the pipeline has staged, then ack the slot up to the
/// record — never past it. Every ack is recorded first, so the slot never
/// leads the record, and a slot that does was advanced by something else:
/// the next start refuses (`SlotAdvancedExternally`), and so does the
/// watcher meanwhile. An ack past an LSN whose stamp failed would make
/// pg2iceberg's own ack look like that.
///
/// The record only moves forward: it's the highest LSN ever acked, and a
/// restarted pipeline's flushed LSN starts at zero.
///
/// Returns the LSN acked (zero: nothing recorded yet, no ack) and how
/// the ack went.
async fn record_and_ack<C, Cat>(
    loop_state: &mut LogicalLoop<C, Cat>,
) -> (Lsn, pg2iceberg_pg::Result<()>)
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
{
    let span = work_span!("slot.ack", lsn = Empty);
    let (lsn, acked) = record_then_ack(loop_state).instrument(span.clone()).await;
    span.record("lsn", tracing::field::display(lsn));
    record_outcome(&span, &acked);
    (lsn, acked)
}

/// The standby the source fails over to, as the replication stream shows
/// it: the [`Standby`] the materializer waits for in the main loop (see
/// [`pg2iceberg_logical::standby`]).
///
/// The source's `synchronized_standby_slots` names the standby, and a
/// failover slot's walsender sends nothing — no change, no keepalive
/// position — that it hasn't flushed. So once the stream has sent a
/// position, the standby has all the WAL before it: a coordinator write
/// too, when the coordinator lives in the source and the position is past
/// where its WAL stood once the write committed.
///
/// Nothing is waited for before replication starts — the initial
/// snapshot's commits. While the process stops, a wait gives up after
/// [`FINAL_STANDBY_WAIT`]; once nothing reads the stream, it fails.
pub struct StreamStandby {
    pg: Arc<dyn PgClient>,
    view: tokio::sync::watch::Sender<StandbyView>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct StandbyView {
    /// The furthest position the stream has sent: a commit's end, a
    /// keepalive's `wal_end`.
    streamed: Lsn,
    phase: StandbyPhase,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum StandbyPhase {
    /// Replication hasn't started: nothing to wait for.
    Before,
    Streaming,
    /// The process is stopping: waits are bounded.
    Draining,
    /// Nothing reads the stream.
    Stopped,
}

impl StreamStandby {
    pub fn new(pg: Arc<dyn PgClient>) -> Self {
        let (view, _) = tokio::sync::watch::channel(StandbyView {
            streamed: Lsn::ZERO,
            phase: StandbyPhase::Before,
        });
        Self { pg, view }
    }

    /// Replication started: waits wait for the stream from now on.
    pub fn streaming(&self) {
        self.view.send_modify(|v| v.phase = StandbyPhase::Streaming);
    }

    /// The stream sent `msg`.
    pub fn received(&self, msg: &DecodedMessage) {
        match msg {
            DecodedMessage::Commit { end_lsn, .. } => self.sent(*end_lsn),
            DecodedMessage::Keepalive { wal_end, .. } => self.sent(*wal_end),
            _ => {}
        }
    }

    /// The stream has sent up to `position` — this process's, or one
    /// before it: what was staged, or acked to the slot. An idle stream
    /// sends no position again that the slot has confirmed.
    pub fn sent(&self, position: Lsn) {
        self.view.send_if_modified(|v| {
            let further = position > v.streamed;
            if further {
                v.streamed = position;
            }
            further
        });
    }

    /// The furthest position the stream has sent.
    pub fn streamed(&self) -> Lsn {
        self.view.borrow().streamed
    }

    /// The process is stopping: a wait gives up after
    /// [`FINAL_STANDBY_WAIT`].
    pub fn drain(&self) {
        self.view.send_modify(|v| {
            if v.phase == StandbyPhase::Streaming {
                v.phase = StandbyPhase::Draining;
            }
        });
    }

    /// Nothing reads the stream: waits fail, now and on.
    pub fn stop(&self) {
        self.view.send_modify(|v| v.phase = StandbyPhase::Stopped);
    }
}

#[async_trait::async_trait]
impl Standby for StreamStandby {
    async fn settle(&self) -> std::result::Result<(), String> {
        match self.view.borrow().phase {
            StandbyPhase::Before => return Ok(()),
            StandbyPhase::Stopped => return Err("pg2iceberg is stopping".into()),
            StandbyPhase::Streaming | StandbyPhase::Draining => {}
        }
        let position = self
            .pg
            .current_wal_lsn()
            .await
            .map_err(|e| format!("reading the source's WAL position: {e}"))?;
        let stopping = || Err("pg2iceberg is stopping".to_string());
        let mut view = self.view.subscribe();
        // Unbounded while streaming; once the process stops, for up to
        // FINAL_STANDBY_WAIT more.
        let seen = match view
            .wait_for(|v| v.phase != StandbyPhase::Streaming || v.streamed >= position)
            .await
        {
            Ok(v) => *v,
            Err(_) => return stopping(),
        };
        if seen.streamed >= position {
            return Ok(());
        }
        if seen.phase == StandbyPhase::Stopped {
            return stopping();
        }
        let bounded = async {
            view.wait_for(|v| v.phase == StandbyPhase::Stopped || v.streamed >= position)
                .await
                .is_ok_and(|v| v.streamed >= position)
        };
        if tokio::time::timeout(FINAL_STANDBY_WAIT, bounded)
            .await
            .unwrap_or(false)
        {
            Ok(())
        } else {
            stopping()
        }
    }
}

/// How long a commit waits for the standby while the process stops.
const FINAL_STANDBY_WAIT: Duration = Duration::from_secs(10);

/// Run `work`, as the process stops, while the stream's positions still
/// reach `standby`, for work waiting for it (each wait bounded: see
/// [`StreamStandby::drain`]). The changes the stream sends are dropped:
/// past the last flush, they come again next start. Once the stream
/// fails, the standby is stopped, failing what still waits.
async fn with_stream_positions<T>(
    stream: &mut dyn ReplicationStream,
    standby: &StreamStandby,
    work: impl Future<Output = T>,
) -> T {
    standby.drain();
    let pump = async {
        while let Ok(msg) = stream.recv().await {
            standby.received(&msg);
        }
        standby.stop();
        std::future::pending::<std::convert::Infallible>().await
    };
    tokio::select! {
        out = work => out,
        never = pump => match never {},
    }
}

/// How far the slot may be acked: to a recorded LSN
/// ([`Coordinator::set_flushed_lsn`]) once a standby the slot fails over
/// to surely has the record.
///
/// A failover slot is synced to standbys, and when the coordinator lives
/// in the source, its record is in the source's WAL too — but a standby
/// can have the one without the other: slot sync copies the slot as soon
/// as the standby has the WAL up to the slot's position, which the record
/// of it follows. Failing over to that standby leaves the slot past
/// anything the coordinator remembers staging, and the changes in between
/// are never sent again. So the slot is acked to a record only once the
/// stream has passed where the source's WAL stood just after the record
/// was made: a failover slot's walsender sends nothing — no change, no
/// keepalive position — that the standbys `synchronized_standby_slots`
/// names haven't flushed.
///
/// Where there's no standby, this only holds each ack back until the
/// stream has moved past the record. The main loop can't wait for that,
/// as the materializer does ([`StreamStandby`]): it reads the stream.
#[derive(Debug, Default)]
pub struct AckGate {
    /// Recorded LSNs not yet ackable, oldest first, each with where the
    /// source's WAL stood just after it was recorded.
    pending: Vec<(Lsn, Lsn)>,
    /// The furthest recorded LSN that is.
    ackable: Lsn,
}

impl AckGate {
    /// Whether `recorded` still wants the source's WAL position to gate
    /// it by.
    fn wants_position(&self, recorded: Lsn) -> bool {
        recorded > self.ackable && self.pending.last().is_none_or(|(lsn, _)| *lsn < recorded)
    }

    /// `recorded` was recorded before the source's WAL reached `position`.
    fn recorded(&mut self, recorded: Lsn, position: Lsn) {
        self.pending.push((recorded, position));
    }

    /// The furthest recorded LSN the slot may be acked to, the stream
    /// having sent up to `streamed`.
    fn ackable(&mut self, streamed: Lsn) -> Lsn {
        let mut ackable = self.ackable;
        self.pending.retain(|&(recorded, position)| {
            let passed = position <= streamed;
            if passed {
                ackable = ackable.max(recorded);
            }
            !passed
        });
        self.ackable = ackable;
        ackable
    }
}

async fn record_then_ack<C, Cat>(
    loop_state: &mut LogicalLoop<C, Cat>,
) -> (Lsn, pg2iceberg_pg::Result<()>)
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
{
    let lsn = loop_state.pipeline.flushed_lsn();
    if lsn > loop_state.recorded_lsn {
        match loop_state.coord.set_flushed_lsn(lsn).await {
            Ok(()) => loop_state.recorded_lsn = lsn,
            // Retried next tick. Meanwhile the slot holds the WAL past
            // the record, as it would without the ack.
            Err(e) => tracing::warn!(
                error = %e,
                "set_flushed_lsn failed; acking the slot only as far as recorded"
            ),
        }
    }
    let recorded = loop_state.recorded_lsn;
    if loop_state.ack_gate.wants_position(recorded) {
        match loop_state.pg.current_wal_lsn().await {
            Ok(position) => loop_state.ack_gate.recorded(recorded, position),
            // Retried next tick; the slot is acked no further meanwhile.
            Err(e) => tracing::warn!(
                error = %e,
                "couldn't read the source's WAL position; acking the slot no further for now"
            ),
        }
    }
    // An ack of nothing yet still answers the walsender, which times out
    // a consumer that doesn't.
    let acked = loop_state.ack_gate.ackable(loop_state.standby.streamed());
    (acked, loop_state.stream.send_standby(acked, acked).await)
}

/// Final flush + send_standby + unregister. Used by
/// [`run_logical_main_loop`] on shutdown; also exposed so callers can
/// drive shutdown directly.
pub async fn drain_and_shutdown<C, Cat>(
    loop_state: LogicalLoop<C, Cat>,
) -> Result<(), MainLoopError>
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
{
    let span = work_span!("shutdown");
    let out = drain(loop_state).instrument(span.clone()).await;
    record_outcome(&span, &out);
    out
}

async fn drain<C, Cat>(mut loop_state: LogicalLoop<C, Cat>) -> Result<(), MainLoopError>
where
    C: Coordinator + ?Sized + 'static,
    Cat: Catalog + 'static,
{
    Phase::Stopping.set(loop_state.metrics.as_ref());
    if let Err(e) = loop_state.pipeline.flush().await {
        tracing::warn!(error = %e, "final flush failed");
    }
    // Run a final materializer cycle so everything that was just
    // staged makes it into Iceberg before we exit. Without this,
    // operators see a "shutdown looks fine, log_index has entries,
    // but Iceberg is empty" situation — and the next start would
    // re-process the same staged events. Errors here are logged but
    // not fatal: the staged parquet is durable, so a subsequent
    // start picks up where we left off.
    // Its commits wait for the standby, which only the stream shows.
    if let Some(materializer) = loop_state.materializer.as_mut() {
        let mut stream = std::mem::replace(&mut loop_state.stream, Box::new(Disconnected));
        let cycled =
            with_stream_positions(&mut *stream, &loop_state.standby, materializer.cycle()).await;
        loop_state.stream = stream;
        if let Err(e) = cycled {
            tracing::warn!(error = %e, "final materializer cycle failed");
        }
    }
    let (final_lsn, acked) = record_and_ack(&mut loop_state).await;
    if let Err(e) = acked {
        tracing::warn!(error = %e, "final send_standby failed");
    }
    // Update each completed table's `snapshot_lsn` to the final
    // flushed LSN so the next startup's `SlotAheadOfCheckpoint`
    // invariant doesn't reject a slot that legitimately advanced
    // past the original snapshot completion point. Without this,
    // every restart after CDC progress would refuse to start
    // (`slot.restart_lsn > max(snapshot_lsn)`). We only re-stamp
    // tables already marked `snapshot_complete = true` — pending
    // backfills keep their original (lower) snapshot_lsn so they
    // can still be diagnosed.
    if final_lsn > Lsn::ZERO {
        for ident in &loop_state.watched_tables {
            match loop_state.coord.table_state(ident).await {
                Ok(Some(state)) if state.snapshot_complete && state.snapshot_lsn < final_lsn => {
                    if let Err(e) = loop_state
                        .coord
                        .mark_table_snapshot_complete(ident, state.pg_oid, final_lsn)
                        .await
                    {
                        tracing::warn!(
                            table = %ident,
                            error = %e,
                            "failed to bump snapshot_lsn high-water mark on shutdown"
                        );
                    }
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(table = %ident, error = %e, "table_state read failed"),
            }
        }
    }
    tracing::info!(?final_lsn, "main loop exited cleanly");
    Ok(())
}

fn micros_to_duration(next: Timestamp, now: Timestamp) -> Duration {
    let until_next = (next.0.saturating_sub(now.0)).max(0) as u64;
    Duration::from_micros(until_next.min(1_000_000))
}

/// Backfill snapshots a list of mid-stream-added tables in the
/// background while the main lifecycle's CDC loop runs uninterrupted.
///
/// The task owns a *separate* `Pipeline` instance that shares
/// `coord` / `blob` / `blob_namer` with the main pipeline. Both
/// pipelines stage events into the same coord (atomic
/// `claim_offsets` keeps log_index offsets consistent) and write
/// blobs through the same atomic-counter namer (no path
/// collisions). The materializer reads from coord; it doesn't
/// care which pipeline staged what.
///
/// Per pending table, the task:
/// 1. Calls `Snapshotter::run` with that single schema. Snapshotter
///    reads PG via the shared `SnapshotSource`, pushes rows
///    through this task's pipeline, flushes per-chunk, stamps
///    progress + completion in coord (`mark_table_snapshot_complete`).
/// 2. Sends `PendingSnapshotMsg { ident, result: Ok(()) }` so the
///    main loop calls `materializer.mark_snapshot_complete` and
///    starts applying the table's CDC events.
///
/// On failure, sends `Err` and exits — the main loop converts to
/// [`MainLoopError::BackgroundSnapshot`] and the operator restarts
/// pg2iceberg, which re-enters the snapshot via the per-table
/// progress cursor in coord.
#[allow(clippy::too_many_arguments)]
async fn run_pending_snapshot_task(
    snapshot_source_factory: SnapshotSourceFactory,
    pending_schemas: Vec<TableSchema>,
    coord: Arc<dyn Coordinator>,
    blob: Arc<dyn BlobStore>,
    blob_namer: Arc<dyn BlobNamer>,
    metrics: Arc<dyn pg2iceberg_core::Metrics>,
    flush_rows: usize,
    pk_per_table: std::collections::BTreeMap<TableIdent, Vec<pg2iceberg_core::ColumnName>>,
    translation_per_table: std::collections::BTreeMap<TableIdent, TableIdent>,
    table_oids: std::collections::BTreeMap<TableIdent, u32>,
    chunk_size: usize,
    tx: tokio::sync::mpsc::UnboundedSender<PendingSnapshotMsg>,
) {
    // Build the task-local pipeline. Same configuration shape as the
    // main pipeline, just owned by this task. Marker mode is NOT
    // enabled — markers fire on user CDC, not on snapshot rows.
    let mut pipeline: Pipeline<dyn Coordinator> = Pipeline::with_metrics(
        Arc::clone(&coord),
        Arc::clone(&blob),
        Arc::clone(&blob_namer),
        flush_rows,
        metrics,
    );
    for (ident, pks) in &pk_per_table {
        if !pks.is_empty() {
            pipeline.register_primary_keys(ident.clone(), pks.clone());
        }
    }
    for (pg_ident, ice_ident) in &translation_per_table {
        if pg_ident != ice_ident {
            pipeline.register_table_translation(pg_ident.clone(), ice_ident.clone());
        }
    }

    let source = match snapshot_source_factory(&pending_schemas).await {
        Ok(s) => s,
        Err(e) => {
            // Source-construction failure is fatal — without a source
            // none of the pending tables can be backfilled. Surface
            // the error against the first pending ident; the operator
            // sees one error rather than N copies.
            if let Some(first) = pending_schemas.first() {
                let _ = tx.send(PendingSnapshotMsg {
                    ident: first.ident.clone(),
                    result: Err(format!("snapshot source factory: {e}")),
                });
            }
            return;
        }
    };

    for schema in &pending_schemas {
        let snapshotter = pg2iceberg_snapshot::Snapshotter::new(Arc::clone(&coord))
            .with_chunk_size(chunk_size)
            .with_table_oids(table_oids.clone());
        match snapshotter
            .run(source.as_ref(), std::slice::from_ref(schema), &mut pipeline)
            .await
        {
            Ok(_snap_lsn) => {
                // The pipeline's flush is per-chunk inside
                // Snapshotter::run; nothing more to do here. Emit
                // the per-table completion. If the receiver is
                // gone (main loop exited / shut down), drop
                // silently — the task exits anyway.
                let _ = tx.send(PendingSnapshotMsg {
                    ident: schema.ident.clone(),
                    result: Ok(()),
                });
                tracing::info!(table = %schema.ident, "background snapshot table complete");
            }
            Err(e) => {
                let _ = tx.send(PendingSnapshotMsg {
                    ident: schema.ident.clone(),
                    result: Err(format!("snapshot run: {e}")),
                });
                // Stop on first failure — the operator will restart
                // pg2iceberg, which re-enters this path with the
                // per-table progress cursor that resumes from where
                // we left off.
                return;
            }
        }
    }
}
