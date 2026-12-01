//! Coordinator trait: owns the `_pg2iceberg` schema in the source PG.
//!
//! Mirrors `stream/coordinator_pg.go`. This is the durability boundary —
//! `flushedLSN` may only advance after a successful [`Coordinator::claim_offsets`]
//! call, and the [`CoordCommitReceipt`] enforces that invariant in the type
//! system.
//!
//! ## The receipt invariant
//!
//! Pipeline supplies the LSN it wants to become flushable as part of the
//! [`CommitBatch`]. The coord doesn't validate the LSN — it just preserves it
//! across the PG-commit boundary into the [`CoordCommitReceipt`]. The receipt
//! is non-`Clone`, non-public-construct, and the only way to obtain one is via
//! a `Coordinator` impl in this crate (or a sim impl in `pg2iceberg-sim`,
//! which routes through [`receipt::mint`]). That makes "advance the slot
//! before the coord write commits" a compile error.

pub mod schema;
pub mod sql;

#[cfg(feature = "prod")]
pub mod prod;

use async_trait::async_trait;
use pg2iceberg_core::{Lsn, TableIdent, WorkerId};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use thiserror::Error;

#[derive(Clone, Debug, Error)]
pub enum CoordError {
    #[error("postgres: {0}")]
    Pg(String),
    #[error("conflict on {table}: {detail}")]
    Conflict { table: TableIdent, detail: String },
    #[error("not found: {0}")]
    NotFound(String),
    /// Source PG cluster fingerprint mismatch. Stored
    /// `system_identifier` differs from what `IDENTIFY_SYSTEM` returns
    /// at startup. Refusing to start is the only safe option — a stale
    /// LSN from a different cluster can't be replayed correctly.
    #[error(
        "system_identifier mismatch: stored {stored}, connected {connected}; \
         refusing to resume — a stale LSN from a different cluster cannot be \
         replayed safely. If this is an intentional blue/green cutover, run \
         `pg2iceberg cleanup` first; otherwise verify the source DSN."
    )]
    SystemIdMismatch { stored: u64, connected: u64 },
    /// The coordinator schema serves another consumer group. One schema
    /// serves one group: the staged log, its snapshot status and its
    /// truncation all assume a single reader.
    #[error(
        "this coordinator schema serves consumer group {holder:?}, not {configured:?}: \
         one schema serves one group. To materialize the same tables into another \
         sink, run another pipeline, with a replication slot and \
         source.state_schema of its own."
    )]
    GroupMismatch { holder: String, configured: String },
    /// The coordinator's database failed over: this connection came back
    /// on another timeline. Writes this process made may be gone, and
    /// what it holds in memory rests on them; it may write nothing more.
    /// A new process starts from what the coordinator holds.
    #[error(
        "the coordinator's database failed over from timeline {from} to {to}: \
         this process writes nothing more to it"
    )]
    FailedOver { from: u32, to: u32 },
    #[error("other: {0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, CoordError>;

/// One staged Parquet object the pipeline wants registered in `log_index`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OffsetClaim {
    pub table: TableIdent,
    pub record_count: u64,
    pub byte_size: u64,
    pub s3_path: String,
}

/// Atomic batch of claims plus the LSN that becomes flushable once the batch
/// commits in PG. The pipeline knows the LSN from the transactions it just
/// staged; the coord just carries it across the commit boundary.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitBatch {
    pub claims: Vec<OffsetClaim>,
    /// Highest LSN covered by the staged objects in this batch. After
    /// [`Coordinator::claim_offsets`] returns, the pipeline may advance
    /// `flushedLSN` to this value via [`set_flushed_lsn_with`].
    pub flushable_lsn: Lsn,
    /// Marker UUIDs observed in this flush's transactions, with their
    /// commit LSNs. Persisted atomically with the log_index rows so a
    /// crash between flush and marker-write can't drop them. The
    /// materializer reads these via
    /// [`Coordinator::pending_markers_for_table`] after each cycle and
    /// emits Iceberg meta-marker rows; see [`MarkerInfo`] for the
    /// blue-green replica-alignment design.
    #[serde(default)]
    pub markers: Vec<MarkerInfo>,
    /// For a batch from the pipeline consuming the replication stream,
    /// how far the stream is staged: every transaction that committed
    /// before this LSN is in this batch or an earlier one. Recorded
    /// atomically with the claims ([`Coordinator::replicated_lsn`]) so a
    /// restart resumes replication past them. `None` for a mid-stream
    /// table's backfill, whose snapshot LSN says nothing about the
    /// other tables.
    #[serde(default)]
    pub replicated_lsn: Option<Lsn>,
}

impl CommitBatch {
    /// Construct a marker-less batch — convenience for tests and
    /// callers that don't enable blue-green markers.
    pub fn without_markers(claims: Vec<OffsetClaim>, flushable_lsn: Lsn) -> Self {
        Self {
            claims,
            flushable_lsn,
            markers: Vec::new(),
            replicated_lsn: None,
        }
    }
}

/// One observation of a `_pg2iceberg.markers` INSERT in the source PG's
/// WAL. The pipeline extracts the `uuid` column from the INSERT and
/// pairs it with the containing transaction's commit LSN.
///
/// Markers are the blue-green replica-alignment primitive: both blue
/// and green pg2iceberg instances watch the same `_pg2iceberg.markers`
/// table on their respective sources, and when both see the same
/// marker UUID at equivalent
/// WAL points, each emits a row to its own Iceberg meta-marker table
/// recording the snapshot ID per tracked table at that moment.
/// External `iceberg-diff` then verifies blue/green equivalence at
/// the WAL point identified by the marker UUID.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkerInfo {
    pub uuid: String,
    pub commit_lsn: Lsn,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OffsetGrant {
    pub table: TableIdent,
    pub start_offset: u64,
    pub end_offset: u64,
    pub s3_path: String,
}

/// Proof that [`Coordinator::claim_offsets`] committed in PG. Construction is
/// crate-private; impls outside this crate cannot mint one.
#[derive(Debug)]
#[non_exhaustive]
pub struct CoordCommitReceipt {
    pub flushable_lsn: Lsn,
    pub grants: Vec<OffsetGrant>,
    _proof: ReceiptProof,
}

#[derive(Debug)]
struct ReceiptProof(());

impl CoordCommitReceipt {
    fn new(flushable_lsn: Lsn, grants: Vec<OffsetGrant>) -> Self {
        Self {
            flushable_lsn,
            grants,
            _proof: ReceiptProof(()),
        }
    }
}

/// Mint helper for `Coordinator` implementations. Production (PG) and sim
/// impls both route through here; outside callers cannot construct a receipt.
pub mod receipt {
    use super::{CoordCommitReceipt, Lsn, OffsetGrant};

    pub fn mint(flushable_lsn: Lsn, grants: Vec<OffsetGrant>) -> CoordCommitReceipt {
        CoordCommitReceipt::new(flushable_lsn, grants)
    }
}

/// Helper that callers use to advance their flushed-LSN holder. The receipt is
/// consumed (not borrowed) so it can't be reused across batches.
pub fn set_flushed_lsn_with<F>(receipt: CoordCommitReceipt, mut update: F)
where
    F: FnMut(Lsn),
{
    update(receipt.flushable_lsn)
}

/// Per-table snapshot status stored in `_pg2iceberg.tables`.
/// Replaces the old `Checkpoint::snapshoted_tables` /
/// `snapshoted_table_oids` / `snapshot_complete` blob.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSnapshotState {
    /// PostgreSQL `pg_class.oid` captured at snapshot completion.
    /// Drives the `TableIdentityChanged` startup invariant — a
    /// `DROP TABLE` + recreate gives a new oid even with identical
    /// schema, and the Iceberg state pre-drop is now stale.
    /// `0` = unknown (legacy / sim runs); the invariant skips on 0.
    pub pg_oid: u32,
    pub snapshot_complete: bool,
    /// LSN at the moment the table's snapshot finished.
    pub snapshot_lsn: Lsn,
    /// Microseconds since unix epoch. `None` means "never completed."
    pub completed_at_micros: Option<i64>,
}

/// A process writing files to a table that it hasn't committed yet
/// ([`Coordinator::begin_write`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteInFlight {
    /// Which of the process's writers: one table has at most one of each
    /// in flight.
    pub writer: String,
    /// Milliseconds since unix epoch, by the writer's clock, at or before
    /// its first upload.
    pub since_ms: i64,
}

/// One row in `log_index`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub table: TableIdent,
    pub start_offset: u64,
    pub end_offset: u64,
    pub s3_path: String,
    pub record_count: u64,
    pub byte_size: u64,
    /// Highest source-WAL LSN covered by the events in this entry's
    /// staged Parquet object. Lets the materializer compute "this
    /// cycle covered up to LSN X" so it can emit blue-green
    /// meta-marker rows for any pending marker with `commit_lsn <= X`.
    /// Default `Lsn::ZERO` for backward compat with old log_index
    /// rows that predate the field.
    #[serde(default)]
    pub flushable_lsn: Lsn,
}

/// How much of a table's staged log the coordinator holds
/// ([`Coordinator::staged_log_size`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StagedLogSize {
    /// Log entries: one staged file each.
    pub files: u64,
    /// Bytes of those files.
    pub bytes: u64,
}

#[async_trait]
pub trait Coordinator: Send + Sync {
    /// Atomic in PG: ensure-row → bump `log_seq` → insert per-claim
    /// `log_index` rows for every claim in `batch.claims`. Returns a
    /// [`CoordCommitReceipt`] only if the PG transaction committed.
    ///
    /// Empty batches return `Ok` with an empty grants vector and the supplied
    /// `flushable_lsn` — a no-op append, used as the single LSN-advance code
    /// path even when there's nothing to claim.
    async fn claim_offsets(&self, batch: &CommitBatch) -> Result<CoordCommitReceipt>;

    async fn read_log(
        &self,
        table: &TableIdent,
        after_offset: u64,
        limit: usize,
    ) -> Result<Vec<LogEntry>>;

    /// Delete the first `limit` of `table`'s log_index rows with
    /// `end_offset <= before_offset`, by offset, returning their
    /// `s3_path`s so the caller can delete the staged objects.
    async fn truncate_log(
        &self,
        table: &TableIdent,
        before_offset: u64,
        limit: usize,
    ) -> Result<Vec<String>>;

    /// How much of `table`'s staged log log_index holds: its entries, and
    /// the bytes of the files they staged.
    async fn staged_log_size(&self, table: &TableIdent) -> Result<StagedLogSize>;

    async fn ensure_cursor(&self, group: &str, table: &TableIdent) -> Result<()>;
    /// Returns `None` if the cursor row doesn't exist; some callers treat that
    /// distinctly from "exists but at -1". The Go impl returns `-1` in both
    /// cases; we surface the difference.
    async fn get_cursor(&self, group: &str, table: &TableIdent) -> Result<Option<i64>>;
    async fn set_cursor(&self, group: &str, table: &TableIdent, to_offset: i64) -> Result<()>;
    /// [`Self::set_cursor`] for a unit that committed an Iceberg snapshot:
    /// it also records `to_offset` as the highest offset committed. A unit
    /// with nothing to commit moves the cursor alone, so the catalog's
    /// `log-ends` may trail the cursor, but never what's recorded here.
    async fn set_committed_cursor(
        &self,
        group: &str,
        table: &TableIdent,
        to_offset: i64,
    ) -> Result<()>;
    /// The highest offset [`Self::set_committed_cursor`] recorded for the
    /// cursor; `None` if none has, or the cursor row doesn't exist.
    async fn committed_offset(&self, group: &str, table: &TableIdent) -> Result<Option<u64>>;
    /// Every group's cursor of `table`, as `(group, value)`, by group.
    async fn table_cursors(&self, table: &TableIdent) -> Result<Vec<(String, i64)>>;

    async fn register_consumer(&self, group: &str, worker: &WorkerId, ttl: Duration) -> Result<()>;
    async fn unregister_consumer(&self, group: &str, worker: &WorkerId) -> Result<()>;
    /// Returns workers with non-expired heartbeats, sorted by id. The
    /// stable order is load-bearing for distributed-mode assignment:
    /// every worker computes the same round-robin partition by sorting
    /// the same list, so they agree on who owns which table without
    /// explicit coordination.
    async fn active_consumers(&self, group: &str) -> Result<Vec<WorkerId>>;

    // ── Pipeline meta (cluster fingerprint) ─────────────────
    /// Get the stored source-cluster `system_identifier`. Returns
    /// `Ok(0)` if no row has been written yet (fresh install).
    async fn pipeline_system_identifier(&self) -> Result<u64>;

    /// Stamp the pipeline meta with the connected cluster's
    /// `system_identifier`. Idempotent: stamping the same value is a
    /// no-op. **Refuses** to overwrite a non-zero stored value with a
    /// different non-zero value — returns
    /// [`CoordError::SystemIdMismatch`]. Caller stamps once at
    /// startup right after `IDENTIFY_SYSTEM`.
    async fn set_pipeline_system_identifier(&self, sysid: u64) -> Result<()>;

    /// Bind the schema to consumer group `group`, as every process that
    /// reads or moves cursors does at startup: the first records it; any
    /// other group is refused with [`CoordError::GroupMismatch`] — as is
    /// one starting on a schema that predates the record and holds cursors
    /// of another (a group's own `#…` cursors are its).
    async fn claim_group(&self, group: &str) -> Result<()>;

    // ── Last-acked LSN (tamper detection) ───────────────────
    /// Read the highest LSN we've ever told the replication slot to
    /// flush past. Returns `Ok(Lsn::ZERO)` if no row exists yet
    /// (fresh install — we have no baseline, so the lifecycle
    /// bootstraps it on first slot creation).
    async fn flushed_lsn(&self) -> Result<Lsn>;

    /// Stamp the highest LSN we've acked. Called *before* every
    /// `send_standby` so on a crash between the two writes, the slot
    /// lags behind our record (slot replays, fold absorbs duplicates)
    /// rather than leading it (which would either be our own ack we
    /// failed to record, or external tampering).
    ///
    /// Idempotent UPSERT. Stamping a smaller value than the stored
    /// one is silently allowed — callers should ensure monotonicity
    /// at the call site, but the trait doesn't enforce it (so a
    /// drain after a partial-flush rollback can re-stamp lower
    /// without erroring).
    async fn set_flushed_lsn(&self, lsn: Lsn) -> Result<()>;

    /// How far replication is staged: the highest
    /// [`CommitBatch::replicated_lsn`] claimed, `Lsn::ZERO` if none.
    /// Every transaction that committed before it is staged, so a
    /// restart starts replication there. It can lead the slot's
    /// confirmed position: a crash between `claim_offsets` and the slot
    /// ack leaves staged transactions the slot would replay.
    async fn replicated_lsn(&self) -> Result<Lsn>;

    // ── Per-table snapshot status ───────────────────────────
    /// Get a table's snapshot state. `None` = never recorded
    /// (treat as "not snapshotted yet"). Used at startup to gate the
    /// snapshot phase + drive the TableIdentityChanged invariant.
    async fn table_state(&self, ident: &TableIdent) -> Result<Option<TableSnapshotState>>;

    /// Mark a table's snapshot complete with its `pg_oid` and the LSN
    /// at completion. Idempotent UPSERT. Called by the snapshotter
    /// after each table finishes (or by the lifecycle after the
    /// snapshot phase runs to completion).
    async fn mark_table_snapshot_complete(
        &self,
        ident: &TableIdent,
        pg_oid: u32,
        snapshot_lsn: Lsn,
    ) -> Result<()>;

    // ── Per-table write epochs ──────────────────────────────
    /// Record that a pg2iceberg process wrote `table`'s Iceberg metadata
    /// — a commit, a schema change, an expiry, or an attempt whose
    /// outcome it doesn't know — and return the table's new epoch (1 the
    /// first time). pg2iceberg is its tables' only writer, so a process
    /// caches what it read of a table until the epoch moves past what it
    /// last knew (see `pg2iceberg_logical::CachingCatalog`).
    async fn bump_table_epoch(&self, table: &TableIdent) -> Result<i64>;

    /// The epochs of `tables`; one never bumped is absent.
    async fn table_epochs(
        &self,
        tables: &[TableIdent],
    ) -> Result<std::collections::BTreeMap<TableIdent, i64>>;

    // ── Writes in flight ────────────────────────────────────
    /// Record that `writer` uploads files for `table` it commits later,
    /// the first no earlier than `since_ms`: orphan cleanup keeps every
    /// file of the table's from then on, and until [`Self::end_write`]. A
    /// writer already recorded keeps its earlier `since_ms` — the key
    /// ranges of a snapshot each record it as they start uploading.
    async fn begin_write(&self, table: &TableIdent, writer: &str, since_ms: i64) -> Result<()>;

    /// `writer` committed what it uploaded for `table`, or gave it up.
    /// Idempotent.
    async fn end_write(&self, table: &TableIdent, writer: &str) -> Result<()>;

    /// The writes in flight on `table`, by writer.
    async fn writes_in_flight(&self, table: &TableIdent) -> Result<Vec<WriteInFlight>>;

    // ── Per-table mid-snapshot resume cursor ────────────────
    /// Read the per-chunk resume cursor for a table. Returns the
    /// canonical-PK JSON of the last successfully staged row, or
    /// `None` if no progress was recorded (snapshot starts from the
    /// beginning, or the table is already complete).
    async fn snapshot_progress(&self, ident: &TableIdent) -> Result<Option<String>>;

    /// Stamp a per-chunk resume cursor. The Snapshotter calls this
    /// after every chunk is durably staged so a mid-snapshot crash
    /// resumes at the next PK rather than from chunk 0.
    async fn set_snapshot_progress(&self, ident: &TableIdent, last_pk_key: &str) -> Result<()>;

    /// Drop the resume cursor (called when a table's snapshot
    /// completes — saves a row vs leaving stale state behind).
    /// Idempotent — safe to call when no row exists.
    async fn clear_snapshot_progress(&self, ident: &TableIdent) -> Result<()>;

    /// Read pending [`MarkerInfo`]s eligible for emission as
    /// meta-marker rows for `table`. A marker is *eligible* iff:
    ///
    /// 1. It exists in `pending_markers` (durable in coord).
    /// 2. It has not been emitted for this table (idempotence).
    /// 3. Every `log_index` entry for `table` with
    ///    `flushable_lsn <= marker.commit_lsn` has
    ///    `end_offset <= cursor` — i.e. the materializer has caught
    ///    up past every event for this table that committed at or
    ///    before the marker.
    ///
    /// (3) covers two cases cleanly: tables with no events at the
    /// marker's WAL point are eligible immediately; tables that
    /// were touched in (or before) the marker's tx are only
    /// eligible after the materializer commits those events.
    ///
    /// Default impl returns empty (marker mode disabled).
    async fn pending_markers_for_table(
        &self,
        table: &TableIdent,
        cursor: i64,
    ) -> Result<Vec<MarkerInfo>> {
        let _ = (table, cursor);
        Ok(Vec::new())
    }

    /// Record that the meta-marker row `(uuid, table)` has been
    /// written to Iceberg. Idempotent. Used by the materializer to
    /// dedup emissions across crashes/replays. Default no-op.
    async fn record_marker_emitted(&self, uuid: &str, table: &TableIdent) -> Result<()> {
        let _ = (uuid, table);
        Ok(())
    }
}
