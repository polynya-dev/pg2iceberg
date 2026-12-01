//! Materializer: reads the coord log, decodes staged Parquet, folds events,
//! resolves TOAST + re-insert promotion, writes Iceberg data + delete files,
//! commits to the catalog, and advances the cursor.
//!
//! Single-worker cycle is the core. Distributed mode (multi-worker
//! round-robin), combined-mode CachedStream, and the async ticker
//! are layered on top — see the `enable_distributed_mode`,
//! `compact_cycle`, and `expire_cycle` entry points.
//!
//! ## Cycle ordering (the durability gate, again)
//!
//! 1. Read coord cursor for `(group, table)`.
//! 2. `read_log` for entries strictly after the cursor.
//! 3. Fetch every staged Parquet file via the blob store; decode into
//!    `MatEvent`s (LSN-ordered already from the writer side).
//! 4. Fold by PK; resolve TOAST against the FileIndex; promote re-inserts.
//! 5. `TableWriter::prepare` → upload data file + equality-delete file
//!    chunks via the blob store.
//! 6. `Catalog::commit_snapshot` — materializer **must not advance the
//!    cursor before this returns success**. On failure, the next cycle
//!    replays from the same cursor (idempotent because Iceberg snapshot
//!    history is append-only and the staged Parquet is unchanged).
//! 7. `Coordinator::set_cursor` to the highest end_offset processed.
//! 8. Update FileIndex with the new data file + removed PKs.

use crate::catalog_cache::CachingCatalog;
use crate::relation_event;
use crate::staged_log::{StagedLog, LOG_PAGE_ENTRIES, READ_AHEAD};
use crate::standby::{NoStandby, Standby};
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use pg2iceberg_coord::{Coordinator, LogEntry};
use pg2iceberg_core::metrics::{labels, names, Labels};
use pg2iceberg_core::typemap::IcebergType;
use pg2iceberg_core::{
    is_snapshot_xid, Clock, ColumnName, ColumnSchema, IdGen, Lsn, Metrics, Namespace, NoopMetrics,
    Op, PgValue, Row, TableIdent, TableSchema, Timestamp,
};
use pg2iceberg_iceberg::deletion_vector::{read_deletion_vector, Positions, PuffinWriter};
use pg2iceberg_iceberg::meta::{
    self as meta_schema, CheckpointStats, CompactionStats, FlushStats, MaintenanceStats,
};
use pg2iceberg_iceberg::partial::{self, PartialFile};
use pg2iceberg_iceberg::reader::RowBatches;
use pg2iceberg_iceberg::{
    apply_schema_changes, catch_up_from_catalog, fold_events_with_sources, is_dropped_column,
    live_deletion_vectors, promote_re_inserts, read_data_file, reconcile_columns,
    resolve_unchanged_cols, toast_files, Catalog, DataFile, Deletes, DeletionVector, FileIndex,
    FormatVersion, IcebergError, LiveRows, LogRange, MaterializedRow, PkKey, PreparedCommit, RowId,
    SchemaChange, StoredRowIds, TableMetadata, TableWriter, WriterError,
};
use pg2iceberg_stream::codec::decode_chunk;
use pg2iceberg_stream::{BlobStore, MatEvent, StreamError};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use thiserror::Error;
use tracing::field::Empty;
use tracing::Instrument as _;

/// Build the [`TableSchema`] for the blue-green meta-marker table.
/// Each pg2iceberg instance writes one row per `(marker_uuid, table)`
/// pair to its instance-local meta-marker table; an external
/// `iceberg-diff` tool joins blue's and green's tables on
/// `marker_uuid` to verify replica equivalence at WAL points.
///
/// Composite PK on `(uuid, table_name)` so re-emission (e.g. across
/// crash + replay) deduplicates idempotently via the materializer's
/// PK-keyed equality-delete write path.
pub fn meta_marker_table_schema(meta_namespace: &str, table_name: &str) -> TableSchema {
    TableSchema {
        ident: TableIdent {
            namespace: Namespace(vec![meta_namespace.to_string()]),
            name: table_name.to_string(),
        },
        columns: vec![
            ColumnSchema {
                name: "uuid".into(),
                field_id: 1,
                ty: IcebergType::String,
                nullable: false,
                is_primary_key: true,
            },
            ColumnSchema {
                name: "table_name".into(),
                field_id: 2,
                ty: IcebergType::String,
                nullable: false,
                is_primary_key: true,
            },
            ColumnSchema {
                name: "snapshot_id".into(),
                field_id: 3,
                ty: IcebergType::Long,
                nullable: false,
                is_primary_key: false,
            },
        ],
        partition_spec: Vec::new(),
        pg_schema: None,
    }
}

#[derive(Debug, Error)]
pub enum MaterializerError {
    #[error("coord: {0}")]
    Coord(#[from] pg2iceberg_coord::CoordError),
    #[error("blob: {0}")]
    Blob(#[from] StreamError),
    #[error("catalog: {0}")]
    Catalog(#[from] IcebergError),
    #[error("writer: {0}")]
    Writer(#[from] WriterError),
    #[error("table not registered: {0}")]
    UnknownTable(TableIdent),
    #[error("compaction: {0}")]
    Compact(String),
    #[error("orphan cleanup: {0}")]
    Cleanup(String),
    /// The unit being built starts in a log range the catalog says a
    /// commit already applied, up to `end` (see [`LogRange`]): its cursor
    /// update never happened. Handled within a cycle, never returned.
    #[error("log already applied up to offset {end}")]
    AlreadyApplied { end: u64 },
    /// A unit's commit conflicted with the table as it is now: upgraded to
    /// v3 since the unit was prepared, or another commit removed files or
    /// deletion vectors its vectors name — a rewrite. The unit is prepared
    /// again, from the log, against the table as it is ([`Materializer::apply_table`]):
    /// handled within a cycle, unless it keeps happening.
    #[error("the table changed under the commit: {0}")]
    TableChanged(String),
    /// The table's log starts past its cursor: entries it hasn't applied
    /// are gone ([`Materializer::log_continues`]).
    #[error(
        "{table}'s staged log starts at offset {start}, past its cursor at {cursor}: \
         changes it hasn't applied are gone, and the table needs a new snapshot"
    )]
    LogGap {
        table: TableIdent,
        cursor: i64,
        start: u64,
    },
    /// The catalog's record of the table's applied log trails what the
    /// coordinator has committed to it ([`Materializer::check_catalog_current`]):
    /// the table was restored from a backup or recreated, and applying
    /// the log on from the cursor would silently skip what it lost.
    #[error(
        "{table}: the catalog records {} for group {group}, but a commit applied \
         the log up to offset {committed}: the table was restored from a backup or \
         recreated, and is missing changes. Restore the catalog to its latest state, \
         or run `pg2iceberg cleanup` and snapshot the table again",
        match .recorded { Some(end) => format!("offset {end}"), None => "no commit".to_string() }
    )]
    CatalogBehind {
        table: TableIdent,
        group: String,
        recorded: Option<u64>,
        committed: u64,
    },
}

impl From<partial::ReadError> for MaterializerError {
    fn from(e: partial::ReadError) -> Self {
        match e {
            partial::ReadError::Blob(e) => e.into(),
            partial::ReadError::Decode(e) => e.into(),
        }
    }
}

pub type Result<T> = std::result::Result<T, MaterializerError>;

#[async_trait]
pub trait MaterializerNamer: Send + Sync {
    /// Generate a unique blob path for a materialized file. `kind`
    /// is one of `"data"`, `"eq-delete"`, `"dv"` (a Puffin file of
    /// deletion vectors: see [`file_extension`]), `"compact"`, `"meta"`,
    /// `"meta-marker"`. `partition_segment` is the Hive-style
    /// `col=val/col2=val2` path component for partitioned data /
    /// delete files; empty for unpartitioned tables and for
    /// non-data file kinds (meta, marker, etc.).
    ///
    /// Iceberg readers track file location explicitly in the
    /// manifest, so the layout below is convention rather than
    /// requirement — but every mainstream Iceberg writer (Spark,
    /// Trino, Flink) uses it, and some readers (older Spark,
    /// ClickHouse's `_path` virtual column) lean on it for partition
    /// pruning. Sticking to it keeps cross-engine debugging painless.
    async fn next_path(&self, table: &TableIdent, kind: &str, partition_segment: &str) -> String;

    /// The directory every path [`Self::next_path`] hands out for
    /// `table` lies under, and that holds nothing else — so orphan
    /// cleanup can treat any file in it that `table` doesn't reference
    /// as its own leftover.
    async fn table_dir(&self, table: &TableIdent) -> String;
}

/// Deterministic counter-based namer for the sim and tests. Never use it
/// in production: its counter restarts at 0 in every process, so after a
/// restart it hands out paths a previous process already committed — and
/// uploading to one overwrites a live data file. Production uses
/// [`UuidMaterializerNamer`].
pub struct CounterMaterializerNamer {
    counter: std::sync::atomic::AtomicU64,
    base: String,
}

impl CounterMaterializerNamer {
    pub fn new(base: impl Into<String>) -> Self {
        Self {
            counter: std::sync::atomic::AtomicU64::new(0),
            base: base.into(),
        }
    }
}

#[async_trait]
impl MaterializerNamer for CounterMaterializerNamer {
    async fn next_path(&self, table: &TableIdent, kind: &str, partition_segment: &str) -> String {
        let n = self
            .counter
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        file_path(
            &self.base,
            table,
            kind,
            partition_segment,
            &format!("{n:010}"),
        )
    }

    async fn table_dir(&self, table: &TableIdent) -> String {
        table_dir(&self.base, table)
    }
}

/// Production namer: a random UUID per file, so paths never repeat —
/// not across restarts, and not between distributed workers.
pub struct UuidMaterializerNamer {
    id_gen: Arc<dyn IdGen>,
    base: String,
}

impl UuidMaterializerNamer {
    pub fn new(id_gen: Arc<dyn IdGen>, base: impl Into<String>) -> Self {
        Self {
            id_gen,
            base: base.into(),
        }
    }
}

#[async_trait]
impl MaterializerNamer for UuidMaterializerNamer {
    async fn next_path(&self, table: &TableIdent, kind: &str, partition_segment: &str) -> String {
        let id: String = self
            .id_gen
            .new_uuid()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        file_path(&self.base, table, kind, partition_segment, &id)
    }

    async fn table_dir(&self, table: &TableIdent) -> String {
        table_dir(&self.base, table)
    }
}

/// `<base>/<namespace>.<table>`: one directory per table, namespace
/// included, so same-named tables in different namespaces never share
/// one. (Files written before the namespace was added sit in
/// `<base>/<table>`; orphan cleanup leaves them alone.)
fn table_dir(base: &str, table: &TableIdent) -> String {
    format!("{}/{table}", base.trim_end_matches('/'))
}

/// Layout: `<table_dir>/data/[<col=val>/...]/<kind>-<id>.parquet`.
/// Data and eq-delete files share the `data/` subdirectory (Iceberg
/// writers always co-locate them); meta / compact / marker outputs go in
/// their own per-kind subdir.
fn file_path(
    base: &str,
    table: &TableIdent,
    kind: &str,
    partition_segment: &str,
    id: &str,
) -> String {
    let dir = table_dir(base, table);
    let kind_dir = match kind {
        "data" | "eq-delete" | "dv" => "data",
        other => other,
    };
    let extension = file_extension(kind);
    if partition_segment.is_empty() {
        format!("{dir}/{kind_dir}/{kind}-{id}.{extension}")
    } else {
        format!("{dir}/{kind_dir}/{partition_segment}/{kind}-{id}.{extension}")
    }
}

/// The extension of a materialized file of `kind`: a Puffin file of
/// deletion vectors (`"dv"`), or Parquet.
pub fn file_extension(kind: &str) -> &'static str {
    match kind {
        "dv" => "puffin",
        _ => "parquet",
    }
}

/// Render the Hive-style `col1=val1/col2=val2` path segment for a
/// chunk's partition values. Empty when the table is unpartitioned
/// or the chunk has no partition values. Field names are taken from
/// `partition_spec` in declaration order; values are URL-encoded so
/// path-unsafe characters (`/`, `=`, spaces, `%`) survive a
/// round-trip through S3 + filesystem listings.
pub fn render_partition_segment(
    partition_spec: &[pg2iceberg_core::PartitionField],
    partition_values: &[pg2iceberg_core::PartitionLiteral],
) -> String {
    if partition_spec.is_empty() || partition_values.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    for (i, (field, value)) in partition_spec
        .iter()
        .zip(partition_values.iter())
        .enumerate()
    {
        if i > 0 {
            out.push('/');
        }
        out.push_str(&hive_escape(&field.name));
        out.push('=');
        out.push_str(&hive_escape(&format_partition_literal(value)));
    }
    out
}

/// Format a `PartitionLiteral` as the string PG/Spark/Trino use in
/// Hive partition paths. Mirrors what the Iceberg spec calls
/// "partition transform string representation":
/// integers/booleans render as their literal text; null becomes
/// `__HIVE_DEFAULT_PARTITION__`; binary becomes lowercase hex.
fn format_partition_literal(v: &pg2iceberg_core::PartitionLiteral) -> String {
    use pg2iceberg_core::PartitionLiteral;
    match v {
        PartitionLiteral::Null => "__HIVE_DEFAULT_PARTITION__".to_string(),
        PartitionLiteral::Int(x) => x.to_string(),
        PartitionLiteral::Long(x) => x.to_string(),
        PartitionLiteral::Float(x) => format!("{}", x.0),
        PartitionLiteral::Double(x) => format!("{}", x.0),
        PartitionLiteral::String(s) => s.clone(),
        PartitionLiteral::Boolean(b) => b.to_string(),
        // Iceberg's `PartitionPath.escape` renders `byte[]` values as
        // standard Base64 (RFC 4648, with `=` padding). The `hive_escape`
        // step below URL-escapes any `/` or `+` characters that would
        // be unsafe in path segments. Hex would be simpler but doesn't
        // match what Spark / Trino / iceberg-rust readers produce.
        PartitionLiteral::Binary(b) => base64_standard(b),
        PartitionLiteral::Decimal { unscaled, scale } => {
            // Render as decimal-with-point so reads can round-trip
            // back without ambiguity. Scale=0 → integer literal.
            if *scale == 0 {
                unscaled.to_string()
            } else {
                let abs = unscaled.unsigned_abs();
                let s = abs.to_string();
                let scale_usize = *scale as usize;
                let sign = if *unscaled < 0 { "-" } else { "" };
                if s.len() > scale_usize {
                    let split = s.len() - scale_usize;
                    format!("{sign}{}.{}", &s[..split], &s[split..])
                } else {
                    let pad = scale_usize - s.len();
                    format!("{sign}0.{}{}", "0".repeat(pad), s)
                }
            }
        }
    }
}

/// Standard RFC 4648 Base64 encoder. Inlined here rather than
/// pulling in the `base64` crate because the only callers are
/// partition-path rendering (a few bytes per call); that doesn't
/// merit a transitive dep.
fn base64_standard(bytes: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    let mut chunks = bytes.chunks_exact(3);
    for c in chunks.by_ref() {
        let n = ((c[0] as u32) << 16) | ((c[1] as u32) << 8) | (c[2] as u32);
        out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
        out.push(ALPHABET[((n >> 6) & 0x3f) as usize] as char);
        out.push(ALPHABET[(n & 0x3f) as usize] as char);
    }
    let rem = chunks.remainder();
    match rem.len() {
        1 => {
            let n = (rem[0] as u32) << 16;
            out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
            out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
            out.push('=');
            out.push('=');
        }
        2 => {
            let n = ((rem[0] as u32) << 16) | ((rem[1] as u32) << 8);
            out.push(ALPHABET[((n >> 18) & 0x3f) as usize] as char);
            out.push(ALPHABET[((n >> 12) & 0x3f) as usize] as char);
            out.push(ALPHABET[((n >> 6) & 0x3f) as usize] as char);
            out.push('=');
        }
        _ => {}
    }
    out
}

/// Percent-encode characters that aren't safe in S3 / filesystem
/// path segments. Mirrors what Spark / Trino / Hive use for
/// partition path encoding so paths are interchangeable.
fn hive_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '/' | '=' | '%' | '\\' | '"' | '\'' | ' ' | ':' | '?' | '#' | '[' | ']' | '+' => {
                let mut buf = [0u8; 4];
                for b in c.encode_utf8(&mut buf).bytes() {
                    out.push_str(&format!("%{b:02X}"));
                }
            }
            _ => out.push(c),
        }
    }
    out
}

struct TableEntry {
    schema: TableSchema,
    /// The table's format version, as last read: how its deletes are
    /// written — equality deletes on v2, deletion vectors on v3.
    format_version: FormatVersion,
    pk_cols: Vec<ColumnName>,
    file_index: FileIndex,
    /// The table's snapshot `file_index` reflects (`None`: before its
    /// first). Another process committing moves the table past it.
    index_at: Option<i64>,
    /// Cached writer; `TableWriter::new` precomputes Arrow schemas once.
    writer: TableWriter,
    /// When `true`, `cycle()` skips this table — its CDC events
    /// accumulate in `log_index` but are NOT applied to Iceberg
    /// until a snapshot task calls [`Materializer::mark_snapshot_complete`].
    /// Set by [`Materializer::register_table_pending`] for tables
    /// that need a backfill snapshot before any CDC apply (the
    /// mid-stream-add path). Defaults to `false` for the legacy
    /// [`Materializer::register_table`] entry, preserving existing
    /// behavior where the lifecycle gates the whole snapshot phase.
    gated_until_snapshot: bool,
    /// A backfill staged alongside the table's changes.
    backfill: Backfill,
    /// The initial snapshot's rows applied straight from Postgres, but
    /// not yet committed ([`Materializer::apply_snapshot_chunk`]); `None`
    /// with no snapshot being applied.
    snapshot: Option<Unit>,
    /// The table's cursor as this process last read or set it: its log
    /// is applied through this offset (`-1`: none of it, or not known).
    cursor: i64,
    /// No entry of the table's log ends before this offset: the log is
    /// truncated to here ([`truncate_log`]); `-1` until this
    /// process truncates it.
    log_start: i64,
}

/// A table backfilled mid-stream ([`Materializer::register_table_pending`])
/// has its snapshot staged into its log alongside its changes, in no
/// useful order: a change streamed before the backfill reached its row
/// lands ahead of the row's older snapshot copy, and applied in log order
/// the old copy would win (or bring back a deleted row, or leave an
/// unchanged TOAST value nothing to resolve from). So its snapshot rows
/// are applied first — tracked by a cursor of their own, under
/// [`Materializer::snapshot_group`] — and then its changes, less those
/// the snapshot already reflects.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Backfill {
    /// Not looked up yet.
    Unknown,
    /// None to apply.
    Absent,
    /// Snapshot rows to apply, from this log offset on (-1: the start).
    Applying(i64),
    /// Snapshot rows applied. Changes that committed before `since` — the
    /// first snapshot's LSN (a backfill resumed after a restart takes a
    /// newer one), so every snapshot row reflects them — are skipped.
    Applied { since: Option<Lsn> },
}

/// The snapshot cursor's value once a backfill's rows are all applied.
const SNAPSHOT_APPLIED: i64 = i64::MAX;
/// What names a group's [`Materializer::snapshot_lsn_group`]: its
/// cursors hold LSNs, not log offsets.
const SNAPSHOT_LSN_SUFFIX: &str = "#snapshot-lsn";

/// Default `cycle_rows`, in multiples of `batch_rows`.
const DEFAULT_STEPS_PER_CYCLE: usize = 8;
/// Most steps one catalog commit carries. A cycle with more than a step
/// to apply — catching up — stages its full steps and commits them
/// together, one round of catalog requests for several, rather than a
/// commit each; each is still a snapshot of its own.
pub const STEPS_PER_COMMIT: usize = 4;
/// Most files a step uploads at once.
const STEP_UPLOADS: usize = 8;
/// Most data files a step reads in part at once, to find rows whose keys
/// the index evicted, or their row ids.
const EVICTED_READS: usize = 8;
/// Default most tables a cycle applies at once.
pub const DEFAULT_TABLE_CONCURRENCY: usize = 4;
/// Most log entries a cycle truncates of a table: a long log — of a
/// release that never truncated it — is worked off a batch a cycle.
const TRUNCATE_BATCH: usize = 1000;
/// Most staged files deleted at once.
const STAGED_DELETES: usize = 8;
/// Default most bytes a table's FileIndex holds
/// ([`Materializer::with_pk_index_memory`]): pg2iceberg's, not a bare
/// `Materializer`'s. About 7 million keys: a key takes 25 bytes, and the
/// map's table grows in powers of two, so 512 MiB holds half as many.
pub const DEFAULT_PK_INDEX_MEMORY: usize = 576 << 20;

/// The writers whose writes in flight a materializer records
/// ([`Coordinator::begin_write`]): files it uploaded for a table and
/// hasn't committed yet, which orphan cleanup keeps. One table has at most
/// one write of each in flight: one process applies a table's changes,
/// and the key ranges of its snapshot share theirs.
pub mod writers {
    /// The changes the materializer applies — staged backfill rows too.
    pub const CHANGES: &str = "changes";
    /// The initial snapshot, written to the table as it's read.
    pub const SNAPSHOT: &str = "snapshot";
    /// A compaction pass of the process that applies the changes.
    pub const COMPACTION: &str = "compaction";
    /// A compaction pass of `pg2iceberg compact`.
    pub const COMPACT_COMMAND: &str = "compact command";
}

/// Steps read but not yet committed. Committed together, as one atomic
/// `commit_snapshots`, so a transaction spanning several steps becomes
/// visible at once.
#[derive(Default)]
struct Unit {
    /// Steps already folded and uploaded.
    steps: Vec<PreparedCommit>,
    /// Decoded events of the step being built.
    buf: Vec<MatEvent>,
    /// Log offset of the first entry consumed.
    start_offset: Option<u64>,
    /// Log offset just past the last entry consumed.
    end_offset: Option<u64>,
    folded: usize,
    xids: BTreeSet<u32>,
    max_lsn: i64,
    max_source_ts_micros: i64,
    /// Snapshot rows of a backfill: committing advances the snapshot
    /// cursor (see [`Backfill`]).
    snapshot: bool,
    /// The initial snapshot's rows, read straight from Postgres: no log
    /// range to record, nor cursor to advance.
    direct: bool,
    /// Columns filled with their default ([`FILL_PROPERTY`]), by field id.
    filled: BTreeSet<i32>,
    /// Table properties the commit removes.
    remove_properties: BTreeSet<String>,
    /// Whether its steps' uploads are recorded as a write in flight
    /// ([`Materializer::unit_writer`]).
    writing: bool,
    /// A v3 table's deletes: per data file its steps deleted rows of —
    /// or looked for them in — its deletion vector to be.
    vectors: BTreeMap<String, PendingVector>,
}

/// Where a row of a v3 table an update or delete replaces was: its file
/// and position there — and, if it was found by reading its file (its key
/// evicted from the index), the row id the file stores for it, if any.
struct Replaced {
    path: String,
    position: u64,
    read: Option<Option<i64>>,
}

/// The deletion vector a unit writes for one data file: the positions of
/// the file's vector as the unit first found it, and those it deleted.
#[derive(Debug)]
struct PendingVector {
    /// The file's vector as the unit first found it, which this one
    /// replaces.
    replaces: Option<DeletionVector>,
    positions: Positions,
    partition_values: Vec<pg2iceberg_core::PartitionLiteral>,
    /// Whether the unit deleted any rows of the file.
    deletes: bool,
}

impl PendingVector {
    fn delete(&mut self, position: u64) {
        self.deletes |= self.positions.insert(position);
    }
}

impl Unit {
    /// Take in `other`'s steps, prepared: of another key range of the same
    /// snapshot ([`Materializer::rejoin_range`]).
    fn absorb(&mut self, other: Unit) {
        debug_assert!(other.buf.is_empty(), "absorbed an unsealed unit");
        self.steps.extend(other.steps);
        self.folded += other.folded;
        self.xids.extend(other.xids);
        self.max_lsn = self.max_lsn.max(other.max_lsn);
        self.max_source_ts_micros = self.max_source_ts_micros.max(other.max_source_ts_micros);
        self.writing |= other.writing;
        for (file, theirs) in other.vectors {
            match self.vectors.get_mut(&file) {
                Some(ours) => {
                    ours.positions.union_with(&theirs.positions);
                    ours.deletes |= theirs.deletes;
                }
                None => {
                    self.vectors.insert(file, theirs);
                }
            }
        }
    }
}

/// `steps` as the snapshots a commit adds: a step that only adds rows
/// joins the one before it, and only one with equality deletes starts a
/// snapshot of its own. An equality delete applies to the rows of lower
/// sequence numbers — a snapshot's — so a step adding rows can take the
/// number of the one before it: the deletes before that one still apply
/// to its rows, those after still don't, and those of that one, of the
/// same number, don't either, as they didn't when it came after. A
/// snapshot for each step instead makes a commit's metadata grow with the
/// square of its steps: each one's manifest list names every manifest
/// before it. Steps without files are dropped.
fn snapshot_steps(steps: Vec<PreparedCommit>) -> Vec<PreparedCommit> {
    let mut snapshots: Vec<PreparedCommit> = Vec::new();
    for step in steps {
        if step.data_files.is_empty() && step.equality_deletes.is_empty() {
            continue;
        }
        match snapshots.last_mut() {
            Some(last) if step.equality_deletes.is_empty() => {
                last.data_files.extend(step.data_files);
            }
            _ => snapshots.push(step),
        }
    }
    snapshots
}

/// Table property prefix marking a column — `pg2iceberg.fill.<field id>`
/// — added with a default Postgres stores for the rows that predate it,
/// which carry no WAL for it: the value, as JSON, to fill into the rows
/// the table held when the column was added. Set with the column, and
/// removed by the commit of the fill, so a crash between the two leaves
/// the fill to do again, and a column is filled once.
const FILL_PROPERTY: &str = "pg2iceberg.fill.";

/// Whether a cut between `last` (end of what's buffered) and `next`
/// (start of the next log entry) falls between transactions. A spilled
/// transaction's chunks are consecutive in the log and share its xid; a
/// replayed duplicate also carries the same xid, so it's kept with the
/// original.
fn is_tx_boundary(last: Option<&MatEvent>, next: Option<&MatEvent>) -> bool {
    match (last.and_then(|e| e.xid), next.and_then(|e| e.xid)) {
        (Some(a), Some(b)) => a != b,
        _ => true,
    }
}

/// Who maintains the materialized tables: compacts them, expires their
/// snapshots, removes their orphan files.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Maintenance {
    /// pg2iceberg: it compacts as it materializes, and `maintain` expires
    /// and cleans up. It's then the tables' only writer.
    #[default]
    Pg2iceberg,
    /// Their catalog, as managed catalogs do (S3 Tables, R2 Data Catalog,
    /// Glue's table optimizers): it commits to the tables itself, as
    /// another engine. pg2iceberg leaves their data files, snapshots and
    /// unreferenced files to it — two compactions race each other, and
    /// only the catalog knows which unreferenced files are its writes in
    /// flight — but retires the delete files its compaction leaves
    /// behind. And it rereads what it knows of the tables every cycle:
    /// the catalog's commits tell no pg2iceberg process.
    Managed,
}

/// A compaction pass over one table, all but its commit
/// ([`Materializer::compaction_job`]): it owns what it needs, so it runs
/// on a task of its own while the materializer goes on.
pub struct CompactionJob<C> {
    catalog: Arc<CachingCatalog<C>>,
    blob_store: Arc<dyn BlobStore>,
    namer: Arc<dyn MaterializerNamer>,
    ident: TableIdent,
    schema: TableSchema,
    pk_cols: Vec<ColumnName>,
    live: LiveRows,
    /// The FileIndex's [`FileIndex::unseen_deaths`] as the pass began.
    unseen_deaths: BTreeMap<String, u64>,
    config: pg2iceberg_iceberg::CompactionConfig,
    /// Where the pass records its outputs, uploaded until it commits, as
    /// a write in flight — as `writer`, by `clock`.
    coord: Arc<dyn Coordinator>,
    writer: &'static str,
    clock: Option<Arc<dyn Clock>>,
}

impl<C: Catalog> CompactionJob<C> {
    pub fn ident(&self) -> &TableIdent {
        &self.ident
    }

    /// Prepare the pass: plan it, rewrite its inputs, upload its outputs —
    /// recorded as a write in flight until it commits
    /// ([`Materializer::commit_compaction_pass`]).
    pub async fn run(self) -> CompactionPass {
        let started_micros = now_micros();
        let since_ms = now_ms(self.clock.as_deref());
        let pass = match self
            .coord
            .begin_write(&self.ident, self.writer, since_ms)
            .await
        {
            Ok(()) => self.prepare().await,
            Err(e) => Err(pg2iceberg_iceberg::CompactError::Catalog(
                pg2iceberg_iceberg::IcebergError::Other(format!(
                    "record the pass as a write in flight: {e}"
                )),
            )),
        };
        // Nothing uploaded to commit: no write in flight.
        if !matches!(pass, Ok(Some(_))) {
            end_write(self.coord.as_ref(), &self.ident, self.writer).await;
        }
        CompactionPass {
            ident: self.ident,
            started_micros,
            seconds: seconds_since(started_micros),
            unseen_deaths: self.unseen_deaths,
            pass,
            writer: self.writer,
        }
    }

    async fn prepare(
        &self,
    ) -> std::result::Result<
        Option<pg2iceberg_iceberg::PreparedPass>,
        pg2iceberg_iceberg::CompactError,
    > {
        let snapshots = self.catalog.snapshots(&self.ident).await?;
        let namer = self.namer.clone();
        pg2iceberg_iceberg::prepare_pass(
            &snapshots,
            self.blob_store.as_ref(),
            move |t, _idx| {
                let n = namer.clone();
                let t = t.clone();
                // Compaction always rewrites whole partitions, so we
                // don't yet thread per-partition compaction outputs into
                // separate dirs. The empty segment groups all compaction
                // outputs under `<table>/compact/`.
                async move { n.next_path(&t, "compact", "").await }
            },
            &self.ident,
            &self.schema,
            &self.pk_cols,
            Some(&self.live),
            &self.config,
        )
        .await
    }
}

/// A [`CompactionJob`]'s pass, for [`Materializer::commit_compaction_pass`].
pub struct CompactionPass {
    ident: TableIdent,
    started_micros: i64,
    seconds: f64,
    unseen_deaths: BTreeMap<String, u64>,
    pass: std::result::Result<
        Option<pg2iceberg_iceberg::PreparedPass>,
        pg2iceberg_iceberg::CompactError,
    >,
    /// The write in flight its outputs are, if it uploaded any.
    writer: &'static str,
}

impl CompactionPass {
    pub fn ident(&self) -> &TableIdent {
        &self.ident
    }
}

pub struct Materializer<C: Catalog> {
    coord: Arc<dyn Coordinator>,
    blob_store: Arc<dyn BlobStore>,
    /// Every read and write of the tables' Iceberg metadata goes through
    /// it: see [`CachingCatalog`].
    catalog: Arc<CachingCatalog<C>>,
    namer: Arc<dyn MaterializerNamer>,
    tables: BTreeMap<TableIdent, TableEntry>,
    group: String,
    /// Most change events folded into one snapshot step — the bound on
    /// what a cycle holds in memory, however large a transaction is.
    batch_rows: usize,
    /// Change events a cycle reads before it stops between commits (it
    /// always finishes the transaction it's in). Lets one cycle catch up
    /// through many steps instead of one batch per tick.
    cycle_rows: usize,
    /// Whether the last cycle stopped at `cycle_rows` with log left to
    /// read ([`Self::backlogged`]).
    backlogged: bool,
    metrics: Arc<dyn Metrics>,
    /// Optional meta-marker table state. When `Some`, every
    /// successful `cycle_table` queries pending markers from the
    /// coord and emits `(uuid, table_name, snapshot_id)` rows to
    /// this table — that's what gives blue-green replicas WAL-aligned
    /// snapshot pointers for `iceberg-diff` to compare.
    meta_marker: Option<MetaMarkerWriter>,
    /// Optional control-plane meta tables (commits / checkpoints /
    /// compactions / maintenance). Enabled via
    /// [`Self::enable_meta_recording`]. When set, each user-table
    /// commit / compaction / expiry / orphan-cleanup auto-buffers a
    /// row and `flush_meta` (called at end of each cycle) commits
    /// the buffered rows to Iceberg.
    meta_recorder: Option<MetaRecorder>,
    /// Distributed-materializer mode toggle. When `Some`, each
    /// `cycle()` invocation:
    ///   1. Refreshes this worker's heartbeat via
    ///      `Coordinator::register_consumer`.
    ///   2. Reads the active-worker list and deterministically
    ///      round-robins tables across them (sorted tables, sorted
    ///      workers, `table[i]` → `workers[i % N]`).
    ///   3. Skips `cycle_table` for tables not assigned to this
    ///      worker.
    ///
    /// When `None`, every registered table runs every cycle —
    /// the single-process default. The `consumer_ttl` field
    /// controls how long a missed heartbeat survives before the
    /// worker drops out of the active list.
    distributed: Option<DistributedMode>,
    maintenance: Maintenance,
    /// Most tables a cycle applies at once ([`Self::with_table_concurrency`]).
    table_concurrency: usize,
    /// Most bytes a table's FileIndex holds ([`Self::with_pk_index_memory`]);
    /// `None`: every key.
    pk_index_memory: Option<usize>,
    /// What times the writes in flight ([`Self::set_clock`]); `None`: the
    /// system's clock.
    clock: Option<Arc<dyn Clock>>,
    /// The writer its compaction passes record ([`writers`]).
    compaction_writer: &'static str,
    /// What its commits and its deletes of staged files wait for
    /// ([`Self::set_standby`]).
    standby: Arc<dyn Standby>,
}

/// Distributed-mode parameters. Built by
/// [`Materializer::enable_distributed_mode`].
#[derive(Clone)]
struct DistributedMode {
    worker_id: pg2iceberg_core::WorkerId,
    consumer_ttl: std::time::Duration,
    /// Cached previous assignment so we can log rebalance deltas
    /// (added/removed tables) when the active worker set changes.
    last_assigned: Option<std::collections::BTreeSet<TableIdent>>,
}

struct MetaMarkerWriter {
    schema: TableSchema,
    writer: TableWriter,
    /// Empty FileIndex used for meta-marker writes. The meta-marker
    /// table is append-only from this materializer's perspective —
    /// we never rewrite it, just insert. (Merge-on-read on the
    /// reader side handles dedup if a marker is re-emitted across a
    /// crash.)
    file_index: FileIndex,
}

/// One control-plane meta table's writer + buffered rows. Flush
/// converts buffered rows into a single Iceberg snapshot (one
/// `commit_snapshot` call per non-empty buffer per `flush_meta()`
/// invocation). Append-only — no equality deletes, no FileIndex
/// updates needed; downstream consumers expect monotonic snapshot
/// history over the meta tables.
struct MetaTableState {
    schema: TableSchema,
    writer: TableWriter,
    file_index: FileIndex,
    pending: Vec<MaterializedRow>,
}

impl MetaTableState {
    fn new(schema: TableSchema) -> Self {
        let writer = TableWriter::new(schema.clone());
        Self {
            schema,
            writer,
            file_index: FileIndex::new(),
            pending: Vec::new(),
        }
    }
}

/// Holds writers for the four control-plane meta tables (commits,
/// checkpoints, compactions, maintenance). The `markers` table is
/// handled separately by [`MetaMarkerWriter`] because its rows come
/// from coordinator state rather than materializer outcomes.
///
/// Rows are buffered and flushed in batches via
/// [`Materializer::flush_meta`]. The materializer auto-flushes at
/// the end of each `cycle_table` / `compact_table` / `expire_cycle`
/// / `cleanup_orphans_cycle` so the meta tables stay caught up
/// without explicit caller orchestration.
///
/// A failure inside `flush_meta` does **not** roll back already-
/// committed data snapshots — meta is best-effort observability,
/// not part of the durability contract. We log the failure and
/// drop the buffer so a poison-pill row doesn't pin every later
/// flush.
struct MetaRecorder {
    commits: MetaTableState,
    checkpoints: MetaTableState,
    compactions: MetaTableState,
    maintenance: MetaTableState,
    /// Set on every recorded row's `worker_id` field if the per-stat
    /// caller leaves it blank. Empty here means "not in distributed
    /// mode" and stays NULL in the resulting parquet.
    worker_id: String,
}

impl<C: Catalog> Materializer<C> {
    pub fn new(
        coord: Arc<dyn Coordinator>,
        blob_store: Arc<dyn BlobStore>,
        catalog: Arc<C>,
        namer: Arc<dyn MaterializerNamer>,
        group: impl Into<String>,
        batch_rows: usize,
    ) -> Self {
        Self::with_metrics(
            coord,
            blob_store,
            catalog,
            namer,
            group,
            batch_rows,
            Arc::new(NoopMetrics),
        )
    }

    pub fn with_metrics(
        coord: Arc<dyn Coordinator>,
        blob_store: Arc<dyn BlobStore>,
        catalog: Arc<C>,
        namer: Arc<dyn MaterializerNamer>,
        group: impl Into<String>,
        batch_rows: usize,
        metrics: Arc<dyn Metrics>,
    ) -> Self {
        assert!(batch_rows > 0);
        Self {
            catalog: Arc::new(CachingCatalog::new(catalog, coord.clone())),
            coord,
            blob_store,
            namer,
            tables: BTreeMap::new(),
            group: group.into(),
            batch_rows,
            cycle_rows: batch_rows.saturating_mul(DEFAULT_STEPS_PER_CYCLE),
            backlogged: false,
            metrics,
            meta_marker: None,
            meta_recorder: None,
            distributed: None,
            maintenance: Maintenance::default(),
            table_concurrency: DEFAULT_TABLE_CONCURRENCY,
            pk_index_memory: None,
            clock: None,
            compaction_writer: writers::COMPACTION,
            standby: Arc::new(NoStandby),
        }
    }

    /// Commit to Iceberg, and delete staged files the coordinator's log no
    /// longer holds, only once `standby` has every coordinator write made
    /// before (see [`crate::standby`]): a failover to it then can't leave
    /// the coordinator behind them.
    pub fn set_standby(&mut self, standby: Arc<dyn Standby>) {
        self.catalog.set_standby(standby.clone());
        self.standby = standby;
    }

    /// Enable blue-green meta-marker emission. After every successful
    /// `cycle_table`, the materializer queries pending markers up
    /// to that cycle's max LSN and writes
    /// `(uuid, table_name, snapshot_id)` rows to the meta-marker
    /// Iceberg table. Caller must have already created the
    /// meta-marker table in the catalog (e.g. via
    /// `catalog.create_table(&schema)`).
    pub async fn enable_meta_markers(&mut self, schema: TableSchema) -> Result<()> {
        self.catalog
            .ensure_namespace(&schema.ident.namespace)
            .await?;
        if self.catalog.load_table(&schema.ident).await?.is_none() {
            self.catalog.create_table(&schema).await?;
        }
        // Same blob-store hook as `register_table` — for vended-creds
        // mode, the marker table needs its own per-table credentials.
        self.blob_store
            .register_table(&schema.ident)
            .await
            .map_err(|e| MaterializerError::Catalog(IcebergError::Other(e.to_string())))?;
        let writer = TableWriter::new(schema.clone());
        self.meta_marker = Some(MetaMarkerWriter {
            schema,
            writer,
            file_index: FileIndex::new(),
        });
        Ok(())
    }

    /// Enable control-plane meta-table recording. Creates the four
    /// meta tables (`<meta_namespace>.{commits, checkpoints,
    /// compactions, maintenance}`) in the catalog if they don't
    /// already exist, then attaches a [`MetaRecorder`] that buffers
    /// row data on every user-table commit / compaction / maintenance
    /// op. Buffered rows are committed to their respective Iceberg
    /// table on each cycle's tail call to [`Self::flush_meta`].
    ///
    /// Idempotent — safe to call repeatedly with the same
    /// `meta_namespace`. The materializer no-ops if a table
    /// already exists in the catalog with the matching schema; an
    /// existing table with a *different* schema (e.g. an old
    /// version pre-dating a column add) returns the catalog's error
    /// because we don't auto-evolve the meta schema yet.
    ///
    /// `worker_id` is stamped on every recorded row's
    /// `worker_id` column when the per-stat caller leaves it
    /// blank. Pass an empty string when not running in
    /// distributed/horizontal mode.
    pub async fn enable_meta_recording(
        &mut self,
        meta_namespace: &str,
        worker_id: impl Into<String>,
    ) -> Result<()> {
        let ns = pg2iceberg_core::Namespace(vec![meta_namespace.to_string()]);
        self.catalog.ensure_namespace(&ns).await?;

        let commits_schema = meta_schema::meta_commits_schema(meta_namespace);
        let checkpoints_schema = meta_schema::meta_checkpoints_schema(meta_namespace);
        let compactions_schema = meta_schema::meta_compactions_schema(meta_namespace);
        let maintenance_schema = meta_schema::meta_maintenance_schema(meta_namespace);

        for s in [
            &commits_schema,
            &checkpoints_schema,
            &compactions_schema,
            &maintenance_schema,
        ] {
            if self.catalog.load_table(&s.ident).await?.is_none() {
                self.catalog.create_table(s).await?;
            }
            // Vended-creds blob: register the meta tables too — they
            // each get their own STS-vended creds. Static-creds blob
            // ignores.
            self.blob_store
                .register_table(&s.ident)
                .await
                .map_err(|e| MaterializerError::Catalog(IcebergError::Other(e.to_string())))?;
        }

        self.meta_recorder = Some(MetaRecorder {
            commits: MetaTableState::new(commits_schema),
            checkpoints: MetaTableState::new(checkpoints_schema),
            compactions: MetaTableState::new(compactions_schema),
            maintenance: MetaTableState::new(maintenance_schema),
            worker_id: worker_id.into(),
        });
        Ok(())
    }

    /// Buffer a `<meta_ns>.commits` row. No-op when meta recording is
    /// disabled. Worker id is filled in from the recorder's default
    /// when the stat's worker_id is empty.
    pub fn record_flush(&mut self, mut stats: FlushStats) {
        let mr = match self.meta_recorder.as_mut() {
            Some(r) => r,
            None => return,
        };
        if stats.worker_id.is_empty() {
            stats.worker_id = mr.worker_id.clone();
        }
        mr.commits.pending.push(MaterializedRow {
            op: Op::Insert,
            row: stats.to_row(),
            unchanged_cols: Vec::new(),
            unchanged_from: None,
        });
    }

    /// Buffer a `<meta_ns>.checkpoints` row.
    pub fn record_checkpoint(&mut self, mut stats: CheckpointStats) {
        let mr = match self.meta_recorder.as_mut() {
            Some(r) => r,
            None => return,
        };
        if stats.worker_id.is_empty() {
            stats.worker_id = mr.worker_id.clone();
        }
        mr.checkpoints.pending.push(MaterializedRow {
            op: Op::Insert,
            row: stats.to_row(),
            unchanged_cols: Vec::new(),
            unchanged_from: None,
        });
    }

    /// Buffer a `<meta_ns>.compactions` row.
    pub fn record_compaction(&mut self, mut stats: CompactionStats) {
        let mr = match self.meta_recorder.as_mut() {
            Some(r) => r,
            None => return,
        };
        if stats.worker_id.is_empty() {
            stats.worker_id = mr.worker_id.clone();
        }
        mr.compactions.pending.push(MaterializedRow {
            op: Op::Insert,
            row: stats.to_row(),
            unchanged_cols: Vec::new(),
            unchanged_from: None,
        });
    }

    /// Buffer a `<meta_ns>.maintenance` row.
    pub fn record_maintenance(&mut self, mut stats: MaintenanceStats) {
        let mr = match self.meta_recorder.as_mut() {
            Some(r) => r,
            None => return,
        };
        if stats.worker_id.is_empty() {
            stats.worker_id = mr.worker_id.clone();
        }
        mr.maintenance.pending.push(MaterializedRow {
            op: Op::Insert,
            row: stats.to_row(),
            unchanged_cols: Vec::new(),
            unchanged_from: None,
        });
    }

    /// Drain every meta-table buffer and commit one Iceberg snapshot
    /// per non-empty buffer. Called automatically at the tail of
    /// each `cycle_table` / `compact_table` / `expire_cycle` /
    /// `cleanup_orphans_cycle`, and exposed publicly so external
    /// drivers (snapshot-only mode, custom one-shots) can flush
    /// after their own record_* calls.
    ///
    /// Errors are returned but do **not** roll back already-committed
    /// data snapshots — meta is observability-only. The caller
    /// typically logs and continues; a transient catalog blip
    /// shouldn't take down the data path.
    pub async fn flush_meta(&mut self) -> Result<()> {
        // Flush each meta table independently. Splitting the
        // borrows by-table lets us hold a single &mut to one buffer
        // at a time without juggling a self-referencing struct.
        let mut tables: Vec<&mut MetaTableState> = match self.meta_recorder.as_mut() {
            Some(r) => vec![
                &mut r.commits,
                &mut r.checkpoints,
                &mut r.compactions,
                &mut r.maintenance,
            ],
            None => return Ok(()),
        };
        for state in tables.iter_mut() {
            if state.pending.is_empty() {
                continue;
            }
            let rows = std::mem::take(&mut state.pending);
            let prepared = state.writer.prepare(&rows, &state.file_index)?;
            let mut data_files: Vec<DataFile> = Vec::with_capacity(prepared.data.len());
            for chunk in prepared.data {
                // Meta tables are partitioned by `day(ts)` per
                // `pg2iceberg-iceberg::meta`; render the partition
                // segment so files land under the right directory.
                let segment =
                    render_partition_segment(&state.schema.partition_spec, &chunk.partition_values);
                let path = self
                    .namer
                    .next_path(&state.schema.ident, "meta", &segment)
                    .await;
                let byte_size = chunk.chunk.bytes.len() as u64;
                self.blob_store
                    .put(&path, Bytes::clone(&chunk.chunk.bytes))
                    .await?;
                data_files.push(DataFile {
                    path,
                    record_count: chunk.chunk.record_count,
                    byte_size,
                    equality_field_ids: vec![],
                    partition_values: chunk.partition_values,
                    sequence_number: None,
                    first_row_id: None,
                });
            }
            self.catalog
                .commit_snapshot(PreparedCommit {
                    ident: state.schema.ident.clone(),
                    data_files,
                    equality_deletes: Vec::new(),
                    deletion_vectors: Vec::new(),
                    removed_deletion_vectors: Vec::new(),
                })
                .await?;
        }
        Ok(())
    }

    /// Register a materialized table. Creates the catalog table if missing,
    /// ensures the coord cursor exists, and rebuilds the FileIndex from
    /// catalog snapshot history so a restarted process correctly handles
    /// re-inserts of PKs committed by the prior process. For a fresh
    /// catalog this is a no-op.
    pub async fn register_table(&mut self, schema: TableSchema) -> Result<()> {
        let ident = schema.ident.clone();
        self.catalog.ensure_namespace(&ident.namespace).await?;
        // An existing table keeps its Iceberg schema — the columns and
        // field ids the stream has evolved it to. `schema`'s columns come
        // from discovery, which numbers them by position: after a column
        // is dropped, the ones behind it would take others' field ids and
        // land under the wrong Iceberg column. Nor does discovery's view
        // of the source's *current* columns apply yet: the stream may
        // still replay transactions from before a change. Its Relation
        // messages, staged in the log, evolve the schema in order.
        let (schema, format_version) = match self.catalog.load_table(&ident).await? {
            None => {
                let meta = self.catalog.create_table(&schema).await?;
                (schema, meta.format_version)
            }
            Some(meta) => (
                TableSchema {
                    columns: meta.schema.columns,
                    ..schema
                },
                meta.format_version,
            ),
        };
        // Notify the blob store that the table now exists in the
        // catalog. Static-creds backends ignore this; the
        // vended-credentials router uses it to load per-table STS
        // creds and add an entry to its lookup table on the fly.
        // Idempotent — safe to call repeatedly. Errors propagate as
        // catalog errors so a vended-creds misconfig surfaces here
        // (the same place catalog/coord errors do) instead of deeper
        // in the put path.
        self.blob_store
            .register_table(&ident)
            .await
            .map_err(|e| MaterializerError::Catalog(IcebergError::Other(e.to_string())))?;
        self.coord.ensure_cursor(&self.group, &ident).await?;

        let pk_cols: Vec<ColumnName> = schema
            .primary_key_columns()
            .map(|c| ColumnName(c.name.clone()))
            .collect();
        let writer = TableWriter::new(schema.clone());

        let mut file_index = match self.pk_index_memory {
            Some(bytes) => FileIndex::with_memory(bytes),
            None => FileIndex::new(),
        };
        let index_at = catch_up_from_catalog(
            &mut file_index,
            None,
            self.catalog.as_ref(),
            self.blob_store.as_ref(),
            &ident,
            &schema,
            &pk_cols,
        )
        .await
        .map_err(|e| MaterializerError::Catalog(IcebergError::Other(e.to_string())))?;

        self.tables.insert(
            ident,
            TableEntry {
                schema,
                format_version,
                pk_cols,
                file_index,
                index_at,
                writer,
                gated_until_snapshot: false,
                backfill: Backfill::Unknown,
                snapshot: None,
                cursor: -1,
                log_start: -1,
            },
        );
        Ok(())
    }

    /// Variant of [`Self::register_table`] for the mid-stream-add
    /// path: registers the table the same way, but marks it
    /// `gated_until_snapshot = true` so [`Self::cycle`] won't apply
    /// any of its CDC events to Iceberg until a backfill snapshot
    /// task calls [`Self::mark_snapshot_complete`].
    ///
    /// Used by `pg2iceberg_validate::run_logical_lifecycle` when it
    /// detects a configured table whose `coord.table_state` is not
    /// yet `snapshot_complete = true`. The lifecycle then spawns a
    /// background snapshot task; while that task runs, CDC events
    /// for this table land in `log_index` but stay un-materialized.
    /// Once the task finishes its final per-table flush and stamps
    /// the coord row, it calls `mark_snapshot_complete` to ungate
    /// materialization.
    pub async fn register_table_pending(&mut self, schema: TableSchema) -> Result<()> {
        self.register_table(schema.clone()).await?;
        // Its snapshot rows are to be applied ahead of its changes; this
        // cursor records that, durably, and tracks their progress.
        self.coord
            .ensure_cursor(&self.snapshot_group(), &schema.ident)
            .await?;
        if let Some(entry) = self.tables.get_mut(&schema.ident) {
            entry.gated_until_snapshot = true;
        }
        Ok(())
    }

    /// Lift the gate set by [`Self::register_table_pending`]. Called
    /// by the background snapshot task once the table's
    /// `coord.tables` row is stamped with `snapshot_complete = true`
    /// so the next `cycle()` picks the table up. No-op if the table
    /// wasn't gated (idempotent).
    pub fn mark_snapshot_complete(&mut self, ident: &TableIdent) {
        if let Some(entry) = self.tables.get_mut(ident) {
            entry.gated_until_snapshot = false;
        }
    }

    /// Apply a staged relation event: bring the table's Iceberg schema
    /// in line with the source columns it carries ([`reconcile_columns`]),
    /// and rebuild the in-memory `TableEntry::schema` and `TableWriter`
    /// from the result, so the rows after it encode with the new shape.
    ///
    /// - **AddColumn** for a new name, with a fresh field id.
    /// - **DropColumn** (soft) for a non-PK column the source lacks: it
    ///   stays, nullable, so older data files keep resolving.
    /// - **PromoteColumnType** for a legal Iceberg promotion (int→long,
    ///   float→double, decimal precision increase). Illegal type
    ///   changes (e.g. long→int, text→int) are rejected with
    ///   `MaterializerError::Catalog` so the table fails loudly rather
    ///   than silently truncate or coerce downstream readers.
    /// - **RenameColumn + AddColumn** for a column the source dropped
    ///   and re-added: Postgres gives it no values, so it's a new
    ///   column, and the dropped one keeps its values under another
    ///   name.
    ///
    /// - A column added with a default Postgres stores for the rows that
    ///   predate it is filled into the rows the table holds
    ///   ([`FILL_PROPERTY`]): they carry no WAL for it.
    ///
    /// Reconciles against the catalog's schema, not the in-memory one:
    /// the event may already have been applied — before a crash, whose
    /// retry re-reads it, or by another worker — and applying it again
    /// is then a no-op.
    async fn apply_columns(
        &mut self,
        ident: &TableIdent,
        unit: &mut Unit,
        at: &MatEvent,
        relation: &relation_event::Relation,
    ) -> Result<()> {
        let meta = self
            .catalog
            .load_table(ident)
            .await?
            .ok_or_else(|| MaterializerError::UnknownTable(ident.clone()))?;
        let changes = reconcile_columns(&meta.schema, &relation.columns)
            .map_err(MaterializerError::Catalog)?;
        let meta = if changes.is_empty() {
            meta
        } else {
            let marks = self.fill_marks(ident, &meta.schema, &changes, &relation.defaults)?;
            self.catalog.evolve_schema(ident, changes, marks).await?
        };
        let entry = self
            .tables
            .get_mut(ident)
            .ok_or_else(|| MaterializerError::UnknownTable(ident.clone()))?;
        entry.schema.columns = meta.schema.columns.clone();
        entry.writer = TableWriter::new(entry.schema.clone());
        self.fill_marked(ident, unit, at, &meta).await
    }

    /// The [`FILL_PROPERTY`] marks for the columns `changes` add to
    /// `schema` with a default Postgres stores, if the table holds rows to
    /// fill. An added column whose value Postgres no longer has is
    /// reported instead — a volatile default (which gave each row its
    /// own), or a table rewrite, drop or rename since the column was added
    /// — as those rows keep NULL for it.
    fn fill_marks(
        &self,
        ident: &TableIdent,
        schema: &TableSchema,
        changes: &[SchemaChange],
        defaults: &relation_event::Defaults,
    ) -> Result<BTreeMap<String, String>> {
        let mut marks = BTreeMap::new();
        let entry = self.tables.get(ident).expect("checked by caller");
        if !entry.file_index.holds_rows() {
            return Ok(marks);
        }
        let mut evolved = schema.clone();
        apply_schema_changes(&mut evolved, changes).map_err(MaterializerError::Catalog)?;
        let added = evolved
            .columns
            .iter()
            .filter(|c| !schema.columns.iter().any(|old| old.field_id == c.field_id));
        for col in added {
            let reason = match defaults.get(&col.name) {
                None => continue,
                Some(relation_event::DefaultValue::Stored(value)) => {
                    match relation_event::value_to_json(value) {
                        Some(json) => {
                            marks.insert(format!("{FILL_PROPERTY}{}", col.field_id), json);
                            continue;
                        }
                        None => "not_stored",
                    }
                }
                Some(relation_event::DefaultValue::NotStored) => "not_stored",
                Some(relation_event::DefaultValue::ColumnGone) => "column_gone",
            };
            if reason == "column_gone" {
                tracing::warn!(
                    table = %ident,
                    column = %col.name,
                    "column dropped or renamed in Postgres before pg2iceberg read its default: \
                     if it had one, the rows already in Iceberg keep NULL for it"
                );
            } else {
                tracing::warn!(
                    table = %ident,
                    column = %col.name,
                    "column added with a default Postgres doesn't store for existing rows \
                     (a volatile default, or the table was rewritten since): the rows \
                     already in Iceberg keep NULL for it"
                );
            }
            let unfilled = labels([
                ("table", &ident.to_string()),
                ("column", &col.name),
                ("reason", reason),
            ]);
            self.metrics
                .counter(names::UNFILLED_COLUMN_DEFAULTS, &unfilled, 1);
        }
        Ok(marks)
    }

    /// Fill in each column marked for it ([`FILL_PROPERTY`]), unless
    /// `unit` did already: the rows the table holds are staged again, with
    /// the column set, as updates after the rows before `at`. The unit's
    /// commit removes the marks. A mark on a column dropped since has
    /// nothing to fill.
    async fn fill_marked(
        &mut self,
        ident: &TableIdent,
        unit: &mut Unit,
        at: &MatEvent,
        meta: &TableMetadata,
    ) -> Result<()> {
        for (key, json) in &meta.properties {
            let Some(field_id) = key
                .strip_prefix(FILL_PROPERTY)
                .and_then(|id| id.parse::<i32>().ok())
            else {
                continue;
            };
            if unit.filled.contains(&field_id) {
                continue;
            }
            let col = meta.schema.columns.iter().find(|c| c.field_id == field_id);
            if let Some(col) = col.filter(|c| !is_dropped_column(c)) {
                let value = relation_event::value_from_json(json).ok_or_else(|| {
                    MaterializerError::Catalog(IcebergError::Other(format!(
                        "{ident}: malformed table property {key}: {json}"
                    )))
                })?;
                self.fill_column(ident, unit, at, ColumnName(col.name.clone()), value)
                    .await?;
                unit.filled.insert(field_id);
            }
            unit.remove_properties.insert(key.clone());
        }
        Ok(())
    }

    /// Stage every row the table holds again, with `column` set to
    /// `value`, as updates after the rows before `at` — in steps of at most
    /// `batch_rows`, like any transaction, and decoding as many at a time.
    async fn fill_column(
        &mut self,
        ident: &TableIdent,
        unit: &mut Unit,
        at: &MatEvent,
        column: ColumnName,
        value: PgValue,
    ) -> Result<()> {
        let entry = self.tables.get(ident).expect("checked by caller");
        let files: Vec<String> = entry
            .file_index
            .live_files()
            .into_iter()
            .map(str::to_string)
            .collect();
        let (schema, pk_cols) = (entry.schema.clone(), entry.pk_cols.clone());
        // Whether an evicted file's row is live, the index can't tell:
        // the table's deletes can.
        let deletes = match entry.file_index.evicted_files().is_empty() {
            true => None,
            false => {
                let snapshots = self.catalog.snapshots(ident).await?;
                let deletes =
                    Deletes::read(&snapshots, self.blob_store.as_ref(), &schema, &pk_cols)
                        .await
                        .map_err(|e| MaterializerError::Compact(e.to_string()))?;
                Some(deletes)
            }
        };
        for path in files {
            let bytes = self.blob_store.get(&path).await?;
            let mut position: u64 = 0;
            for batch in RowBatches::new(bytes, &schema.columns, self.batch_rows.max(1))? {
                for mut row in batch? {
                    let row_at = position;
                    position += 1;
                    // A row deleted or updated since lives elsewhere, or
                    // nowhere.
                    let index = &self
                        .tables
                        .get(ident)
                        .expect("checked by caller")
                        .file_index;
                    let key = PkKey::from_row(&row, &pk_cols);
                    let live = match index.locate(&key) {
                        Some(holding) => holding == (path.as_str(), row_at as u32),
                        None => {
                            index.is_evicted(&path)
                                && deletes
                                    .as_ref()
                                    .is_some_and(|d| !d.hides(&path, row_at, &key))
                                // Nor deleted by this unit's steps so far.
                                && !unit
                                    .vectors
                                    .get(&path)
                                    .is_some_and(|v| v.positions.contains(row_at))
                        }
                    };
                    if !live {
                        continue;
                    }
                    row.insert(column.clone(), value.clone());
                    unit.buf.push(MatEvent {
                        op: Op::Update,
                        lsn: at.lsn,
                        commit_ts: at.commit_ts,
                        xid: at.xid,
                        unchanged_cols: Vec::new(),
                        row,
                        moved_from: None,
                    });
                    if unit.buf.len() >= self.batch_rows {
                        self.prepare_step(ident, unit).await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// The `mat_cursor` group of a backfill's snapshot rows (see
    /// [`Backfill`]).
    fn snapshot_group(&self) -> String {
        format!("{}#snapshot", self.group)
    }

    /// The `mat_cursor` group recording, for each table, the LSN of its
    /// earliest snapshot ([`Self::first_snapshot_lsn`]) — an LSN, not a log
    /// offset: of the initial snapshot applied straight to it
    /// ([`Self::apply_snapshot_chunk`]), as it begins, or else of a
    /// backfill's first staged row, once found. The backfill that resumes
    /// a snapshot that failed, or never got marked complete, applies the
    /// changes since: rows the snapshot committed may predate them.
    fn snapshot_lsn_group(&self) -> String {
        format!("{}{SNAPSHOT_LSN_SUFFIX}", self.group)
    }

    /// The `mat_cursor` group `unit` advances.
    fn unit_group(&self, unit: &Unit) -> String {
        if unit.snapshot {
            self.snapshot_group()
        } else {
            self.group.clone()
        }
    }

    /// The table's [`Backfill`], looked up once.
    async fn backfill(&mut self, ident: &TableIdent) -> Result<Backfill> {
        let known = self.tables.get(ident).map(|e| e.backfill);
        if let Some(b) = known.filter(|b| *b != Backfill::Unknown) {
            return Ok(b);
        }
        let backfill = match self.coord.get_cursor(&self.snapshot_group(), ident).await? {
            None => Backfill::Absent,
            Some(SNAPSHOT_APPLIED) => Backfill::Applied {
                since: self.first_snapshot_lsn(ident).await?,
            },
            Some(at) => Backfill::Applying(at),
        };
        if let Some(entry) = self.tables.get_mut(ident) {
            entry.backfill = backfill;
        }
        Ok(backfill)
    }

    /// The LSN of the table's earliest snapshot: of an initial snapshot
    /// applied straight to it, if one began, which predates any backfill;
    /// otherwise of its first staged snapshot row, since backfill runs
    /// stage in order.
    async fn first_snapshot_lsn(&self, ident: &TableIdent) -> Result<Option<Lsn>> {
        let direct = self
            .coord
            .get_cursor(&self.snapshot_lsn_group(), ident)
            .await?
            .filter(|lsn| *lsn >= 0);
        if let Some(lsn) = direct {
            return Ok(Some(Lsn(lsn as u64)));
        }
        let Some(lsn) = self.first_staged_snapshot_lsn(ident).await? else {
            return Ok(None);
        };
        // Recorded: the log is truncated as it's applied, and this row with it.
        let group = self.snapshot_lsn_group();
        self.coord.ensure_cursor(&group, ident).await?;
        self.coord.set_cursor(&group, ident, lsn.0 as i64).await?;
        Ok(Some(lsn))
    }

    /// The LSN of the table's first staged snapshot row, if its log holds
    /// one.
    async fn first_staged_snapshot_lsn(&self, ident: &TableIdent) -> Result<Option<Lsn>> {
        let mut after = 0;
        loop {
            let entries = self.coord.read_log(ident, after, LOG_PAGE_ENTRIES).await?;
            if entries.is_empty() {
                return Ok(None);
            }
            for e in entries {
                let bytes = self.blob_store.get(&e.s3_path).await?;
                let first = decode_chunk(&bytes)?
                    .into_iter()
                    .find(|evt| is_snapshot_xid(evt.xid));
                if let Some(evt) = first {
                    return Ok(Some(evt.lsn));
                }
                after = e.end_offset;
            }
        }
    }

    /// Apply a backfill's snapshot rows ahead of the table's changes: read
    /// the log on from `from`, folding only snapshot rows, to its end —
    /// the backfill is complete, so no more come. They're folded in
    /// bounded steps, like a large transaction, and committed together:
    /// the table goes from empty to its snapshot at once, never shown
    /// half loaded. A crash before the commit re-applies them, which
    /// changes nothing.
    async fn apply_snapshot_rows(&mut self, ident: &TableIdent, from: i64) -> Result<usize> {
        let folded = match self.fold_snapshot_rows(ident, from).await {
            // Their commit landed; marking them applied didn't happen.
            Err(MaterializerError::AlreadyApplied { .. }) => 0,
            result => result?,
        };
        let since = self.first_snapshot_lsn(ident).await?;
        self.coord
            .set_cursor(&self.snapshot_group(), ident, SNAPSHOT_APPLIED)
            .await?;
        if let Some(entry) = self.tables.get_mut(ident) {
            entry.backfill = Backfill::Applied { since };
        }
        Ok(folded)
    }

    async fn fold_snapshot_rows(&mut self, ident: &TableIdent, from: i64) -> Result<usize> {
        let mut unit = Unit {
            snapshot: true,
            ..Unit::default()
        };
        let group = self.snapshot_group();
        let mut log = self.staged_log(ident, from.max(0) as u64);
        let mut first = true;
        while let Some((e, bytes)) = log.next().await? {
            if std::mem::take(&mut first) && !self.log_continues(ident, &group, from, &e).await? {
                return Ok(0);
            }
            let rows: Vec<MatEvent> = decode_chunk(&bytes)?
                .into_iter()
                .filter(|evt| is_snapshot_xid(evt.xid))
                .collect();
            if unit.start_offset.is_none() {
                log.alongside(self.begin_unit(ident, &mut unit, e.start_offset))
                    .await?;
            }
            if !unit.buf.is_empty() && unit.buf.len() + rows.len() > self.batch_rows {
                log.alongside(self.prepare_step(ident, &mut unit)).await?;
            }
            unit.buf.extend(rows);
            unit.end_offset = Some(e.end_offset);
        }
        drop(log);
        self.commit_unit(ident, &mut unit).await
    }

    /// Buffer a log entry's events into `unit`, applying its relation
    /// events in place: rows before one are staged under the old schema
    /// first.
    async fn buffer_entry(
        &mut self,
        ident: &TableIdent,
        unit: &mut Unit,
        events: Vec<MatEvent>,
    ) -> Result<()> {
        let backfill = self.tables.get(ident).map(|e| e.backfill);
        for evt in events {
            if let Some(Backfill::Applied { since }) = backfill {
                // Snapshot rows went first; and a change the snapshot
                // already reflects would turn its row back.
                let reflected =
                    evt.op != Op::Relation && since.is_some_and(|since| evt.lsn < since);
                if is_snapshot_xid(evt.xid) || reflected {
                    continue;
                }
            }
            if evt.op != Op::Relation {
                unit.buf.push(evt);
                continue;
            }
            if !unit.buf.is_empty() {
                self.prepare_step(ident, unit).await?;
            }
            let relation = relation_event::decode(&evt.row).ok_or_else(|| {
                MaterializerError::Blob(StreamError::Decode(format!(
                    "malformed relation event for {ident}: {:?}",
                    evt.row
                )))
            })?;
            self.apply_columns(ident, unit, &evt, &relation).await?;
        }
        Ok(())
    }

    /// Apply `rows`, a chunk of `ident`'s initial snapshot read at `lsn`,
    /// straight from Postgres rather than through the staged log: should
    /// it fail, Postgres serves them again. They're folded and uploaded
    /// in steps of at least `batch_rows`, and committed by
    /// [`Self::commit_snapshot`] together, as one update: the table goes
    /// from empty to its snapshot, never shown half loaded. Before the
    /// first, `lsn` is recorded ([`Self::snapshot_lsn_group`]).
    pub async fn apply_snapshot_chunk(
        &mut self,
        ident: &TableIdent,
        xid: u32,
        lsn: Lsn,
        rows: Vec<Row>,
    ) -> Result<()> {
        let entry = self
            .tables
            .get_mut(ident)
            .ok_or_else(|| MaterializerError::UnknownTable(ident.clone()))?;
        let mut unit = match entry.snapshot.take() {
            Some(unit) => unit,
            None => {
                self.begin_snapshot(ident, lsn).await?;
                Unit {
                    direct: true,
                    ..Unit::default()
                }
            }
        };
        unit.buf.extend(rows.into_iter().map(|row| MatEvent {
            op: Op::Insert,
            lsn,
            commit_ts: Timestamp(0),
            xid: Some(xid),
            unchanged_cols: vec![],
            row,
            moved_from: None,
        }));
        let step = if unit.buf.len() >= self.batch_rows {
            self.prepare_step(ident, &mut unit).await
        } else {
            Ok(())
        };
        // Kept to commit, or to abandon.
        if let Some(entry) = self.tables.get_mut(ident) {
            entry.snapshot = Some(unit);
        }
        step
    }

    /// Before `ident`'s snapshot is applied: record its LSN — the first's,
    /// should a failed one have recorded it already, since its rows may
    /// be committed — and catch the FileIndex up with the table.
    async fn begin_snapshot(&mut self, ident: &TableIdent, lsn: Lsn) -> Result<()> {
        let group = self.snapshot_lsn_group();
        self.coord.ensure_cursor(&group, ident).await?;
        let recorded = self.coord.get_cursor(&group, ident).await?;
        if recorded.is_none_or(|at| at < 0) {
            self.coord.set_cursor(&group, ident, lsn.0 as i64).await?;
        }
        self.sync_file_index(ident).await?;
        Ok(())
    }

    /// Commit the chunks of `ident`'s snapshot applied so far
    /// ([`Self::apply_snapshot_chunk`]) as one update of the table. Returns
    /// rows committed.
    pub async fn commit_snapshot(&mut self, ident: &TableIdent) -> Result<usize> {
        let entry = self
            .tables
            .get_mut(ident)
            .ok_or_else(|| MaterializerError::UnknownTable(ident.clone()))?;
        let Some(mut unit) = entry.snapshot.take() else {
            return Ok(0);
        };
        let committed = self.commit_unit(ident, &mut unit).await;
        if committed.is_err() {
            // Its steps uploaded before one failed are in FileIndex.
            self.forget_file_index(ident);
        }
        committed
    }

    /// Forget the chunks of `ident`'s snapshot applied but not committed:
    /// the snapshot failed.
    pub fn abandon_snapshot(&mut self, ident: &TableIdent) {
        let applied = self
            .tables
            .get_mut(ident)
            .and_then(|entry| entry.snapshot.take());
        if applied.is_some() {
            self.forget_file_index(ident);
        }
    }

    /// Every key the table holds: from its FileIndex, or, if that can't
    /// give them all back, read from its data files — less those it surely
    /// doesn't hold; dead rows' it may hold, whose deletes delete nothing.
    async fn table_keys(&self, ident: &TableIdent) -> Result<Vec<PkKey>> {
        let entry = self
            .tables
            .get(ident)
            .ok_or_else(|| MaterializerError::UnknownTable(ident.clone()))?;
        if let Some(keys) = entry.file_index.all_pks() {
            return Ok(keys);
        }
        let pk_schema: Vec<ColumnSchema> = entry
            .pk_cols
            .iter()
            .filter_map(|pk| entry.schema.columns.iter().find(|c| c.name == pk.0))
            .cloned()
            .collect();
        let mut keys = Vec::new();
        for path in entry.file_index.live_files() {
            let bytes = self.blob_store.get(path).await?;
            for batch in RowBatches::new(bytes, &pk_schema, self.batch_rows.max(1))? {
                keys.extend(
                    batch?
                        .iter()
                        .map(|r| PkKey::from_row(r, &entry.pk_cols))
                        .filter(|k| entry.file_index.may_contain(k)),
                );
            }
        }
        Ok(keys)
    }

    /// Forget what `ident`'s FileIndex holds, as rows never committed may
    /// be in it: it's rebuilt from the table when next needed.
    fn forget_file_index(&mut self, ident: &TableIdent) {
        if let Some(entry) = self.tables.get_mut(ident) {
            entry.file_index = entry.file_index.cleared();
            entry.index_at = None;
        }
    }

    /// Who maintains the tables (default: pg2iceberg). See
    /// [`Maintenance`].
    pub fn set_maintenance(&mut self, maintenance: Maintenance) {
        self.maintenance = maintenance;
        self.catalog
            .set_other_writers(maintenance == Maintenance::Managed);
    }

    /// Enable distributed-materializer mode. Subsequent [`Self::cycle`]
    /// calls will heartbeat this worker, read the active-worker
    /// list, and round-robin tables across workers. Pass a stable,
    /// process-unique `worker_id` (e.g. a k8s pod name); two
    /// processes claiming the same id race to refresh the same
    /// `_pg2iceberg.consumers` row and produce undefined assignment.
    /// `consumer_ttl` is how long a worker survives without
    /// heartbeating — Go's default is 30s, which we mirror.
    pub fn enable_distributed_mode(
        &mut self,
        worker_id: pg2iceberg_core::WorkerId,
        consumer_ttl: std::time::Duration,
    ) {
        self.distributed = Some(DistributedMode {
            worker_id,
            consumer_ttl,
            last_assigned: None,
        });
    }

    /// Drop this worker from the coordinator's active set so peer
    /// workers rebalance immediately rather than waiting for the
    /// heartbeat TTL to expire. No-op when distributed mode is off.
    /// Logs but doesn't propagate errors — shutdown ergonomics
    /// shouldn't be tripped by a transient coord blip.
    pub async fn shutdown_distributed(&mut self) {
        let dm = match self.distributed.as_ref() {
            Some(d) => d,
            None => return,
        };
        let span = crate::work_span!("materializer.unregister", worker = %dm.worker_id.0);
        if let Err(e) = self
            .coord
            .unregister_consumer(&self.group, &dm.worker_id)
            .instrument(span.clone())
            .await
        {
            crate::spans::record_error(&span, &e);
            tracing::warn!(
                error = %e,
                worker = %dm.worker_id.0,
                "unregister_consumer failed during shutdown"
            );
        } else {
            tracing::info!(
                worker = %dm.worker_id.0,
                group = %self.group,
                "worker unregistered from consumer group"
            );
        }
    }

    /// Keep nothing longer than `ttl` by `clock` of what was read of the
    /// tables' Iceberg metadata, besides dropping it once another process
    /// writes them: the bound on staleness should a writer die before
    /// recording its write. See [`CachingCatalog`].
    pub fn set_catalog_cache_ttl(
        &self,
        clock: Arc<dyn pg2iceberg_core::Clock>,
        ttl: std::time::Duration,
    ) {
        self.catalog.set_ttl(clock, ttl);
    }

    /// Materialize each assigned table's staged rows ([`Self::cycle_table`]).
    /// Returns rows folded.
    pub async fn cycle(&mut self) -> Result<usize> {
        let started_micros = now_micros();
        let span = crate::work_span!("materializer.cycle", rows = Empty);
        let out = self.cycle_assigned().instrument(span.clone()).await;
        if let Ok(rows) = &out {
            span.record("rows", rows);
        }
        crate::spans::record_outcome(&span, &out);
        let no_labels = Labels::new();
        let seconds = (now_micros() - started_micros).max(0) as f64 / 1e6;
        self.metrics
            .histogram(names::MATERIALIZER_CYCLE_DURATION, &no_labels, seconds);
        if out.is_err() {
            self.metrics
                .counter(names::MATERIALIZER_CYCLE_FAILURES_TOTAL, &no_labels, 1);
        }
        out
    }

    async fn cycle_assigned(&mut self) -> Result<usize> {
        self.backlogged = false;
        // Forget what other processes changed since the last cycle.
        self.catalog.sync().await;
        // 1. Default path: process every registered table whose
        //    backfill-snapshot gate is open. Tables registered via
        //    [`Self::register_table_pending`] (mid-stream additions
        //    waiting on a background snapshot task) are filtered
        //    out — their CDC events stay durable in `log_index` but
        //    don't reach Iceberg until the task calls
        //    [`Self::mark_snapshot_complete`]. Without this, a table
        //    would receive Update/Delete CDC events for rows that
        //    don't yet exist in Iceberg and silently materialize
        //    phantoms.
        let mut idents: Vec<TableIdent> = self
            .tables
            .iter()
            .filter(|(_, e)| !e.gated_until_snapshot)
            .map(|(t, _)| t.clone())
            .collect();

        // 2. Distributed path: refresh heartbeat, read active-worker
        //    list, compute deterministic round-robin assignment,
        //    filter `idents` to just our slice.
        //
        //    Mirrors `pg2iceberg/logical/materializer.go:225-282`. No
        //    locks — every worker computes the same assignment from
        //    the same active-worker list, and rebalances are
        //    "atomic" in the sense that the assignment changes the
        //    moment the active-worker list does.
        if let Some(dm) = self.distributed.clone() {
            self.coord
                .register_consumer(&self.group, &dm.worker_id, dm.consumer_ttl)
                .await?;
            let mut workers = self.coord.active_consumers(&self.group).await?;
            // Coordinator returns workers sorted by id (per the trait
            // contract on `pg2iceberg-coord`); enforce here so a
            // misbehaving impl can't break determinism.
            workers.sort_by(|a, b| a.0.cmp(&b.0));
            if workers.is_empty() {
                return Ok(0);
            }
            // Sort tables for deterministic distribution. Without
            // this, a HashMap iteration order would yield different
            // assignments on different workers.
            idents.sort();
            let n = workers.len();
            let assigned: std::collections::BTreeSet<TableIdent> = idents
                .iter()
                .enumerate()
                .filter(|(i, _)| workers[i % n] == dm.worker_id)
                .map(|(_, t)| t.clone())
                .collect();
            // Log rebalance deltas. The first cycle prints `assigned`
            // unconditionally; subsequent cycles only when membership
            // changed.
            let dm_state = self
                .distributed
                .as_mut()
                .expect("distributed checked above");
            match &dm_state.last_assigned {
                None => tracing::info!(
                    worker = %dm.worker_id.0,
                    workers = workers.len(),
                    tables = assigned.len(),
                    "distributed assignment computed"
                ),
                Some(prev) if prev != &assigned => {
                    let added: Vec<&TableIdent> = assigned.difference(prev).collect();
                    let removed: Vec<&TableIdent> = prev.difference(&assigned).collect();
                    tracing::info!(
                        worker = %dm.worker_id.0,
                        workers = workers.len(),
                        added = ?added,
                        removed = ?removed,
                        tables = assigned.len(),
                        "distributed assignment rebalanced"
                    );
                }
                _ => {}
            }
            dm_state.last_assigned = Some(assigned.clone());
            let no_labels = Labels::new();
            self.metrics
                .gauge(names::DISTRIBUTED_WORKERS, &no_labels, n as f64);
            self.metrics.gauge(
                names::DISTRIBUTED_ASSIGNED_TABLES,
                &no_labels,
                assigned.len() as f64,
            );
            idents.retain(|t| assigned.contains(t));
        }

        if self.table_concurrency == 1 || idents.len() < 2 || !self.splits() {
            let mut total = 0;
            for ident in idents {
                total += self.cycle_table(&ident).await?;
            }
            return Ok(total);
        }
        self.cycle_tables_together(idents).await
    }

    /// Apply `idents` together, at most `table_concurrency` at once: each a
    /// round trip after another to the object store and catalog, waiting
    /// on its own is most of what a table does. Each runs on a materializer
    /// of its own ([`Self::split_off`]), sharing this one's stores and
    /// catalog cache, and comes back into it ([`Self::rejoin`]) once all
    /// are done — failed or not, so a table that fails doesn't stop the
    /// others, nor loses its state. The first error is returned.
    async fn cycle_tables_together(&mut self, idents: Vec<TableIdent>) -> Result<usize> {
        let parts: Vec<(TableIdent, Self)> = idents
            .into_iter()
            .filter_map(|ident| self.split_off(&ident).map(|part| (ident, part)))
            .collect();
        let done: Vec<(Self, Result<usize>)> = stream::iter(parts)
            .map(|(ident, mut part)| async move {
                let out = part.cycle_table(&ident).await;
                (part, out)
            })
            .buffer_unordered(self.table_concurrency)
            .collect()
            .await;
        let mut total = 0;
        let mut failed = None;
        for (part, out) in done {
            self.rejoin(part);
            match out {
                Ok(rows) => total += rows,
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        match failed {
            Some(e) => Err(e),
            None => Ok(total),
        }
    }

    /// Whether tables can be applied apart, by materializers of their own
    /// ([`Self::split_off`]). Not with meta tables or markers: they're
    /// written as each table commits, through one writer each.
    pub fn splits(&self) -> bool {
        self.meta_recorder.is_none() && self.meta_marker.is_none()
    }

    /// A materializer for `ident` alone: the table's state moves into it,
    /// and it shares this one's stores, catalog cache, namer and metrics.
    /// No meta tables or markers: their writers stay here.
    pub fn split_off(&mut self, ident: &TableIdent) -> Option<Self> {
        let entry = self.tables.remove(ident)?;
        Some(self.part(ident, entry))
    }

    /// A materializer for one of `ranges` key ranges of `ident`'s initial
    /// snapshot, read apart from the others: of an empty table of its own,
    /// with a FileIndex of its share of the budget, sharing this one's
    /// stores, catalog cache, namer and metrics. What it applies
    /// ([`Self::apply_snapshot_chunk`]) joins `ident`'s
    /// ([`Self::rejoin_range`]), to commit with it. `None` unless the table
    /// is empty and its snapshot not begun: rows it holds would need
    /// folding against.
    pub fn split_range(&self, ident: &TableIdent, ranges: usize) -> Option<Self> {
        let entry = self.tables.get(ident)?;
        if entry.file_index.holds_rows() || entry.snapshot.is_some() || !self.splits() {
            return None;
        }
        let file_index = match self.pk_index_memory {
            Some(bytes) => FileIndex::with_memory(bytes / ranges.max(1)),
            None => FileIndex::new(),
        };
        let entry = TableEntry {
            schema: entry.schema.clone(),
            format_version: entry.format_version,
            pk_cols: entry.pk_cols.clone(),
            file_index,
            index_at: entry.index_at,
            writer: TableWriter::new(entry.schema.clone()),
            gated_until_snapshot: false,
            backfill: entry.backfill,
            snapshot: None,
            cursor: entry.cursor,
            log_start: entry.log_start,
        };
        Some(self.part(ident, entry))
    }

    /// Make the rows applied to `ident`'s snapshot ready to commit: fold
    /// and upload those still buffered ([`Self::apply_snapshot_chunk`]).
    pub async fn seal_snapshot(&mut self, ident: &TableIdent) -> Result<()> {
        let entry = self
            .tables
            .get_mut(ident)
            .ok_or_else(|| MaterializerError::UnknownTable(ident.clone()))?;
        let Some(mut unit) = entry.snapshot.take() else {
            return Ok(());
        };
        let sealed = self.prepare_step(ident, &mut unit).await;
        if let Some(entry) = self.tables.get_mut(ident) {
            entry.snapshot = Some(unit);
        }
        sealed
    }

    /// Take back a range [`Self::split_range`] made, sealed: its rows join
    /// `ident`'s snapshot, and its FileIndex the table's.
    pub fn rejoin_range(&mut self, ident: &TableIdent, part: Self) {
        let Some(entry) = self.tables.get_mut(ident) else {
            return;
        };
        for (_, range) in part.tables {
            entry.file_index.absorb(range.file_index);
            if let Some(unit) = range.snapshot {
                match &mut entry.snapshot {
                    Some(mine) => mine.absorb(unit),
                    None => entry.snapshot = Some(unit),
                }
            }
        }
    }

    /// A materializer for `ident`, of `entry`, sharing this one's stores,
    /// catalog cache, namer and metrics. No meta tables or markers: their
    /// writers stay here.
    fn part(&self, ident: &TableIdent, entry: TableEntry) -> Self {
        Self {
            coord: self.coord.clone(),
            blob_store: self.blob_store.clone(),
            catalog: self.catalog.clone(),
            namer: self.namer.clone(),
            tables: BTreeMap::from([(ident.clone(), entry)]),
            group: self.group.clone(),
            batch_rows: self.batch_rows,
            cycle_rows: self.cycle_rows,
            backlogged: false,
            metrics: self.metrics.clone(),
            meta_marker: None,
            meta_recorder: None,
            distributed: None,
            maintenance: self.maintenance,
            table_concurrency: 1,
            pk_index_memory: self.pk_index_memory,
            clock: self.clock.clone(),
            compaction_writer: self.compaction_writer,
            standby: self.standby.clone(),
        }
    }

    /// Take back a table [`Self::split_off`] moved out.
    pub fn rejoin(&mut self, part: Self) {
        self.backlogged |= part.backlogged;
        self.tables.extend(part.tables);
    }

    /// Run a compaction pass over every registered table. Returns the
    /// vector of `(ident, outcome)` for tables where compaction actually
    /// ran. Tables below their threshold contribute nothing.
    ///
    /// This is intentionally separate from `cycle()` because compaction
    /// is much more expensive (reads + rewrites whole parquet files) and
    /// runs on a slower cadence — typically once per minute — driven by
    /// the binary's `Ticker::Handler::Compact`.
    pub async fn compact_cycle(
        &mut self,
        config: &pg2iceberg_iceberg::CompactionConfig,
    ) -> Result<Vec<(TableIdent, pg2iceberg_iceberg::CompactionOutcome)>> {
        let span = crate::work_span!("compaction.cycle");
        let out = self.compact_tables(config).instrument(span.clone()).await;
        crate::spans::record_outcome(&span, &out);
        out
    }

    async fn compact_tables(
        &mut self,
        config: &pg2iceberg_iceberg::CompactionConfig,
    ) -> Result<Vec<(TableIdent, pg2iceberg_iceberg::CompactionOutcome)>> {
        self.catalog.sync().await;
        let idents: Vec<TableIdent> = self.tables.keys().cloned().collect();
        let mut out = Vec::new();
        for ident in idents {
            if let Some(outcome) = self.compact_table(&ident, config).await? {
                out.push((ident, outcome));
            }
        }
        Ok(out)
    }

    /// Run an orphan-file-cleanup pass over every registered table.
    /// Returns `(ident, outcome)` for tables where at least one orphan
    /// was deleted or grace-protected.
    ///
    /// Each table's scope is its own directory, as the materializer's
    /// namer lays it out ([`MaterializerNamer::table_dir`]) — never a
    /// directory another table writes to. `now_ms` is the current
    /// wall-clock time (or test clock); orphans younger than
    /// `now_ms - grace_period_ms` are protected.
    ///
    /// Per-table outcomes are also recorded into `<meta_ns>.maintenance`
    /// when meta recording is enabled, with `operation =
    /// "clean_orphans"`. Meta-flush errors are logged and swallowed so
    /// observability blips don't block cleanup retries.
    pub async fn cleanup_orphans_cycle(
        &mut self,
        now_ms: i64,
        grace_period_ms: i64,
    ) -> Result<Vec<(TableIdent, pg2iceberg_iceberg::CleanupOutcome)>> {
        if self.maintenance == Maintenance::Managed {
            tracing::info!("the catalog maintains the tables: leaving orphan cleanup to it");
            return Ok(Vec::new());
        }
        let span = crate::work_span!("maintenance.cleanup_orphans", grace_period_ms);
        let out = self
            .cleanup_orphans(now_ms, grace_period_ms)
            .instrument(span.clone())
            .await;
        crate::spans::record_outcome(&span, &out);
        out
    }

    async fn cleanup_orphans(
        &mut self,
        now_ms: i64,
        grace_period_ms: i64,
    ) -> Result<Vec<(TableIdent, pg2iceberg_iceberg::CleanupOutcome)>> {
        self.catalog.sync().await;
        let idents: Vec<TableIdent> = self.tables.keys().cloned().collect();
        let mut out = Vec::new();
        for ident in idents {
            // Trailing `/`: `ns.orders/` must not match `ns.orders2/`.
            let table_prefix = format!("{}/", self.namer.table_dir(&ident).await);
            let started_micros = now_micros();
            // Before the table: a write that ends after this reads it has
            // committed its files by then.
            let writes = self.coord.writes_in_flight(&ident).await?;
            for w in &writes {
                tracing::info!(
                    table = %ident,
                    writer = %w.writer,
                    since_ms = w.since_ms,
                    "a write in flight: keeping the table's files since it began"
                );
            }
            let in_flight_since = writes.iter().map(|w| w.since_ms).min();
            // Uncached: it deletes what the table doesn't reference.
            let outcome = pg2iceberg_iceberg::cleanup_orphans(
                self.catalog.uncached(),
                self.blob_store.as_ref(),
                &ident,
                &table_prefix,
                now_ms,
                grace_period_ms,
                in_flight_since,
            )
            .await
            .map_err(|e| MaterializerError::Cleanup(e.to_string()))?;
            if outcome.deleted > 0 || outcome.grace_protected > 0 || outcome.in_flight_protected > 0
            {
                if self.meta_recorder.is_some() {
                    self.record_maintenance(MaintenanceStats {
                        ts_micros: started_micros,
                        worker_id: String::new(),
                        table_name: format!("{}", ident),
                        operation: meta_schema::MAINTENANCE_OP_CLEAN_ORPHANS.into(),
                        items_affected: outcome.deleted as i32,
                        bytes_freed: outcome.bytes_freed as i64,
                        duration_ms: (now_micros() - started_micros) / 1000,
                        pg2iceberg_commit_sha: String::new(),
                    });
                }
                out.push((ident, outcome));
            }
        }
        if self.meta_recorder.is_some() {
            if let Err(e) = self.flush_meta().await {
                tracing::warn!(error = %e, "orphan-cleanup meta flush failed");
            }
        }
        Ok(out)
    }

    /// Run a snapshot-expiry pass over every registered table. Returns
    /// `(ident, expired_count)` for tables that actually had snapshots
    /// dropped. `retention_ms` is the maximum age (in ms) a non-current
    /// snapshot may have before it's expired.
    ///
    /// Per-table outcomes are recorded into `<meta_ns>.maintenance`
    /// when meta recording is enabled, with `operation =
    /// "expire_snapshots"`.
    pub async fn expire_cycle(&mut self, retention_ms: i64) -> Result<Vec<(TableIdent, usize)>> {
        if self.maintenance == Maintenance::Managed {
            tracing::info!("the catalog maintains the tables: leaving snapshot expiry to it");
            return Ok(Vec::new());
        }
        let span = crate::work_span!("maintenance.expire_snapshots", retention_ms);
        let out = self.expire(retention_ms).instrument(span.clone()).await;
        crate::spans::record_outcome(&span, &out);
        out
    }

    async fn expire(&mut self, retention_ms: i64) -> Result<Vec<(TableIdent, usize)>> {
        self.catalog.sync().await;
        let idents: Vec<TableIdent> = self.tables.keys().cloned().collect();
        let mut out = Vec::new();
        for ident in idents {
            let started_micros = now_micros();
            let n = self
                .catalog
                .expire_snapshots(&ident, retention_ms)
                .await
                .map_err(MaterializerError::Catalog)?;
            if n > 0 {
                if self.meta_recorder.is_some() {
                    self.record_maintenance(MaintenanceStats {
                        ts_micros: started_micros,
                        worker_id: String::new(),
                        table_name: format!("{}", ident),
                        operation: meta_schema::MAINTENANCE_OP_EXPIRE_SNAPSHOTS.into(),
                        items_affected: n as i32,
                        bytes_freed: 0,
                        duration_ms: (now_micros() - started_micros) / 1000,
                        pg2iceberg_commit_sha: String::new(),
                    });
                }
                out.push((ident, n));
            }
        }
        if self.meta_recorder.is_some() {
            if let Err(e) = self.flush_meta().await {
                tracing::warn!(error = %e, "expire-snapshots meta flush failed");
            }
        }
        Ok(out)
    }

    /// Compact a single table. After a successful compaction commit, the
    /// table's in-memory FileIndex is rebuilt from the catalog so
    /// subsequent materializer cycles route deletes against the new file
    /// set rather than the old (now-superseded) one.
    /// The materializer's `FileIndex` for `ident` (tests compare it with a
    /// rebuild from the catalog).
    pub fn file_index(&self, ident: &TableIdent) -> Option<&FileIndex> {
        self.tables.get(ident).map(|t| &t.file_index)
    }

    /// The table's snapshot its FileIndex reflects (`None`: before its
    /// first). Behind the table's current one, the index hasn't caught up
    /// with another process's commits yet — it does before it's used.
    pub fn file_index_snapshot(&self, ident: &TableIdent) -> Option<i64> {
        self.tables.get(ident).and_then(|t| t.index_at)
    }

    pub async fn compact_table(
        &mut self,
        ident: &TableIdent,
        config: &pg2iceberg_iceberg::CompactionConfig,
    ) -> Result<Option<pg2iceberg_iceberg::CompactionOutcome>> {
        let span = crate::work_span!("compaction.table", table = %ident, rewritten = Empty);
        let out = self
            .compact_one(ident, config)
            .instrument(span.clone())
            .await;
        if let Ok(Some(o)) = &out {
            span.record("rewritten", o.input_data_files + o.input_delete_files);
        }
        crate::spans::record_outcome(&span, &out);
        out
    }

    async fn compact_one(
        &mut self,
        ident: &TableIdent,
        config: &pg2iceberg_iceberg::CompactionConfig,
    ) -> Result<Option<pg2iceberg_iceberg::CompactionOutcome>> {
        if !self.tables.contains_key(ident) {
            return Err(MaterializerError::UnknownTable(ident.clone()));
        }
        // The pass picks files by the index's live counts.
        self.sync_file_index(ident).await?;
        match self.maintenance {
            Maintenance::Pg2iceberg => match self.compaction_job(ident, config) {
                Some(job) => {
                    let pass = job.run().await;
                    self.commit_compaction_pass(pass).await
                }
                None => Ok(None),
            },
            // The catalog rewrites the data files; the deletes its
            // rewrites leave behind are pg2iceberg's to retire.
            Maintenance::Managed => {
                let started_micros = now_micros();
                let entry = self.tables.get(ident).expect("checked above");
                let outcome = pg2iceberg_iceberg::retire_deletes(
                    self.catalog.as_ref(),
                    ident,
                    Some(&entry.file_index),
                    config,
                )
                .await;
                let seconds = seconds_since(started_micros);
                self.compaction_done(ident, started_micros, seconds, &BTreeMap::new(), outcome)
                    .await
            }
        }
    }

    /// A compaction pass over `ident`, all but its commit, to run apart
    /// from the materializer: while cycles go on, on a task of its own.
    /// Its result goes back to [`Self::commit_compaction_pass`]. `None`
    /// when the catalog compacts the tables, or the table has nothing
    /// committed yet.
    ///
    /// The pass plans from the table's FileIndex as it is now, so reads
    /// the table as of the snapshot it reflects ([`LiveRows`]): what's
    /// committed meanwhile waits for the next pass.
    pub fn compaction_job(
        &self,
        ident: &TableIdent,
        config: &pg2iceberg_iceberg::CompactionConfig,
    ) -> Option<CompactionJob<C>> {
        if self.maintenance == Maintenance::Managed {
            return None;
        }
        let entry = self.tables.get(ident)?;
        let as_of = entry.index_at?;
        Some(CompactionJob {
            catalog: self.catalog.clone(),
            blob_store: self.blob_store.clone(),
            namer: self.namer.clone(),
            ident: ident.clone(),
            schema: entry.schema.clone(),
            pk_cols: entry.pk_cols.clone(),
            live: LiveRows::new(&entry.file_index, Some(as_of)),
            unseen_deaths: entry.file_index.unseen_deaths(),
            config: config.clone(),
            coord: self.coord.clone(),
            writer: self.compaction_writer,
            clock: self.clock.clone(),
        })
    }

    /// [`Self::compaction_job`] for every table.
    pub fn compaction_jobs(
        &self,
        config: &pg2iceberg_iceberg::CompactionConfig,
    ) -> Vec<CompactionJob<C>> {
        self.tables
            .keys()
            .filter_map(|ident| self.compaction_job(ident, config))
            .collect()
    }

    /// Commit a pass a [`CompactionJob`] prepared, and take its rewrite
    /// into the table's FileIndex. `Ok(None)` if it had nothing to do, or
    /// its table is gone — its outputs are left to orphan cleanup. A
    /// schema change meanwhile doesn't matter: Iceberg reads a file by
    /// its columns' field ids, as files from before any schema change.
    pub async fn commit_compaction_pass(
        &mut self,
        pass: CompactionPass,
    ) -> Result<Option<pg2iceberg_iceberg::CompactionOutcome>> {
        let CompactionPass {
            ident,
            started_micros,
            mut seconds,
            unseen_deaths,
            pass,
            writer,
        } = pass;
        if !self.tables.contains_key(&ident) {
            if matches!(pass, Ok(Some(_))) {
                end_write(self.coord.as_ref(), &ident, writer).await;
            }
            return Ok(None);
        }
        let outcome = match pass {
            Ok(None) => return Ok(None),
            Ok(Some(mut prepared)) => {
                let committing = now_micros();
                let committed = match self.carry_deletes(&ident, &mut prepared).await {
                    Ok(()) => self.catalog.commit_compaction(prepared.commit).await,
                    Err(e) => Err(IcebergError::Other(format!(
                        "carry rows deleted since the pass read them: {e}"
                    ))),
                };
                // Its outputs are the table's now, or orphans.
                end_write(self.coord.as_ref(), &ident, writer).await;
                seconds += seconds_since(committing);
                committed
                    .map(|meta| {
                        Some(pg2iceberg_iceberg::CompactionOutcome {
                            snapshot_id: meta.current_snapshot_id,
                            ..prepared.outcome
                        })
                    })
                    .map_err(Into::into)
            }
            Err(e) => Err(e),
        };
        self.compaction_done(&ident, started_micros, seconds, &unseen_deaths, outcome)
            .await
    }

    /// Carry the rows deleted from `pass`'s inputs since it read them — by
    /// deletion vectors committed meanwhile, the materializer's own — over
    /// to its outputs: deleted at the positions they moved to, by vectors
    /// of the outputs, in a Puffin file of their own. Its commit removes
    /// the inputs' vectors as they are now. Rewriting the inputs again
    /// instead would lose to deletes landing on hot files every time.
    async fn carry_deletes(
        &self,
        ident: &TableIdent,
        pass: &mut pg2iceberg_iceberg::PreparedPass,
    ) -> Result<()> {
        if pass.outcome.rewritten_files.is_empty() {
            return Ok(());
        }
        let snapshots = self.catalog.snapshots(ident).await?;
        let live = live_deletion_vectors(&snapshots);
        // Per input, by its place among them, the positions deleted since.
        let mut since: BTreeMap<u32, Positions> = BTreeMap::new();
        let mut removed = Vec::new();
        for (i, input) in pass.outcome.rewritten_files.iter().enumerate() {
            let now = live.get(input.as_str()).map(|(dv, _)| *dv);
            let read = pass.read_vectors.get(input);
            match (now, read) {
                (Some(now), Some(read)) if now.key() == read.key() => removed.push(now.key()),
                (None, None) => {}
                // Gone since, rows undeleted: the commit fails on it.
                (None, Some(read)) => removed.push(read.key()),
                (Some(now), read) => {
                    removed.push(now.key());
                    let mut positions = read_deletion_vector(self.blob_store.as_ref(), now).await?;
                    if let Some(read) = read {
                        let before = read_deletion_vector(self.blob_store.as_ref(), read).await?;
                        positions = positions.iter().filter(|p| !before.contains(*p)).collect();
                    }
                    since.insert(i as u32, positions);
                }
            }
        }
        pass.commit.removed_deletion_vectors = removed;
        if since.is_empty() {
            return Ok(());
        }
        // Where those rows went.
        let mut carried: BTreeMap<usize, Positions> = BTreeMap::new();
        for (j, f) in pass.outcome.added_files.iter().enumerate() {
            let rows = f.pk_sources.iter().zip(&f.pk_positions);
            for (at, (source, position)) in rows.enumerate() {
                if since
                    .get(source)
                    .is_some_and(|p| p.contains(*position as u64))
                {
                    carried.entry(j).or_default().insert(at as u64);
                }
            }
        }
        if carried.is_empty() {
            return Ok(());
        }
        let mut puffin = PuffinWriter::new();
        let places: Vec<(usize, u64, u64)> = carried
            .iter()
            .map(|(&j, positions)| {
                let (offset, length) = puffin.add(&pass.outcome.added_files[j].path, positions);
                (j, offset, length)
            })
            .collect();
        let bytes = puffin.finish();
        let byte_size = bytes.len() as u64;
        // Under the pass's write in flight, as its outputs.
        let path = self.namer.next_path(ident, "dv", "").await;
        self.blob_store.put(&path, bytes).await?;
        let vectors: Vec<DeletionVector> = places
            .into_iter()
            .map(|(j, offset, length)| {
                let f = &pass.outcome.added_files[j];
                DeletionVector {
                    path: path.clone(),
                    byte_size,
                    offset,
                    length,
                    referenced_data_file: f.path.clone(),
                    cardinality: carried[&j].len(),
                    partition_values: f.partition_values.clone(),
                    sequence_number: None,
                }
            })
            .collect();
        pass.commit.deletion_vectors = vectors.clone();
        pass.outcome.vectors = vectors;
        Ok(())
    }

    /// Account for a compaction pass that ran for `seconds`: its metrics,
    /// its rewrite in the table's FileIndex, its `compactions` meta row.
    /// `unseen_deaths` is the FileIndex's as the pass began.
    async fn compaction_done(
        &mut self,
        ident: &TableIdent,
        started_micros: i64,
        seconds: f64,
        unseen_deaths: &BTreeMap<String, u64>,
        outcome: std::result::Result<
            Option<pg2iceberg_iceberg::CompactionOutcome>,
            pg2iceberg_iceberg::CompactError,
        >,
    ) -> Result<Option<pg2iceberg_iceberg::CompactionOutcome>> {
        let table = ident.to_string();
        let ran = |outcome: &str| labels([("table", &table), ("outcome", outcome)]);
        if !matches!(outcome, Ok(None)) {
            self.metrics
                .histogram(names::COMPACTION_DURATION, &Labels::new(), seconds);
        }
        let outcome = match outcome {
            Ok(outcome) => outcome,
            Err(e) => {
                self.metrics
                    .counter(names::COMPACTION_RUNS_TOTAL, &ran("failed"), 1);
                // The commit may have applied all the same (its response
                // lost). If the index can't learn that now, the next sync
                // will.
                if let Err(sync) = self.sync_file_index(ident).await {
                    tracing::warn!(error = %sync, table = %ident, "FileIndex sync failed");
                }
                return Err(MaterializerError::Compact(e.to_string()));
            }
        };

        if let Some(o) = &outcome {
            self.metrics
                .counter(names::COMPACTION_RUNS_TOTAL, &ran("rewritten"), 1);
            self.metrics.counter(
                names::COMPACTION_FILES_REWRITTEN_TOTAL,
                &labels([("table", &table)]),
                (o.input_data_files + o.input_delete_files) as u64,
            );
            let entry_mut = self.tables.get_mut(ident).expect("checked by caller");
            if o.snapshot_id == Some(entry_mut.index_at.unwrap_or(0) + 1) {
                // Remap what the pass rewrote rather than replaying its
                // snapshot, which would re-read the outputs. Outputs
                // first: they take over the live PKs of the inputs, so
                // removing the inputs then has nothing left to scan for.
                // Only the PKs still in the inputs: a pass prepared while
                // cycles went on rewrote rows they've updated or deleted
                // since, whose PKs are in newer files now, or nowhere.
                let rewritten: std::collections::HashSet<&str> =
                    o.rewritten_files.iter().map(String::as_str).collect();
                // A row of an evicted input, whose key the index doesn't
                // hold, is live — but for those that died unseen since the
                // pass read them: each output carrying such rows counts
                // that many fewer, which is never too few.
                let now = entry_mut.file_index.unseen_deaths();
                let died_unseen: u64 = now
                    .iter()
                    .filter(|(path, _)| rewritten.contains(path.as_str()))
                    .map(|(path, n)| n - unseen_deaths.get(path).copied().unwrap_or(0).min(*n))
                    .sum();
                // Outputs stand where their newest input did.
                let generation = o
                    .rewritten_files
                    .iter()
                    .filter_map(|p| entry_mut.file_index.generation(p))
                    .max();
                for f in &o.added_files {
                    let index = &entry_mut.file_index;
                    // Each at its position in the output.
                    let mut moved: Vec<(PkKey, u32)> = Vec::new();
                    let mut unseen: u64 = 0;
                    for (at, (k, &source)) in f.pk_keys.iter().zip(&f.pk_sources).enumerate() {
                        match index.lookup(k) {
                            Some(p) if rewritten.contains(p) => moved.push((k.clone(), at as u32)),
                            // Updated or deleted since.
                            Some(_) => {}
                            None if index.is_evicted(&o.rewritten_files[source as usize]) => {
                                unseen += 1
                            }
                            // Its key left the index with its row.
                            None => {}
                        }
                    }
                    entry_mut.file_index.add_file_at(
                        f.path.clone(),
                        moved,
                        f.partition_values.clone(),
                        generation,
                    );
                    entry_mut
                        .file_index
                        .store_row_ids(&f.path, f.row_ids.clone());
                    entry_mut.file_index.set_size(&f.path, f.byte_size);
                    if unseen > 0 {
                        entry_mut.file_index.add_unseen(
                            f.path.clone(),
                            unseen.saturating_sub(died_unseen),
                            f.pk_keys.iter().cloned(),
                            f.partition_values.clone(),
                            generation,
                        );
                    }
                }
                for dv in &o.vectors {
                    entry_mut.file_index.set_deletion_vector(dv.clone());
                }
                for path in &o.rewritten_files {
                    entry_mut.file_index.remove_file(path);
                }
                entry_mut.index_at = o.snapshot_id;
            } else {
                // Another process committed during the pass.
                self.catch_up_file_index(ident).await?;
            }

            // Record + flush a meta `compactions` row. Best-effort:
            // any meta-write error is logged but doesn't roll back
            // the compaction snapshot (already durable above).
            if self.meta_recorder.is_some() {
                let post = self.catalog.load_table(ident).await?;
                let snap_id = post
                    .as_ref()
                    .and_then(|m| m.current_snapshot_id)
                    .unwrap_or(0);
                self.record_compaction(CompactionStats {
                    ts_micros: started_micros,
                    worker_id: String::new(),
                    table_name: format!("{}", ident),
                    partition: String::new(),
                    snapshot_id: snap_id,
                    sequence_number: snap_id,
                    input_data_files: o.input_data_files as i32,
                    input_delete_files: o.input_delete_files as i32,
                    output_data_files: o.output_data_files as i32,
                    rows_rewritten: o.rows_rewritten as i64,
                    rows_removed: o.rows_removed_by_deletes as i64,
                    bytes_before: o.bytes_before as i64,
                    bytes_after: o.bytes_after as i64,
                    duration_ms: (seconds * 1000.0) as i64,
                    pg2iceberg_commit_sha: String::new(),
                });
                if let Err(e) = self.flush_meta().await {
                    tracing::warn!(error = %e, table = %ident, "compaction meta flush failed");
                }
            }
        }

        Ok(outcome)
    }

    /// Override how many change events one cycle reads before stopping
    /// between commits. Defaults to `batch_rows` × 8.
    pub fn with_cycle_rows(mut self, cycle_rows: usize) -> Self {
        assert!(cycle_rows > 0);
        self.cycle_rows = cycle_rows;
        self
    }

    /// Override how many tables a cycle applies at once. Defaults to 4.
    pub fn with_table_concurrency(mut self, tables: usize) -> Self {
        assert!(tables > 0);
        self.table_concurrency = tables;
        self
    }

    /// Hold at most about `bytes` of each table's keys in its FileIndex
    /// (see [`FileIndex::with_memory`]): past it, its oldest files' keys
    /// are evicted, and finding one takes reading those files. Defaults
    /// to every key.
    pub fn with_pk_index_memory(mut self, bytes: usize) -> Self {
        self.set_pk_index_memory(bytes);
        self
    }

    /// Time the writes in flight it records by `clock` — the object
    /// store's, as near as it can be: orphan cleanup compares when a write
    /// began with when its files were stored. Defaults to the system's.
    pub fn set_clock(&mut self, clock: Arc<dyn Clock>) {
        self.clock = Some(clock);
    }

    /// Record its compaction passes as `writer`'s writes in flight
    /// ([`writers`]): another process's than the one applying the
    /// changes, as `pg2iceberg compact` is.
    pub fn set_compaction_writer(&mut self, writer: &'static str) {
        self.compaction_writer = writer;
    }

    /// The writer `unit`'s uploads are recorded as ([`writers`]).
    fn unit_writer(unit: &Unit) -> &'static str {
        if unit.direct {
            writers::SNAPSHOT
        } else {
            writers::CHANGES
        }
    }

    /// [`Self::with_pk_index_memory`], in place.
    pub fn set_pk_index_memory(&mut self, bytes: usize) {
        self.pk_index_memory = Some(bytes);
        for entry in self.tables.values_mut() {
            entry.file_index.set_memory(bytes);
        }
    }

    /// Whether the last [`Self::cycle`] stopped at its row budget
    /// (`cycle_rows`) with log entries left to read: the next can start
    /// straight away, rather than a materializer interval later.
    pub fn backlogged(&self) -> bool {
        self.backlogged
    }

    /// Materialize pending log entries for one table. Entries are folded
    /// in steps of at most `batch_rows` events; steps are committed
    /// together, as one atomic `commit_snapshots`, up to a transaction
    /// boundary — so a transaction spanning many steps is never partly
    /// visible, and memory stays bounded however large it is. Keeps
    /// committing until the log is drained or `cycle_rows` events were
    /// read. Returns rows folded.
    pub async fn cycle_table(&mut self, ident: &TableIdent) -> Result<usize> {
        let span = crate::work_span!("materializer.table", table = %ident, rows = Empty);
        let out = self.materialize_table(ident).instrument(span.clone()).await;
        if let Ok(rows) = &out {
            span.record("rows", rows);
        }
        crate::spans::record_outcome(&span, &out);
        self.record_file_index(ident);
        out
    }

    /// Gauge `ident`'s FileIndex: its memory, and the files it evicted.
    fn record_file_index(&self, ident: &TableIdent) {
        if let Some(entry) = self.tables.get(ident) {
            let table = labels([("table", &ident.to_string())]);
            let index = &entry.file_index;
            self.metrics.gauge(
                names::MATERIALIZER_PK_INDEX_BYTES,
                &table,
                index.memory_bytes() as f64,
            );
            self.metrics.gauge(
                names::MATERIALIZER_PK_INDEX_EVICTED_FILES,
                &table,
                index.evicted_files().len() as f64,
            );
        }
    }

    async fn materialize_table(&mut self, ident: &TableIdent) -> Result<usize> {
        self.metrics.counter(
            names::MATERIALIZER_CYCLE_TOTAL,
            &labels([("table", &ident.to_string())]),
            1,
        );
        if !self.tables.contains_key(ident) {
            return Err(MaterializerError::UnknownTable(ident.clone()));
        }
        // Looked up before truncating: it may read the log from its start
        // (`first_snapshot_lsn`).
        self.backfill(ident).await?;
        // What's applied is truncated while this cycle applies more:
        // truncating takes the entries behind the cursors, applying those
        // past them.
        let truncation = self.truncation(ident);
        let (applied, truncated) = futures::join!(self.apply_table(ident), truncation);
        if let (Some(start), Some(entry)) = (truncated, self.tables.get_mut(ident)) {
            entry.log_start = entry.log_start.max(start);
        }
        applied
    }

    /// Apply the table's log past its cursors: a backfill's rows, once
    /// it's complete, then its changes.
    async fn apply_table(&mut self, ident: &TableIdent) -> Result<usize> {
        if let Backfill::Applying(from) = self.backfill(ident).await? {
            // Only once the backfill has staged every row — its rows are
            // done at the log's end — whatever the gate says.
            let complete = self
                .coord
                .table_state(ident)
                .await?
                .is_some_and(|t| t.snapshot_complete);
            if !complete {
                return Ok(0);
            }
            let folded = self.apply_snapshot_rows(ident, from).await?;
            // None folded — already applied by a commit whose marking
            // never happened, or none to apply: on to the changes.
            if folded > 0 {
                return Ok(folded);
            }
        }
        let mut changed = 0;
        let folded = loop {
            match self.apply_changes(ident).await {
                // Skip what landed, and apply what's past it.
                Err(MaterializerError::AlreadyApplied { end }) => {
                    // A commit applied it: the catalog says so.
                    self.coord
                        .set_committed_cursor(&self.group, ident, end as i64)
                        .await?;
                    if let Some(entry) = self.tables.get_mut(ident) {
                        entry.cursor = end as i64;
                    }
                }
                // Its cursor stayed where the unit began: read it again.
                Err(MaterializerError::TableChanged(why)) if changed < TABLE_CHANGED_RETRIES => {
                    changed += 1;
                    tracing::info!(table = %ident, %why, "preparing the commit again");
                }
                result => break result?,
            }
        };
        Ok(folded)
    }

    /// Whether `first`, the first entry read past `cursor` of `group`,
    /// starts where the cursor sits, as entries follow one another. If
    /// not, those in between are gone: fine if the cursor has moved past
    /// them since it was read — another process applied and truncated
    /// them, a worker that owned the table too for a moment — and this
    /// cycle has nothing to do (`false`); otherwise they're lost, and
    /// it's a [`MaterializerError::LogGap`].
    async fn log_continues(
        &self,
        ident: &TableIdent,
        group: &str,
        cursor: i64,
        first: &LogEntry,
    ) -> Result<bool> {
        if first.start_offset == cursor.max(0) as u64 {
            return Ok(true);
        }
        let now = self.coord.get_cursor(group, ident).await?.unwrap_or(-1);
        if now > cursor {
            tracing::info!(
                table = %ident,
                cursor,
                now,
                "another process applied the log meanwhile"
            );
            return Ok(false);
        }
        Err(MaterializerError::LogGap {
            table: ident.clone(),
            cursor,
            start: first.start_offset,
        })
    }

    /// Truncating the table's log ([`truncate_log`]): once this process
    /// starts, then whenever it has applied the log past where it's
    /// truncated to. Not before the table's backfill is looked up: that
    /// may read the log from its start ([`Self::first_snapshot_lsn`]).
    fn truncation(&self, ident: &TableIdent) -> impl Future<Output = Option<i64>> + Send + 'static {
        let due = self
            .tables
            .get(ident)
            .filter(|e| {
                e.backfill != Backfill::Unknown && (e.log_start < 0 || e.cursor > e.log_start)
            })
            .map(|e| e.log_start);
        let coord = self.coord.clone();
        let blob_store = self.blob_store.clone();
        let standby = self.standby.clone();
        let ident = ident.clone();
        // The group's cursors over the log: its changes', and its
        // backfill's while one applies.
        let groups = [self.group.clone(), self.snapshot_group()];
        async move {
            let stores = (coord.as_ref(), blob_store.as_ref(), standby.as_ref());
            truncate_log(stores, &ident, &groups, due?).await
        }
    }

    /// Fold and commit the table's changes past its cursor, in units.
    async fn apply_changes(&mut self, ident: &TableIdent) -> Result<usize> {
        let cursor = self
            .coord
            .get_cursor(&self.group, ident)
            .await?
            .unwrap_or(-1);
        if let Some(entry) = self.tables.get_mut(ident) {
            entry.cursor = cursor;
        }
        let mut unit = Unit::default();
        let mut events_read = 0usize;
        let mut folded = 0usize;
        let mut read_any = false;
        let mut log = self.staged_log(ident, cursor.max(0) as u64);
        while let Some((e, bytes)) = log.next().await? {
            if !read_any && !self.log_continues(ident, &self.group, cursor, &e).await? {
                return Ok(0);
            }
            read_any = true;
            let events = decode_chunk(&bytes)?;
            // A schema change starts its entry (the pipeline stages it
            // so). Commit the rows before it — written under the old
            // schema — before applying it: a crash in between then
            // re-reads this entry, and applying the change again is a
            // no-op. Within a transaction (DDL mid-transaction) the rows
            // so far can only be staged as a step.
            if events.first().is_some_and(|e| e.op == Op::Relation) {
                if is_tx_boundary(unit.buf.last(), events.first()) {
                    folded += log.alongside(self.commit_unit(ident, &mut unit)).await?;
                } else {
                    log.alongside(self.prepare_step(ident, &mut unit)).await?;
                }
            }
            if !unit.buf.is_empty() && unit.buf.len() + events.len() > self.batch_rows {
                // A full step. At a transaction boundary the unit can end
                // here: it does once it holds `STEPS_PER_COMMIT` steps, or
                // the cycle has read its budget.
                let ends =
                    unit.steps.len() + 1 >= STEPS_PER_COMMIT || events_read >= self.cycle_rows;
                if ends && is_tx_boundary(unit.buf.last(), events.first()) {
                    folded += log.alongside(self.commit_unit(ident, &mut unit)).await?;
                    if events_read >= self.cycle_rows {
                        // Leave this entry for the next cycle.
                        self.backlogged = true;
                        break;
                    }
                } else {
                    // Stage what's buffered as a step and keep going: more
                    // steps for this commit, or a transaction spans this
                    // boundary.
                    log.alongside(self.prepare_step(ident, &mut unit)).await?;
                }
            }
            events_read += events.len();
            if unit.start_offset.is_none() {
                log.alongside(self.begin_unit(ident, &mut unit, e.start_offset))
                    .await?;
            }
            log.alongside(self.buffer_entry(ident, &mut unit, events))
                .await?;
            unit.end_offset = Some(e.end_offset);
        }
        // Nothing may wait on the reads ahead from here: drop them.
        drop(log);

        if !read_any {
            // No new events for this table — but a marker may have
            // landed in coord that this table is now eligible to
            // emit (because it has nothing pending past the
            // marker's commit_lsn). Ask the coord; emit if any
            // pending markers pass the eligibility check.
            if self.meta_marker.is_some() {
                self.emit_pending_markers(ident, cursor).await?;
            }
            return Ok(0);
        }
        // The end of the claimed log is always a transaction boundary:
        // claims hold whole transactions.
        folded += self.commit_unit(ident, &mut unit).await?;
        Ok(folded)
    }

    /// Start `unit` at the log entry at offset `start`, before applying
    /// any of it — its schema changes apply as they're read: check the
    /// catalog still holds what was committed to it
    /// ([`Self::check_catalog_current`]), catch the FileIndex up with other
    /// processes' commits, and check that no commit already applied the log
    /// from here. One that did, whose cursor update never happened, would be
    /// applied twice — against the rows and schema it changed.
    async fn begin_unit(&mut self, ident: &TableIdent, unit: &mut Unit, start: u64) -> Result<()> {
        unit.start_offset = Some(start);
        self.check_catalog_current(ident, &self.unit_group(unit))
            .await?;
        // The index is untouched since `index_at`.
        let applied = self.sync_file_index(ident).await?;
        if let Some(&end) = applied.get(&self.unit_group(unit)) {
            if end > start {
                return Err(MaterializerError::AlreadyApplied { end });
            }
        }
        Ok(())
    }

    /// Fail with [`MaterializerError::CatalogBehind`] if the catalog's
    /// record of `group`'s commits to `ident` trails the highest offset the
    /// coordinator has one committed at: the table is as it was before
    /// commits that landed, restored from a backup or recreated, and
    /// applying the log on from the cursor would skip them. A cursor alone
    /// can't tell — a unit with nothing to commit moves it past what
    /// `log-ends` records — so this goes by `committed_offset`.
    ///
    /// The catalog is read past the cache: restoring it bumps no table
    /// epoch, so a cached table would show the commits for up to the TTL,
    /// and a unit committed within it would land on the restored table.
    async fn check_catalog_current(&self, ident: &TableIdent, group: &str) -> Result<()> {
        let Some(committed) = self.coord.committed_offset(group, ident).await? else {
            return Ok(());
        };
        let recorded = self
            .catalog
            .uncached()
            .load_table(ident)
            .await?
            .and_then(|meta| meta.log_ends.get(group).copied());
        if recorded.is_none_or(|end| end < committed) {
            return Err(MaterializerError::CatalogBehind {
                table: ident.clone(),
                group: group.to_string(),
                recorded,
                committed,
            });
        }
        Ok(())
    }

    /// Fold the buffered events into one snapshot step: upload its data
    /// and equality-delete files and add the step to `unit`. FileIndex,
    /// caught up with other processes' commits as the unit began
    /// ([`Self::begin_unit`]), is updated now, as if committed, so later
    /// steps of the same unit promote re-inserts and resolve TOAST against
    /// these rows; [`Self::commit_unit`] rebuilds it if the commit fails.
    async fn prepare_step(&mut self, ident: &TableIdent, unit: &mut Unit) -> Result<()> {
        let events = std::mem::take(&mut unit.buf);
        if events.is_empty() {
            return Ok(());
        }
        // Observability stats come from the raw events, before the fold
        // collapses them to one row per PK.
        for e in &events {
            unit.max_lsn = unit.max_lsn.max(e.lsn.0 as i64);
            unit.max_source_ts_micros = unit.max_source_ts_micros.max(e.commit_ts.0);
            if let Some(x) = e.xid {
                unit.xids.insert(x);
            }
        }

        // Expand any TRUNCATE events into per-PK deletes of every key the
        // table holds. A `TRUNCATE` in PG drops every row; in Iceberg we
        // model that as one equality-delete per known PK so the next
        // snapshot's MoR reads return zero rows. Subsequent same-tx
        // INSERTs survive the fold's last-write-wins on the same PK.
        let truncated = match events.iter().any(|e| e.op == Op::Truncate) {
            true => self.table_keys(ident).await?,
            false => Vec::new(),
        };
        let entry = self
            .tables
            .get(ident)
            .ok_or_else(|| MaterializerError::UnknownTable(ident.clone()))?;
        let events = expand_truncates(events, &truncated, &entry.schema);

        // Fold + TOAST + re-insert. Pre-fetch any prior data files needed
        // for TOAST resolution; that's cheap when no UPDATE has unchanged_cols.
        let (mut folded, sources) = fold_events_with_sources(events, &entry.pk_cols);
        let prior_paths = collect_toast_paths(&folded, &entry.file_index, &entry.pk_cols);
        let prior_rows_by_path = self.fetch_prior_rows(&prior_paths, &entry.schema).await?;
        resolve_unchanged_cols(
            &mut folded,
            &entry.pk_cols,
            &entry.file_index,
            &prior_rows_by_path,
        )?;
        promote_re_inserts(&mut folded, &entry.file_index, &entry.pk_cols);
        if folded.is_empty() {
            return Ok(());
        }
        unit.folded += folded.len();
        // A v3 table's deletes are deletion vectors: where each row an
        // update or delete replaces is — its file and position — before
        // the index takes this step's rows. A row continuing one keeps
        // its id (row lineage).
        let v3 = entry.format_version == FormatVersion::V3;
        let replaced: Vec<PkKey> = match v3 {
            true => folded
                .iter()
                .filter(|r| r.op != Op::Insert)
                .map(|r| PkKey::from_row(&r.row, &entry.pk_cols))
                .collect(),
            false => Vec::new(),
        };
        let mut row_ids = HashMap::new();
        if v3 {
            let found = self.delete_rows(ident, unit, &replaced).await?;
            let entry = self.tables.get(ident).expect("checked above");
            let continued: Vec<(PkKey, &Replaced)> = folded
                .iter()
                .zip(&sources)
                .filter(|(r, _)| r.op != Op::Delete)
                .filter_map(|(r, source)| {
                    let at = found.get(source.as_ref()?)?;
                    Some((PkKey::from_row(&r.row, &entry.pk_cols), at))
                })
                .collect();
            row_ids = self.row_ids(ident, unit, continued).await?;
        }
        let entry = self.tables.get(ident).expect("checked above");

        // Prepare + upload. Output is one parquet file per (partition,
        // kind) — for unpartitioned tables that's a single file per kind.
        // The writer consults FileIndex for tier-2 resolution of
        // partition tuples on `Delete` rows whose row payload doesn't
        // carry the partition source columns.
        let prepared_files = match v3 {
            true => entry
                .writer
                .prepare_data(&folded, &entry.file_index, &row_ids)?,
            false => entry.writer.prepare(&folded, &entry.file_index)?,
        };
        let pk_field_ids = entry.writer.pk_field_ids();

        // Track per-data-file which PKs ended up where, so the FileIndex
        // update below points at the right partition file.
        let mut data_files: Vec<DataFile> = Vec::with_capacity(prepared_files.data.len());
        #[allow(clippy::type_complexity)]
        let mut data_pk_groups: Vec<(
            String,
            Vec<PkKey>,
            Vec<pg2iceberg_core::PartitionLiteral>,
            StoredRowIds,
            u64,
        )> = Vec::with_capacity(prepared_files.data.len());
        let mut deleted_pks: Vec<PkKey> = replaced;

        // The step's files, uploaded together below.
        let mut uploads: Vec<(String, Bytes)> =
            Vec::with_capacity(prepared_files.data.len() + prepared_files.equality_deletes.len());
        for chunk in prepared_files.data {
            let segment =
                render_partition_segment(&entry.schema.partition_spec, &chunk.partition_values);
            let path = self.namer.next_path(ident, "data", &segment).await;
            let byte_size = chunk.chunk.bytes.len() as u64;
            uploads.push((path.clone(), chunk.chunk.bytes));
            data_files.push(DataFile {
                path: path.clone(),
                record_count: chunk.chunk.record_count,
                byte_size,
                equality_field_ids: vec![],
                partition_values: chunk.partition_values.clone(),
                sequence_number: None,
                first_row_id: None,
            });
            data_pk_groups.push((
                path,
                chunk.pk_keys,
                chunk.partition_values,
                chunk.row_ids,
                byte_size,
            ));
        }

        let mut delete_files: Vec<DataFile> =
            Vec::with_capacity(prepared_files.equality_deletes.len());
        for chunk in prepared_files.equality_deletes {
            let segment =
                render_partition_segment(&entry.schema.partition_spec, &chunk.partition_values);
            let path = self.namer.next_path(ident, "eq-delete", &segment).await;
            let byte_size = chunk.chunk.bytes.len() as u64;
            uploads.push((path.clone(), chunk.chunk.bytes));
            delete_files.push(DataFile {
                path,
                record_count: chunk.chunk.record_count,
                byte_size,
                equality_field_ids: pk_field_ids.clone(),
                partition_values: chunk.partition_values,
                sequence_number: None,
                first_row_id: None,
            });
            deleted_pks.extend(chunk.pk_keys);
        }
        // Its uploads stay unreferenced until the unit commits.
        if !uploads.is_empty() && !unit.writing {
            let since_ms = now_ms(self.clock.as_deref());
            self.coord
                .begin_write(ident, Self::unit_writer(unit), since_ms)
                .await?;
            unit.writing = true;
        }
        let blob_store = &self.blob_store;
        stream::iter(uploads)
            .map(|(path, bytes)| {
                let blob_store = blob_store.clone();
                async move { blob_store.put(&path, bytes).await }
            })
            .buffer_unordered(STEP_UPLOADS)
            .try_collect::<Vec<()>>()
            .await?;

        let entry_mut = self.tables.get_mut(ident).expect("checked above");
        // Removed PKs first (so a later add for the same PK overrides cleanly).
        entry_mut.file_index.remove_pks(&deleted_pks);
        for (path, pks, partition_values, row_ids, size) in data_pk_groups {
            entry_mut
                .file_index
                .add_file(path.clone(), pks, partition_values);
            entry_mut.file_index.store_row_ids(&path, row_ids);
            entry_mut.file_index.set_size(&path, size);
        }
        unit.steps.push(PreparedCommit {
            ident: ident.clone(),
            data_files,
            equality_deletes: delete_files,
            deletion_vectors: Vec::new(),
            removed_deletion_vectors: Vec::new(),
        });
        Ok(())
    }

    /// Commit every step of `unit` as one atomic table update, then
    /// advance the cursor past it. Returns rows folded.
    async fn commit_unit(&mut self, ident: &TableIdent, unit: &mut Unit) -> Result<usize> {
        // Nothing read: nothing to commit, and no span for it.
        if unit.end_offset.is_none() && !unit.direct {
            return self.commit(ident, unit).await;
        }
        let span = crate::work_span!(
            "materializer.commit",
            table = %ident,
            rows = Empty,
            data_files = Empty,
            delete_files = Empty,
            bytes = Empty,
            snapshot = Empty,
        );
        let out = self.commit(ident, unit).instrument(span.clone()).await;
        crate::spans::record_outcome(&span, &out);
        out
    }

    async fn commit(&mut self, ident: &TableIdent, unit: &mut Unit) -> Result<usize> {
        self.prepare_step(ident, unit).await?;
        let mut unit = std::mem::take(unit);
        unit.steps = snapshot_steps(unit.steps);
        // How far it read the log: not at all, for rows read straight
        // from Postgres.
        let log_end = match unit.end_offset {
            None if !unit.direct => return Ok(0),
            end => end,
        };
        let vectors = self.write_vectors(ident, &mut unit).await?;
        let files = || unit.steps.iter().flat_map(|s| s.data_files.iter());
        let data_files_count = files().count() as i32;
        let delete_files_count = unit
            .steps
            .iter()
            .map(|s| s.equality_deletes.len() + s.deletion_vectors.len())
            .sum::<usize>() as i32;
        let bytes_written: i64 = unit
            .steps
            .iter()
            .flat_map(|s| s.data_files.iter().chain(s.equality_deletes.iter()))
            .map(|f| f.byte_size as i64)
            .sum::<i64>()
            + vectors.first().map_or(0, |dv| dv.byte_size as i64);

        let span = tracing::Span::current();
        span.record("rows", unit.folded);
        span.record("data_files", data_files_count);
        span.record("delete_files", delete_files_count);
        span.record("bytes", bytes_written);

        // The commit adds one snapshot per step: each has files.
        let snapshots = unit.steps.iter().filter(|s| !s.is_empty()).count() as i64;

        let group = self.unit_group(&unit);
        let log_range = log_end.map(|end| LogRange {
            group: group.clone(),
            start: unit.start_offset.unwrap_or(end),
            end,
        });

        // The data files it adds, in order: on a v3 table, they take the
        // row ids its snapshot assigns in that order.
        let added: Vec<(String, u64)> = unit
            .steps
            .iter()
            .flat_map(|s| &s.data_files)
            .map(|f| (f.path.clone(), f.record_count))
            .collect();

        // Commit catalog snapshots — durability gate.
        let started_micros = now_micros();
        let has_steps = !unit.steps.is_empty();
        let writer = unit.writing.then(|| Self::unit_writer(&unit));
        // Whether the catalog records the unit's log range as applied now:
        // it does when a commit had files to add. A unit with none moves
        // the cursor alone.
        let mut recorded = false;
        let committed = if unit.steps.is_empty() {
            None
        } else {
            let committed = self
                .catalog
                .commit_snapshots(unit.steps, log_range, unit.remove_properties)
                .await;
            // Its files are the table's now, or orphans.
            if let Some(writer) = writer {
                end_write(self.coord.as_ref(), ident, writer).await;
            }
            match committed {
                Ok(meta) => {
                    // FileIndex holds the steps on top of `index_at`; their
                    // snapshots must follow it directly, or another process
                    // committed in between.
                    let entry = self.tables.get_mut(ident).expect("checked by caller");
                    let expected = match snapshots {
                        0 => entry.index_at,
                        n => Some(entry.index_at.unwrap_or(0) + n),
                    };
                    if let Some(id) = meta.current_snapshot_id {
                        span.record("snapshot", id);
                    }
                    recorded = log_end.is_some_and(|end| {
                        meta.log_ends
                            .get(&group)
                            .is_some_and(|applied| *applied >= end)
                    });
                    if meta.current_snapshot_id == expected {
                        entry.index_at = expected;
                        for dv in vectors {
                            entry.file_index.set_deletion_vector(dv);
                        }
                        if let Some(range) = meta.row_range {
                            learn_added_row_ids(&mut entry.file_index, range, &added);
                        }
                    } else {
                        self.rebuild_file_index(ident).await?;
                    }
                    Some(meta)
                }
                Err(e) => {
                    // FileIndex already reflects the uncommitted steps;
                    // restore it to the catalog's truth before surfacing
                    // the error, so a retry doesn't fold against rows that
                    // never landed.
                    self.rebuild_file_index(ident).await?;
                    // Unless they did, the response lost: then carry on as
                    // committed, rather than fail and have the next cycle
                    // find out. (Rows read straight from Postgres record
                    // no log range to tell by: they're read again.)
                    let Some(end_offset) = log_end else {
                        return Err(table_changed(e));
                    };
                    let applied = self
                        .catalog
                        .load_table(ident)
                        .await?
                        .and_then(|meta| meta.log_ends.get(&group).copied());
                    if applied.is_none_or(|end| end < end_offset) {
                        return Err(table_changed(e));
                    }
                    tracing::warn!(error = %e, table = %ident, "commit reported failure but landed");
                    recorded = true;
                    None
                }
            }
        };
        let commit_duration_micros = now_micros() - started_micros;
        let commit_duration_ms = commit_duration_micros / 1000;

        // Advance cursor only after commit success.
        if let Some(end_offset) = log_end {
            // What the catalog holds is checked against it as the next
            // unit begins ([`Self::begin_unit`]).
            if recorded {
                self.coord
                    .set_committed_cursor(&group, ident, end_offset as i64)
                    .await?;
            } else {
                self.coord
                    .set_cursor(&group, ident, end_offset as i64)
                    .await?;
            }
            if !unit.snapshot {
                if let Some(entry) = self.tables.get_mut(ident) {
                    entry.cursor = end_offset as i64;
                }
            }
        }

        // Blue-green meta-marker emission. After cursor + FileIndex are
        // durable, query the coord for any pending markers covered by
        // this unit's LSN window. Writes `(uuid, table_name, snapshot_id)`
        // rows to the meta-marker Iceberg table — that's the per-instance
        // audit trail for blue-green replica diffing. Pass the *new*
        // cursor so the coord's eligibility check considers everything we
        // just committed as processed.
        // (Snapshot rows carry no markers; their cursor isn't this one.)
        if let (Some(end_offset), true) = (log_end, self.meta_marker.is_some() && !unit.snapshot) {
            self.emit_pending_markers(ident, end_offset as i64).await?;
        }

        // Control-plane meta `commits` row + flush. Best-effort: a
        // meta-flush failure is logged but doesn't roll back the
        // user-table commit (already durable above).
        if let (Some(meta), true) = (&committed, self.meta_recorder.is_some()) {
            let snap_id = meta.current_snapshot_id.unwrap_or(0);
            self.record_flush(FlushStats {
                ts_micros: started_micros,
                worker_id: String::new(),
                table_name: format!("{}", ident),
                mode: "logical".into(),
                snapshot_id: snap_id,
                sequence_number: snap_id,
                lsn: unit.max_lsn,
                rows: unit.folded as i64,
                bytes: bytes_written,
                duration_ms: commit_duration_ms,
                data_files: data_files_count,
                delete_files: delete_files_count,
                max_source_ts_micros: unit.max_source_ts_micros,
                schema_id: 0,
                tx_count: unit.xids.len() as i32,
                pg2iceberg_commit_sha: String::new(),
            });
            if let Err(e) = self.flush_meta().await {
                tracing::warn!(
                    error = %e,
                    table = %ident,
                    "flush_meta failed; data commit was successful"
                );
            }
        }

        let table = ident.to_string();
        let table_labels = labels([("table", &table)]);
        self.metrics.counter(
            names::MATERIALIZER_ROWS_TOTAL,
            &table_labels,
            unit.folded as u64,
        );
        if has_steps {
            // Committed, or landed despite the error.
            self.metrics.histogram(
                names::MATERIALIZER_COMMIT_DURATION,
                &Labels::new(),
                commit_duration_micros.max(0) as f64 / 1e6,
            );
            self.metrics
                .counter(names::MATERIALIZER_COMMITS_TOTAL, &table_labels, 1);
            for (kind, n) in [("data", data_files_count), ("delete", delete_files_count)] {
                let l = labels([("table", &table), ("kind", kind)]);
                self.metrics
                    .counter(names::MATERIALIZER_FILES_TOTAL, &l, n as u64);
            }
            self.metrics.counter(
                names::MATERIALIZER_BYTES_TOTAL,
                &table_labels,
                bytes_written as u64,
            );
        }
        // Snapshot rows carry no commit time.
        if unit.max_source_ts_micros > 0 {
            self.metrics.gauge(
                names::MATERIALIZER_SOURCE_TIMESTAMP,
                &table_labels,
                unit.max_source_ts_micros as f64 / 1e6,
            );
        }
        Ok(unit.folded)
    }

    /// Record in `unit` the rows of a v3 table `keys` replace — updated or
    /// deleted — at their files' positions. A key the index holds is where
    /// it says. One it may hold in an evicted file is found by reading the
    /// files that may hold it, newest first: its row is where no delete
    /// holds its position. One it surely doesn't hold is nowhere: its row
    /// is new. Returns where each key's row was found.
    async fn delete_rows(
        &self,
        ident: &TableIdent,
        unit: &mut Unit,
        keys: &[PkKey],
    ) -> Result<HashMap<PkKey, Replaced>> {
        let entry = self.tables.get(ident).expect("checked by caller");
        let index = &entry.file_index;
        let mut found: Vec<(&PkKey, String, u64)> = Vec::new();
        let mut evicted: Vec<(&PkKey, Vec<String>)> = Vec::new();
        for key in keys {
            match index.locate(key) {
                Some((path, at)) => found.push((key, path.to_string(), at as u64)),
                None => {
                    let files: Vec<String> = index
                        .candidates(key)
                        .into_iter()
                        .map(str::to_string)
                        .collect();
                    if !files.is_empty() {
                        evicted.push((key, files));
                    }
                }
            }
        }
        let files: BTreeSet<String> = found
            .iter()
            .map(|(_, path, _)| path.clone())
            .chain(evicted.iter().flat_map(|(_, files)| files.iter().cloned()))
            .collect();
        self.pend_vectors(ident, unit, files).await?;
        let mut replaced = HashMap::with_capacity(keys.len());
        for (key, path, at) in found {
            unit.vectors
                .get_mut(&path)
                .expect("pended above")
                .delete(at);
            replaced.insert(
                key.clone(),
                Replaced {
                    path,
                    position: at,
                    read: None,
                },
            );
        }
        if evicted.is_empty() {
            return Ok(replaced);
        }
        // Where the keys looked for are in each file that may hold them.
        let mut wanted: BTreeMap<&str, HashSet<&PkKey>> = BTreeMap::new();
        for (key, files) in &evicted {
            for f in files {
                wanted.entry(f.as_str()).or_default().insert(*key);
            }
        }
        let entry = self.tables.get(ident).expect("checked by caller");
        let pk_schema: Vec<ColumnSchema> = entry
            .pk_cols
            .iter()
            .filter_map(|pk| entry.schema.columns.iter().find(|c| c.name == pk.0))
            .cloned()
            .collect();
        // Each file read in part: of its key and row id columns, the pages
        // that may hold the keys.
        // (Each read made before any runs: a stream's closure over
        // borrowed items, held across an await, isn't `Send` to rustc.)
        let reads: Vec<_> = wanted
            .iter()
            .map(|(&path, keys)| {
                let file = self.partial_file(&entry.file_index, path);
                let pk_schema = &pk_schema;
                async move {
                    let found = file.await?.find(pk_schema, keys, self.batch_rows).await?;
                    Ok::<_, MaterializerError>((path, found))
                }
            })
            .collect();
        let reads: Vec<(&str, Vec<partial::Found>)> = stream::iter(reads)
            .buffer_unordered(EVICTED_READS)
            .try_collect()
            .await?;
        #[allow(clippy::type_complexity)]
        let mut held: HashMap<(&str, &PkKey), Vec<(u64, Option<i64>)>> = HashMap::new();
        for (path, found) in reads {
            let keys = &wanted[path];
            for (key, at, row_id) in found {
                let key = *keys.get(&key).expect("found what it looked for");
                held.entry((path, key)).or_default().push((at, row_id));
            }
        }
        for (key, files) in &evicted {
            for f in files {
                let vector = unit.vectors.get_mut(f).expect("pended above");
                let live = held
                    .get(&(f.as_str(), *key))
                    .and_then(|at| at.iter().find(|(at, _)| !vector.positions.contains(*at)));
                if let Some(&(at, row_id)) = live {
                    vector.delete(at);
                    replaced.insert(
                        (*key).clone(),
                        Replaced {
                            path: f.clone(),
                            position: at,
                            read: Some(row_id),
                        },
                    );
                    break;
                }
            }
        }
        Ok(replaced)
    }

    /// The row ids of a v3 table's rows `continued` — each by its key,
    /// with where the row it continues was: the id that row had, which an
    /// update keeps (row lineage). Its file stores it, or it's the file's
    /// first row id plus its position. A row of a file `unit` wrote, not
    /// committed yet, has only the id the file stores: the rest take
    /// theirs as the unit commits. So does one whose file the table's
    /// catalog gave no first row id — not yet, since the table's upgrade
    /// to v3.
    async fn row_ids(
        &mut self,
        ident: &TableIdent,
        unit: &Unit,
        continued: Vec<(PkKey, &Replaced)>,
    ) -> Result<HashMap<PkKey, i64>> {
        if continued.is_empty() {
            return Ok(HashMap::new());
        }
        // What each row's file stores of its id, as the index knows it —
        // or the read that found the row. One of a file it doesn't know
        // whole (evicted, its keys added again) is read from the file.
        let index = &self
            .tables
            .get(ident)
            .expect("checked by caller")
            .file_index;
        let mut known: Vec<(PkKey, &Replaced, Option<RowId>)> = continued
            .into_iter()
            .map(|(key, at)| {
                let id = match at.read {
                    Some(Some(id)) => Some(RowId::Stored(id)),
                    Some(None) => Some(RowId::Inherited),
                    None => index.row_id(&at.path, at.position as u32),
                };
                (key, at, id)
            })
            .collect();
        // Per file, the positions of rows whose ids it doesn't know: read
        // in part, just those.
        let mut unknown: BTreeMap<&str, BTreeSet<u64>> = BTreeMap::new();
        for (_, at, id) in &known {
            if id.is_none() {
                unknown
                    .entry(at.path.as_str())
                    .or_default()
                    .insert(at.position);
            }
        }
        let this = &*self;
        let reads: Vec<_> = unknown
            .iter()
            .map(|(&path, positions)| {
                let file = this.partial_file(index, path);
                async move {
                    let positions: Vec<u64> = positions.iter().copied().collect();
                    let ids = file.await?.row_ids(&positions, this.batch_rows).await?;
                    let ids: HashMap<u64, Option<i64>> = positions.into_iter().zip(ids).collect();
                    Ok::<_, MaterializerError>((path, ids))
                }
            })
            .collect();
        let reads: Vec<(&str, HashMap<u64, Option<i64>>)> = stream::iter(reads)
            .buffer_unordered(EVICTED_READS)
            .try_collect()
            .await?;
        let stored: HashMap<&str, HashMap<u64, Option<i64>>> = reads.into_iter().collect();
        for (_, at, id) in &mut known {
            if id.is_none() {
                *id = Some(match stored[at.path.as_str()][&at.position] {
                    Some(stored) => RowId::Stored(stored),
                    None => RowId::Inherited,
                });
            }
        }
        // A committed file's first row id the index didn't learn as it took
        // the file in — or that the catalog gave it later: one the table
        // held as it was upgraded gets one at its next commit.
        let pending: BTreeSet<&str> = unit
            .steps
            .iter()
            .flat_map(|s| s.data_files.iter().map(|f| f.path.as_str()))
            .collect();
        let inherited = known
            .iter()
            .filter(|(_, at, id)| {
                *id == Some(RowId::Inherited) && !pending.contains(at.path.as_str())
            })
            .map(|(_, at, _)| at.path.as_str());
        if !index.without_first_row_id(inherited).is_empty() {
            self.learn_first_row_ids(ident).await?;
        }
        let index = &self
            .tables
            .get(ident)
            .expect("checked by caller")
            .file_index;
        // (A file not committed has none.)
        Ok(known
            .into_iter()
            .filter_map(|(key, at, id)| {
                let id = match id.expect("known or read above") {
                    RowId::Stored(id) => id,
                    RowId::Inherited => index.first_row_id(&at.path)? + at.position as i64,
                };
                Some((key, id))
            })
            .collect())
    }

    /// Data file `path` of a table whose index is `index`, opened to read
    /// in part — read whole, if the index doesn't know its size.
    async fn partial_file(&self, index: &FileIndex, path: &str) -> Result<PartialFile> {
        Ok(match index.size(path) {
            Some(size) => PartialFile::open(self.blob_store.clone(), path, size).await?,
            None => PartialFile::whole(self.blob_store.get(path).await?)?,
        })
    }

    /// Learn, from the table's history, the first row ids of the data
    /// files the index holds without one known.
    async fn learn_first_row_ids(&mut self, ident: &TableIdent) -> Result<()> {
        let snapshots = self.catalog.snapshots(ident).await?;
        let index = &mut self
            .tables
            .get_mut(ident)
            .expect("checked by caller")
            .file_index;
        for df in snapshots.iter().flat_map(|s| &s.data_files) {
            if let Some(first) = df.first_row_id {
                index.set_first_row_id(&df.path, first);
            }
        }
        Ok(())
    }

    /// Start `unit`'s vector of each of `files` it has none of yet: the
    /// file's live vector's positions, as the index knows it.
    async fn pend_vectors(
        &self,
        ident: &TableIdent,
        unit: &mut Unit,
        files: BTreeSet<String>,
    ) -> Result<()> {
        let index = &self
            .tables
            .get(ident)
            .expect("checked by caller")
            .file_index;
        let starts: Vec<(
            String,
            Option<DeletionVector>,
            Vec<pg2iceberg_core::PartitionLiteral>,
        )> = files
            .into_iter()
            .filter(|f| !unit.vectors.contains_key(f))
            .map(|f| {
                let replaces = index.deletion_vector(&f).cloned();
                let partition_values = index.partition_values(&f).unwrap_or_default().to_vec();
                (f, replaces, partition_values)
            })
            .collect();
        let blob_store = self.blob_store.clone();
        let started: Vec<(String, PendingVector)> = stream::iter(starts)
            .map(|(file, replaces, partition_values)| {
                let blob_store = blob_store.clone();
                async move {
                    let positions = match &replaces {
                        Some(dv) => read_deletion_vector(blob_store.as_ref(), dv).await?,
                        None => Positions::new(),
                    };
                    let vector = PendingVector {
                        replaces,
                        positions,
                        partition_values,
                        deletes: false,
                    };
                    Ok::<_, StreamError>((file, vector))
                }
            })
            .buffered(READ_AHEAD)
            .try_collect()
            .await?;
        unit.vectors.extend(started);
        Ok(())
    }

    /// Write `unit`'s deletion vectors — of each data file it deleted rows
    /// of: the positions its vector had, and those — in one Puffin file,
    /// and put them on its snapshot, replacing the vectors they had. A v3
    /// table's commit is one snapshot: its vectors apply to its own rows
    /// too. Returns them.
    async fn write_vectors(
        &mut self,
        ident: &TableIdent,
        unit: &mut Unit,
    ) -> Result<Vec<DeletionVector>> {
        let pending: Vec<(String, PendingVector)> = std::mem::take(&mut unit.vectors)
            .into_iter()
            .filter(|(_, v)| v.deletes)
            .collect();
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        if unit.steps.len() > 1 {
            return Err(MaterializerError::Catalog(IcebergError::Other(format!(
                "{ident}: deletion vectors for a commit of {} snapshots",
                unit.steps.len()
            ))));
        }
        let mut puffin = PuffinWriter::new();
        let places: Vec<(u64, u64)> = pending
            .iter()
            .map(|(file, v)| puffin.add(file, &v.positions))
            .collect();
        let bytes = puffin.finish();
        let byte_size = bytes.len() as u64;
        let path = self.namer.next_path(ident, "dv", "").await;
        // It stays unreferenced until the unit commits.
        if !unit.writing {
            let since_ms = now_ms(self.clock.as_deref());
            self.coord
                .begin_write(ident, Self::unit_writer(unit), since_ms)
                .await?;
            unit.writing = true;
        }
        self.blob_store.put(&path, bytes).await?;
        let mut vectors = Vec::with_capacity(pending.len());
        let mut replaced = Vec::new();
        for ((file, v), (offset, length)) in pending.into_iter().zip(places) {
            replaced.extend(v.replaces.as_ref().map(DeletionVector::key));
            vectors.push(DeletionVector {
                path: path.clone(),
                byte_size,
                offset,
                length,
                referenced_data_file: file,
                cardinality: v.positions.len(),
                partition_values: v.partition_values,
                sequence_number: None,
            });
        }
        if unit.steps.is_empty() {
            unit.steps.push(PreparedCommit::empty(ident.clone()));
        }
        let step = unit.steps.last_mut().expect("one at least");
        step.deletion_vectors = vectors.clone();
        step.removed_deletion_vectors = replaced;
        Ok(vectors)
    }

    async fn rebuild_file_index(&mut self, ident: &TableIdent) -> Result<()> {
        let entry = self.tables.get_mut(ident).expect("checked by caller");
        entry.file_index = entry.file_index.cleared();
        entry.index_at = None;
        self.catch_up_file_index(ident).await
    }

    /// Catch the table's FileIndex up with commits this materializer
    /// didn't make, or didn't learn the outcome of: the worker that owned
    /// the table before it, a `compact` job, a commit whose response was
    /// lost. The index must be untouched since `index_at`. Returns the
    /// table's [`TableMetadata::log_ends`](pg2iceberg_iceberg::TableMetadata::log_ends).
    async fn sync_file_index(&mut self, ident: &TableIdent) -> Result<BTreeMap<String, u64>> {
        let meta = self.catalog.load_table(ident).await?;
        let current = meta.as_ref().and_then(|m| m.current_snapshot_id);
        if let Some(meta) = &meta {
            self.sync_schema(ident, &meta.schema);
            // Upgraded by another engine, maybe.
            let entry = self.tables.get_mut(ident).expect("checked by caller");
            entry.format_version = meta.format_version;
        }
        let log_ends = meta.map(|m| m.log_ends).unwrap_or_default();
        let entry = self.tables.get(ident).expect("checked by caller");
        if current != entry.index_at {
            self.catch_up_file_index(ident).await?;
        }
        Ok(log_ends)
    }

    /// Take up the table's columns as the catalog has them, if another
    /// process changed them — a worker that applied a schema change this
    /// one didn't read. Written with the old columns, a column's values
    /// would land in whichever field had its name.
    fn sync_schema(&mut self, ident: &TableIdent, catalog: &TableSchema) {
        let entry = self.tables.get_mut(ident).expect("checked by caller");
        if entry.schema.columns != catalog.columns {
            entry.schema.columns = catalog.columns.clone();
            entry.writer = TableWriter::new(entry.schema.clone());
        }
    }

    async fn catch_up_file_index(&mut self, ident: &TableIdent) -> Result<()> {
        let entry = self.tables.get_mut(ident).expect("checked by caller");
        entry.index_at = catch_up_from_catalog(
            &mut entry.file_index,
            entry.index_at,
            self.catalog.as_ref(),
            self.blob_store.as_ref(),
            ident,
            &entry.schema,
            &entry.pk_cols,
        )
        .await
        .map_err(|e| MaterializerError::Catalog(IcebergError::Other(e.to_string())))?;
        Ok(())
    }

    /// Emit meta-marker rows for any pending markers eligible for
    /// `user_table` given its current `cursor` (see
    /// [`Coordinator::pending_markers_for_table`] for the
    /// eligibility rule). Idempotent across crashes/replays via
    /// `coord.record_marker_emitted`. No-op if marker mode is off.
    /// Returns the number of meta-marker rows written.
    pub async fn emit_pending_markers(
        &mut self,
        user_table: &TableIdent,
        cursor: i64,
    ) -> Result<usize> {
        let pending = self
            .coord
            .pending_markers_for_table(user_table, cursor)
            .await?;
        if pending.is_empty() {
            return Ok(0);
        }
        let meta = match &mut self.meta_marker {
            Some(m) => m,
            None => return Ok(0),
        };

        // Look up the *user* table's current snapshot id — that's
        // the value that goes into each meta-marker row, pointing
        // at the snapshot blue/green should be diffed at.
        let user_meta = self
            .catalog
            .load_table(user_table)
            .await?
            .ok_or_else(|| MaterializerError::UnknownTable(user_table.clone()))?;
        let snapshot_id = user_meta.current_snapshot_id.unwrap_or(0);

        // Build one row per pending marker. PK is `(uuid,
        // table_name)`, so duplicates between cycles dedup at
        // read-time via merge-on-read.
        let table_name_str = format!("{}", user_table);
        let rows: Vec<MaterializedRow> = pending
            .iter()
            .map(|m| {
                let mut row: Row = Row::new();
                row.insert(ColumnName("uuid".into()), PgValue::Text(m.uuid.clone()));
                row.insert(
                    ColumnName("table_name".into()),
                    PgValue::Text(table_name_str.clone()),
                );
                row.insert(ColumnName("snapshot_id".into()), PgValue::Int8(snapshot_id));
                MaterializedRow {
                    op: Op::Insert,
                    row,
                    unchanged_cols: Vec::new(),
                    unchanged_from: None,
                }
            })
            .collect();

        // Stage + commit to the meta-marker Iceberg table.
        let prepared = meta.writer.prepare(&rows, &meta.file_index)?;
        let mut data_files: Vec<DataFile> = Vec::with_capacity(prepared.data.len());
        for chunk in prepared.data {
            // Marker meta-table is unpartitioned (the schema has no
            // partition spec), so the segment is always empty.
            let path = self
                .namer
                .next_path(&meta.schema.ident, "meta-marker", "")
                .await;
            let byte_size = chunk.chunk.bytes.len() as u64;
            self.blob_store
                .put(&path, Bytes::clone(&chunk.chunk.bytes))
                .await?;
            data_files.push(DataFile {
                path,
                record_count: chunk.chunk.record_count,
                byte_size,
                equality_field_ids: vec![],
                partition_values: chunk.partition_values,
                sequence_number: None,
                first_row_id: None,
            });
        }
        // Re-emission of an already-emitted marker would conflict on
        // the (uuid, table_name) PK. We rely on `record_marker_emitted`
        // dedup in the coord to prevent that, but the materializer's
        // PK-keyed equality-delete dedup also catches it on read if
        // a write slips through.
        self.catalog
            .commit_snapshot(PreparedCommit {
                ident: meta.schema.ident.clone(),
                data_files,
                equality_deletes: Vec::new(),
                deletion_vectors: Vec::new(),
                removed_deletion_vectors: Vec::new(),
            })
            .await?;
        for m in &pending {
            self.coord
                .record_marker_emitted(&m.uuid, user_table)
                .await?;
        }
        Ok(pending.len())
    }

    /// The table's staged log past offset `after`, read ahead.
    fn staged_log(&self, ident: &TableIdent, after: u64) -> StagedLog {
        StagedLog::new(
            self.coord.clone(),
            self.blob_store.clone(),
            ident.clone(),
            after,
        )
    }

    async fn fetch_prior_rows(
        &self,
        paths: &BTreeSet<String>,
        schema: &TableSchema,
    ) -> Result<BTreeMap<String, Vec<Row>>> {
        let blob_store = &self.blob_store;
        let files: Vec<(String, Bytes)> = stream::iter(paths.iter().cloned())
            .map(|path| {
                let blob_store = blob_store.clone();
                async move {
                    let bytes = blob_store.get(&path).await?;
                    Ok::<_, StreamError>((path, bytes))
                }
            })
            .buffer_unordered(READ_AHEAD)
            .try_collect()
            .await?;
        files
            .into_iter()
            .map(|(path, bytes)| Ok((path, read_data_file(&bytes, &schema.columns)?)))
            .collect()
    }
}

/// Most times a cycle prepares a table's commit again after it conflicts
/// with the table ([`MaterializerError::TableChanged`]).
const TABLE_CHANGED_RETRIES: usize = 3;

/// `e`, a commit's failure: a conflict — the catalog's checks of the
/// commit against the table as it is, which its transaction doesn't
/// retry — says the table changed under it
/// ([`MaterializerError::TableChanged`]).
fn table_changed(e: IcebergError) -> MaterializerError {
    match e {
        IcebergError::Conflict(why) => MaterializerError::TableChanged(why),
        e => e.into(),
    }
}

/// Wall-clock micros since unix epoch. Used by meta-table rows for
/// `ts` / `last_flush_at`. We don't read this from a `Clock` trait
/// because the meta tables are observability-only — drift between
/// `Clock`-driven test time and wall-clock here is acceptable.
/// Seconds since `started` ([`now_micros`]).
fn seconds_since(started: i64) -> f64 {
    (now_micros() - started).max(0) as f64 / 1e6
}

/// Milliseconds since unix epoch by `clock`, or the system's.
fn now_ms(clock: Option<&dyn Clock>) -> i64 {
    clock.map_or_else(now_micros, |c| c.now().0) / 1000
}

/// End `writer`'s write in flight on `table` ([`Coordinator::end_write`]).
/// Failing, the write stays recorded until the writer's next one ends:
/// orphan cleanup keeps more meanwhile, never less.
async fn end_write(coord: &dyn Coordinator, table: &TableIdent, writer: &str) {
    if let Err(e) = coord.end_write(table, writer).await {
        tracing::warn!(error = %e, table = %table, writer, "end the write in flight");
    }
}

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0)
}

/// Drop `ident`'s log before the lowest of `groups`' cursors — the consumer
/// group's, which the schema serves alone ([`Coordinator::claim_group`]) —
/// and delete the files those entries staged: they're applied, and nothing
/// reads them again. The entry at the cursor stays, so the log still shows
/// where it's applied to. At most
/// [`TRUNCATE_BATCH`] entries at once, past `log_start`, where it was
/// truncated to before. Returns where it's truncated to now, unless it
/// left some for next time. Best effort: what this leaves the next one
/// drops — but for files whose delete failed, which stay behind.
async fn truncate_log(
    (coord, blob_store, standby): (&dyn Coordinator, &dyn BlobStore, &dyn Standby),
    ident: &TableIdent,
    groups: &[String],
    log_start: i64,
) -> Option<i64> {
    let cursors = match coord.table_cursors(ident).await {
        Ok(cursors) => cursors,
        Err(e) => {
            tracing::warn!(table = %ident, error = %e, "can't truncate the staged log");
            return None;
        }
    };
    let keep_from = cursors
        .into_iter()
        .filter(|(group, _)| groups.contains(group))
        .map(|(_, cursor)| cursor)
        .min()?;
    if keep_from <= log_start.max(0) {
        // None to drop.
        return Some(log_start.max(0));
    }
    // Entries ending before `keep_from`.
    let before = (keep_from - 1) as u64;
    let paths = match coord.truncate_log(ident, before, TRUNCATE_BATCH).await {
        Ok(paths) => paths,
        Err(e) => {
            tracing::warn!(table = %ident, error = %e, "can't truncate the staged log");
            return None;
        }
    };
    let all = paths.len() < TRUNCATE_BATCH;
    // Deleted once the standby has the truncation: a failover losing it
    // leaves the entries in the log, and their files with them.
    if let Err(e) = standby.settle().await {
        tracing::warn!(
            table = %ident,
            files = paths.len(),
            error = %e,
            "staged files the log no longer holds stay behind"
        );
        return None;
    }
    let deleted: Vec<std::result::Result<(), StreamError>> = stream::iter(paths)
        .map(|path| async move { blob_store.delete(&path).await })
        .buffer_unordered(STAGED_DELETES)
        .collect()
        .await;
    let failed: Vec<StreamError> = deleted.into_iter().filter_map(|d| d.err()).collect();
    if let Some(e) = failed.first() {
        tracing::warn!(
            table = %ident,
            failed = failed.len(),
            error = %e,
            "can't delete staged files the log no longer holds; they stay behind"
        );
    }
    all.then_some(keep_from)
}

/// Expand `Op::Truncate` events into per-PK `Op::Delete` events of
/// `keys`, every key the table holds ([`Materializer::table_keys`]).
/// Mirrors PG's TRUNCATE semantics: every row known to Iceberg right now
/// is wiped, so the materializer emits an equality-delete for each — and
/// the events before it in this step, rows the FileIndex doesn't hold
/// yet, are dropped. (Earlier steps of the unit are in the FileIndex
/// already.)
///
/// Subsequent post-truncate Insert/Update events for the same PK
/// will overwrite the synthetic Delete during the fold (last-write-
/// wins keyed by PK). PKs not touched post-truncate stay as Delete.
///
/// The Truncate sentinel events are dropped from the output — they
/// have no row payload of their own and the writer would reject
/// them.
/// Learn the first row ids of `added`, the data files — each with its
/// record count — of a commit whose snapshot assigned the row ids
/// `range`: if it assigned just theirs, they took them in order.
/// Otherwise it gave some to files the table held without (its first
/// commit since its upgrade), and theirs are learned when needed.
fn learn_added_row_ids(
    index: &mut FileIndex,
    range: pg2iceberg_iceberg::RowRange,
    added: &[(String, u64)],
) {
    if added.iter().map(|(_, rows)| rows).sum::<u64>() != range.rows {
        return;
    }
    let mut next = range.first_row_id;
    for (path, rows) in added {
        index.set_first_row_id(path, next);
        next += *rows as i64;
    }
}

fn expand_truncates(events: Vec<MatEvent>, keys: &[PkKey], schema: &TableSchema) -> Vec<MatEvent> {
    if !events.iter().any(|e| e.op == Op::Truncate) {
        return events;
    }
    let mut out: Vec<MatEvent> = Vec::with_capacity(events.len() + keys.len());
    for evt in events {
        if evt.op != Op::Truncate {
            out.push(evt);
            continue;
        }
        out.clear();
        // Decode each PK key back into a PK-only Row, over the PK
        // columns in the order every key was built from (`pk_cols`).
        // Keys that don't fit (shouldn't happen — FileIndex stores what
        // `PkKey::from_row` produces) are skipped rather than crashing
        // the cycle.
        let pk_schema: Vec<ColumnSchema> = schema.primary_key_columns().cloned().collect();
        for pk in keys {
            let Some(row) = pk.to_row(&pk_schema) else {
                continue;
            };
            out.push(MatEvent {
                op: Op::Delete,
                lsn: evt.lsn,
                commit_ts: evt.commit_ts,
                xid: evt.xid,
                unchanged_cols: Vec::new(),
                moved_from: None,
                row,
            });
        }
        // Drop the Truncate sentinel itself — its expansion is in `out`.
    }
    out
}

/// The files to fetch to resolve `rows`' unchanged TOAST columns
/// ([`toast_files`]).
fn collect_toast_paths(
    rows: &[MaterializedRow],
    file_index: &FileIndex,
    pk_cols: &[ColumnName],
) -> BTreeSet<String> {
    let mut paths = BTreeSet::new();
    for r in rows {
        if r.unchanged_cols.is_empty() || r.op == Op::Delete {
            continue;
        }
        paths.extend(
            toast_files(r, pk_cols, file_index)
                .into_iter()
                .map(str::to_string),
        );
    }
    paths
}

// LogEntry is unused publicly here; suppress dead-import lint by re-exporting
// for users that want the materializer + raw log-entry struct in one go.
pub use pg2iceberg_coord::LogEntry as MaterializerLogEntry;

#[allow(dead_code)]
fn _hint(_: LogEntry) {}

#[cfg(test)]
mod tests {
    use super::*;

    /// The default budget holds about 7 million keys, as it did before
    /// the index took each row's position: the map's table grows in
    /// powers of two, so 4 bytes more a key can halve what a budget holds.
    #[test]
    fn the_default_index_budget_holds_7_million_keys() {
        let capacity = FileIndex::with_memory(DEFAULT_PK_INDEX_MEMORY).key_capacity();
        assert!(capacity >= 7_000_000, "{capacity}");
    }
}
