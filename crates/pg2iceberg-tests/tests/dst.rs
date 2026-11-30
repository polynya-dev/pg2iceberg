//! Deterministic Simulation Test (DST) harness for the logical-replication
//! pipeline + materializer.
//!
//! For each randomly-generated workload, runs:
//!
//!   SimPostgres → SimReplicationStream → Pipeline.process → Sink → codec
//!     → MemoryBlobStore → MemoryCoordinator → CoordCommitReceipt → flushed_lsn
//!     → Materializer.cycle → fold → resolve_unchanged_cols → promote_re_inserts
//!     → TableWriter.prepare → MemoryCatalog.commit_snapshot → set_cursor
//!
//! Then asserts the plan §9 invariants:
//!
//! 1. Every `log_index.s3_path` resolves in the blob store.
//! 2. Per-table offsets are contiguous (start_i == end_{i-1}, first start = 0).
//! 3. `pipeline.flushed_lsn ≤ slot.confirmed_flush_lsn` after every ack.
//! 4. Staged events == committed WAL events (filtered to publication, sorted
//!    by LSN). This is the "no lost commits / no phantom commits" check.
//! 5. **PG ground truth == Iceberg materialized state at quiescence.** This
//!    is the headline correctness property of pg2iceberg: after a workload
//!    runs through the entire stack, `read_table(SimPostgres)` and
//!    `read_materialized_state(MemoryCatalog)` must be byte-equal (sorted
//!    by PK).
//! 6. **No WAL retention at quiescence:** `slot.confirmed_flush_lsn` ==
//!    end of WAL, even when the tail only touched unpublished tables.
//!
//! Workload generator interleaves `MaterializerCycle` with the pipeline
//! steps so the proptest exercises pipeline/materializer ordering, and
//! `CrashAndRestart` models pipeline-process crashes between flushes.
//!
//! `RestartMaterializer` crashes the materializer too: a new instance
//! rebuilds its FileIndex from catalog history, and must never reuse a
//! file path a committed snapshot references (the sim blob store refuses
//! overwrites).
//!
//! `Expire` and `CleanupOrphans` are the two halves of `maintain`.
//! Expiry drops snapshot metadata, never table state, so PG == Iceberg
//! is checked against the table as a query engine reads it
//! (`pg2iceberg_sim::oracle`: the table's real live files, columns by
//! field id, deletes scoped by partition and sequence number), and
//! invariant 12 checks that `Catalog::snapshots`, which the FileIndex
//! rebuild, compaction, orphan cleanup and `verify` replay, still matches
//! it.
//!
//! In `MANAGED` cases the catalog maintains the table too, as S3 Tables,
//! R2 Data Catalog and Glue do: it compacts it (as Iceberg's Java rewrite
//! does), expires its snapshots and deletes what only expired ones held,
//! and drops delete files nothing is left for. Its commits come from
//! another engine — nothing of pg2iceberg's in them, no pg2iceberg
//! process told — and pg2iceberg leaves that maintenance to it
//! (invariant 17) but keeps delete files from piling up (18).
//!
//! Every writer records the files it uploads and hasn't committed as a
//! write in flight, which orphan cleanup keeps — the DST runs it just
//! before a commit (`CleanupOrphansMidCommit`) — and ends it once it
//! commits or gives them up (19).
//!
//! In `FORMAT_V3` cases the tables are Iceberg v3 — created so, or
//! upgraded by another engine — whose row lineage
//! gives every row an id (`_row_id`) and the sequence number of the
//! commit that last changed it (`_last_updated_sequence_number`). Every
//! live row has both, and no two rows share an id (invariant 20); a
//! commit that only moves rows — anyone's compaction, a removal of
//! delete files — keeps each row's (21). A row's lineage follows the
//! source row (26): an update — of its key too — keeps its id and takes
//! the sequence number of the commit applying it; a row deleted and
//! inserted again is another row, with a new id.
//!
//! pg2iceberg deletes the rows of a v3 table through deletion vectors —
//! bitmaps of the positions deleted from one data file, as blobs in Puffin
//! files — and never adds equality deletes to one (invariant 24), which
//! v4 forbids. Each vector is as the spec has them (25): one per data file
//! at most, in its partition and at a sequence number no lower, deleting
//! only rows the file has, gone with the file, and described by its Puffin
//! file's footer just as its manifest entry says. The oracle reads them
//! with a decoder of its own (`pg2iceberg_sim::deletion_vector`).
//!
//! In `OWN_FORMAT` cases the first table has a format version of its own
//! (`tables[].iceberg.format_version`), the one the sink's isn't, so one
//! pipeline writes a v2 table and a v3 one. pg2iceberg creates each in the
//! version configured for it, and changes neither's after (invariant 27).
//!
//! The staged log keeps only what's left to apply, and the entry each
//! table's cursor sits at the end of: the materializer drops the rest from
//! `log_index`, and deletes their files (22) — never an entry Iceberg
//! hasn't committed past, checked after every step (23). Staging is
//! checked against every entry ever claimed
//! (`MemoryCoordinator::claimed_log`) and every file ever staged
//! (`Archive`), truncated or not.
//!
//! Each case runs on the sims or — under the `integration` feature — on
//! production's catalog and blob store (`IcebergRustCatalog` over
//! iceberg-rust's memory catalog, `ObjectStoreBlobStore` over
//! object_store's `InMemory`), so their translation layers are exercised
//! too.

use pg2iceberg_coord::schema::CoordSchema;
use pg2iceberg_coord::Coordinator;
use pg2iceberg_core::typemap::{IcebergType, PgType};
use pg2iceberg_core::{
    ColumnName, ColumnSchema, Namespace, Op, PgValue, Row, TableIdent, TableSchema, Timestamp,
};
use pg2iceberg_iceberg::CompactionConfig;
use pg2iceberg_iceberg::{
    Catalog, LogRange, PreparedCommit, PreparedCompaction, SchemaChange, Snapshot, TableMetadata,
};
use pg2iceberg_logical::materializer::{writers, MaterializerNamer, UuidMaterializerNamer};
use pg2iceberg_logical::pipeline::CounterBlobNamer;
use pg2iceberg_logical::{
    replication_start_lsn, CachingCatalog, Maintenance, Materializer, Pipeline,
};
use pg2iceberg_pg::DecodedMessage;
use pg2iceberg_sim::blob::{Archive, MemoryBlobStore};
use pg2iceberg_sim::catalog::MemoryCatalog;
use pg2iceberg_sim::clock::TestClock;
use pg2iceberg_sim::coord::MemoryCoordinator;
use pg2iceberg_sim::id::SeqIdGen;
use pg2iceberg_sim::oracle::{
    check_deletion_vectors, engine_read, engine_read_lineage, live_files_from_history, Content,
    LiveFile,
};
use pg2iceberg_sim::pgoutput::ReplicaIdentity;
use pg2iceberg_sim::postgres::{SimPostgres, SimReplicationStream};
use pg2iceberg_snapshot::Snapshotter;
use pg2iceberg_stream::codec::decode_chunk;
use pg2iceberg_stream::{object_key, BlobStore};
use pollster::block_on;
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

const TABLE_NAME: &str = "orders";
const PUB: &str = "pub1";
const SLOT: &str = "slot1";
/// Rows the pipeline may buffer before it must stage them. Tiny so
/// ordinary workloads produce transactions that span many chunks.
const FLUSH_ROWS: usize = 3;
/// Bound on change events held in memory, and on rows per staged
/// object: a not-yet-staged transaction tail plus committed rows
/// awaiting a flush, each below `FLUSH_ROWS`.
const MAX_BUFFERED_ROWS: usize = 2 * FLUSH_ROWS;
/// Materializer batch limit. Tiny so a large transaction spans several
/// batches — it must still become visible in one step (invariant 10).
const MAT_BATCH: usize = 2;

fn ident() -> TableIdent {
    TableIdent {
        namespace: Namespace(vec!["public".into()]),
        name: TABLE_NAME.into(),
    }
}

fn schema() -> TableSchema {
    TableSchema {
        ident: ident(),
        columns: vec![
            ColumnSchema {
                name: "id".into(),
                field_id: 1,
                ty: IcebergType::Int,
                nullable: false,
                is_primary_key: true,
            },
            // Stands in for a TOASTed column: `ToastUpdate` and `ChangePk`
            // leave it unchanged, so pgoutput sends a marker, not a value.
            // Ahead of `qty`, so dropping it renumbers `qty` for anything
            // that numbers columns by position.
            ColumnSchema {
                name: "note".into(),
                field_id: 2,
                ty: IcebergType::String,
                nullable: true,
                is_primary_key: false,
            },
            ColumnSchema {
                name: "qty".into(),
                field_id: 3,
                ty: IcebergType::Int,
                nullable: false,
                is_primary_key: false,
            },
        ],
        // Partitioned by a non-key column, so an UPDATE can move a row
        // between partitions and a DELETE's key alone doesn't name one.
        partition_spec: if PARTITIONED.get() {
            vec![pg2iceberg_core::partition::PartitionField {
                source_column: "qty".into(),
                name: "qty_trunc".into(),
                transform: pg2iceberg_core::partition::Transform::Truncate(50),
            }]
        } else {
            Vec::new()
        },
        pg_schema: None,
    }
}

thread_local! {
    /// Whether this case's `id` column is a Postgres `smallint`. Its
    /// events carry `Int2`, but Iceberg stores it as `int`, so rows read
    /// back from data files carry `Int4`: anything keyed by PK must treat
    /// the two as the same key.
    static SMALLINT_PK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn id_value(id: i32) -> PgValue {
    if SMALLINT_PK.get() {
        PgValue::Int2(id.try_into().expect("DST ids fit in smallint"))
    } else {
        PgValue::Int4(id)
    }
}

/// A source row as Iceberg stores it (`smallint` → `int`), for
/// comparing PG state with materialized state.
fn stored(row: Row) -> Row {
    row.into_iter()
        .map(|(c, v)| match v {
            PgValue::Int2(n) => (c, PgValue::Int4(n.into())),
            v => (c, v),
        })
        .collect()
}

fn stored_rows(rows: Vec<Row>) -> Vec<Row> {
    rows.into_iter().map(stored).collect()
}

fn row(id: i32, qty: i32) -> Row {
    let mut r = Row::new();
    r.insert(ColumnName("id".into()), id_value(id));
    r.insert(ColumnName("qty".into()), PgValue::Int4(qty));
    if NOTE_PRESENT.get() {
        r.insert(note(), PgValue::Text(format!("note-{id}-{qty}")));
    }
    r
}

/// The table's schema as production discovers it at startup: the source
/// table's current columns, field ids numbered by position
/// (`discover.rs`), plus the configured partition spec.
fn discovered_schema(db: &SimPostgres) -> TableSchema {
    let current = db.table_schema(&ident()).expect("source table");
    TableSchema {
        columns: current
            .columns
            .into_iter()
            .enumerate()
            .map(|(i, c)| ColumnSchema {
                field_id: i as i32 + 1,
                ..c
            })
            .collect(),
        ..schema()
    }
}

/// `rows` restricted to the source table's current columns (a column
/// a row lacks reads as NULL): Iceberg keeps dropped columns, and a row
/// written before a column existed doesn't carry it.
fn on_source_columns(db: &SimPostgres, rows: Vec<Row>) -> Vec<Row> {
    let cols: Vec<String> = db
        .table_schema(&ident())
        .expect("source table")
        .columns
        .into_iter()
        .map(|c| c.name)
        .collect();
    on_columns(&cols, rows)
}

/// `rows` on just `cols`, NULL where a row lacks one.
fn on_columns(cols: &[String], rows: Vec<Row>) -> Vec<Row> {
    rows.into_iter()
        .map(|r| {
            cols.iter()
                .map(|c| {
                    let c = ColumnName(c.clone());
                    let v = r.get(&c).cloned().unwrap_or(PgValue::Null);
                    (c, v)
                })
                .collect()
        })
        .collect()
}

fn other_pg_ident() -> TableIdent {
    TableIdent {
        namespace: Namespace(vec!["sales".into()]),
        name: if SECOND_TABLE.get() == 2 {
            "returns".into()
        } else {
            TABLE_NAME.into()
        },
    }
}

/// The second table's Iceberg name, mapped the way
/// `TableConfig::iceberg_ident` maps it: with `sink.namespace` set, the
/// PG schema is replaced and the table name kept. (Two tables mapped to
/// one name is a config error.)
fn other_ident() -> TableIdent {
    if SECOND_TABLE.get() == 2 {
        TableIdent {
            namespace: Namespace(vec!["public".into()]),
            name: "returns".into(),
        }
    } else {
        other_pg_ident()
    }
}

fn other_pg_schema() -> TableSchema {
    TableSchema {
        ident: other_pg_ident(),
        partition_spec: Vec::new(),
        ..schema()
    }
}

fn other_schema() -> TableSchema {
    TableSchema {
        ident: other_ident(),
        pg_schema: Some("sales".into()),
        partition_spec: Vec::new(),
        ..schema()
    }
}

fn other_row(id: i32, qty: i32) -> Row {
    Row::from([
        (ColumnName("id".into()), PgValue::Int4(id)),
        (ColumnName("qty".into()), PgValue::Int4(qty)),
        (note(), PgValue::Text(format!("sales-{id}-{qty}"))),
    ])
}

/// The publication's tables.
fn published() -> Vec<TableIdent> {
    let mut t = vec![ident()];
    if SECOND_TABLE.get() > 0 {
        t.push(other_pg_ident());
    }
    t
}

/// Register the second table with a materializer, as the lifecycle
/// does: its Iceberg schema, and its PG name's translation.
fn register_other(m: &mut Materializer<AuditedCatalog>) {
    if SECOND_TABLE.get() > 0 {
        block_on(m.register_table(other_schema())).unwrap();
    }
}

/// `note`'s default, when `AddNoteWithDefault` adds it.
const DEFAULT_NOTE: &str = "dflt";

fn note() -> ColumnName {
    ColumnName("note".into())
}

/// A table outside the publication. Its WAL never reaches the
/// pipeline, so it models every write the slot must not stay pinned
/// behind: other app tables, other databases on the cluster, and
/// pg2iceberg's own coord writes.
fn noise_ident() -> TableIdent {
    TableIdent {
        namespace: Namespace(vec!["public".into()]),
        name: "noise".into(),
    }
}

fn noise_schema() -> TableSchema {
    TableSchema {
        ident: noise_ident(),
        ..schema()
    }
}

fn pk_only(id: i32) -> Row {
    let mut r = Row::new();
    r.insert(ColumnName("id".into()), id_value(id));
    r
}

// ---------- workload model ----------

#[derive(Clone, Debug)]
enum Step {
    /// `BEGIN; INSERT id, qty; COMMIT` — skipped if `id` already exists.
    Insert {
        id: i32,
        qty: i32,
    },
    /// `BEGIN; UPDATE id SET qty=N; COMMIT` — skipped if `id` is missing.
    Update {
        id: i32,
        qty: i32,
    },
    /// `UPDATE id SET qty=N` leaving the TOASTed `note` alone, so pgoutput
    /// sends an unchanged marker for it — skipped if `id` is missing.
    ToastUpdate {
        id: i32,
        qty: i32,
    },
    /// `UPDATE SET id=to WHERE id=from`, optionally with `note` TOASTed
    /// (unchanged marker) — skipped unless `from` exists and `to` doesn't.
    ChangePk {
        from: i32,
        to: i32,
        toast: bool,
    },
    /// `BEGIN; DELETE id; COMMIT` — skipped if `id` is missing.
    Delete {
        id: i32,
    },
    /// `BEGIN; INSERT id, qty; ROLLBACK`. Exercises the rollback path.
    RollbackInsert {
        id: i32,
        qty: i32,
    },
    /// `BEGIN; TRUNCATE; [INSERT id, qty;] COMMIT` — with the insert, the
    /// full-reload pattern. Rows written since the last materializer
    /// cycle share a fold step with the TRUNCATE.
    Truncate {
        reinsert: Option<(i32, i32)>,
    },
    /// `TRUNCATE orders, other` — one statement, so one WAL record and
    /// one pgoutput message naming both tables. Needs the second table.
    TruncateBoth,
    /// Something that invalidates the tables' relation cache entries
    /// without changing them (`CREATE INDEX`, `ANALYZE`): pgoutput resends
    /// each table's Relation, unchanged, before its next change.
    Invalidate,
    /// `BEGIN; INSERT INTO noise ...; COMMIT` — WAL for a table outside
    /// the publication. pgoutput skips the whole transaction, so only a
    /// keepalive tells the pipeline it can ack past it.
    UnpublishedWrite {
        qty: i32,
    },
    /// One transaction that updates every live row and inserts `inserts`
    /// fresh ones — routinely bigger than `FLUSH_ROWS`, so it must be
    /// staged in chunks.
    BigTx {
        inserts: usize,
        qty: i32,
    },
    /// Process at most `n` replication messages; may stop mid-transaction.
    DrivePartial {
        n: usize,
    },
    /// A flush tick + ack without draining the stream first.
    FlushTick,
    /// `DriveFlush` whose claim lands but whose slot ack doesn't: the
    /// process dies in between, and the next start replays from the
    /// slot what it already staged.
    DriveFlushWithoutAck,
    /// Hard crash: no drain, flush, or ack. Pipeline memory and any
    /// staged-but-unclaimed objects are lost; the slot replays from
    /// `restart_lsn`.
    CrashMidStream,
    /// The replication connection drops (Postgres restarts, the network
    /// cuts it, the walsender is terminated) and the lifecycle reopens
    /// the stream in-process: the pipeline's session is reset, the rest
    /// of it — and everything else — carries on.
    Reconnect,
    /// Drive replication + flush + ack: a complete pipeline cycle.
    DriveFlush,
    /// Run one materializer cycle for every registered table.
    MaterializerCycle,
    /// `DriveFlush` followed by dropping the pipeline + stream and rebuilding
    /// from the slot's `restart_lsn`. The coord, blob_store, catalog, and
    /// materializer (with its in-memory FileIndex) survive — those represent
    /// durable storage and the parallel materializer worker process. Phase
    /// 8.5 will extend this to also crash the materializer.
    CrashAndRestart,
    /// Materializer-process crash: a new materializer — fresh file namer,
    /// FileIndex rebuilt from the catalog — over the same durable coord,
    /// catalog, and blob store.
    RestartMaterializer,
    /// One compaction pass with an input budget so small it rewrites a
    /// single dirty file (or two clean ones) at a time, leaving older
    /// deletes and the rest of the table for later passes.
    Compact,
    /// An insert into the second table (`SECOND_TABLE`).
    OtherInsert {
        id: i32,
        qty: i32,
    },
    OtherUpdate {
        id: i32,
        qty: i32,
    },
    OtherDelete {
        id: i32,
    },
    /// Worker "b" runs a cycle (distributed mode).
    OtherWorkerCycle,
    /// Time moves past the heartbeat TTL: a worker that doesn't cycle
    /// next loses its tables to the one that does.
    ClockTick,
    /// Backfill one chunk (one row) of the initial snapshot, read as of
    /// the snapshot's LSN — rows may have changed since.
    BackfillChunk,
    /// `ALTER TABLE DROP COLUMN note` — Iceberg keeps it, renamed out of
    /// the way.
    DropNote,
    /// `ALTER TABLE ADD COLUMN note text` — a new column that happens to
    /// reuse a dropped one's name; its old values must not come back.
    AddNote,
    /// `ALTER TABLE ADD COLUMN note text DEFAULT 'dflt'`: rows already in
    /// the table read `'dflt'` — Postgres stores the value once instead of
    /// writing it into them, so the WAL carries nothing for them.
    AddNoteWithDefault,
    /// Another process (a `pg2iceberg compact` job) plans a compaction
    /// pass and writes its output files, but doesn't commit yet.
    ExternalCompactPlan,
    /// That process commits the pass it planned — after whatever happened
    /// to the table in between.
    ExternalCompactCommit,
    /// That process commits the pass while the materializer's next commit
    /// is in flight, which then lands on top of it (iceberg-rust retries a
    /// commit that lost the race).
    ExternalCompactMidCommit,
    /// The materializer's own compaction, as `run` compacts: a pass
    /// planned and written on a task of its own
    /// ([`Materializer::compaction_job`]) while cycles go on — held until
    /// `BackgroundCompactCommit`.
    BackgroundCompactPlan,
    /// The materializer commits the pass it holds, after the cycles
    /// meanwhile: rows they deleted from its inputs are still in its
    /// outputs.
    BackgroundCompactCommit,
    /// The next catalog commit applies, then reports failure (its
    /// response is lost). The materializer must not lose or duplicate
    /// anything when it retries.
    LoseCommitResponse,
    /// The materializer process dies after a catalog commit lands, before
    /// it records its cursor: the restarted one reads the log from the
    /// old cursor, and must not apply what landed again.
    CrashAfterCommit,
    /// `maintain`'s first half: expire every snapshot but the current
    /// one. Readers still see the whole table; the files those snapshots
    /// added stay live.
    Expire,
    /// `maintain`'s second half: delete every blob in the table's
    /// directory that the table doesn't reference, with no grace period.
    CleanupOrphans,
    /// `maintain`, a process of its own, cleans up orphans just before the
    /// next commit — data or compaction: what that commit adds is uploaded
    /// and not yet referenced.
    CleanupOrphansMidCommit,
    /// A managed catalog's own compaction (`MANAGED` cases only) plans a
    /// pass and writes its output files next to pg2iceberg's, as the
    /// table's location holds both, but doesn't commit yet. As Iceberg's
    /// Java rewrite does: it rewrites data files and leaves delete files
    /// alone, and its outputs keep the sequence number of the snapshot it
    /// read — or, with `own_sequence_number`, take the commit's, which it
    /// then refuses should a delete file land in between.
    CatalogCompactPlan {
        own_sequence_number: bool,
    },
    /// The catalog commits that pass — telling no pg2iceberg process.
    CatalogCompactCommit,
    /// The catalog commits that pass while the materializer's next commit
    /// is in flight, which then lands on top of it.
    CatalogCompactMidCommit,
    /// The catalog expires every snapshot but the current one, and deletes
    /// the files only the expired ones held.
    CatalogExpire,
    /// The catalog drops the delete files no data file is left for them to
    /// apply to, in a `delete` snapshot.
    CatalogRemoveDanglingDeletes,
    /// In `V3_UPGRADED` cases, another engine upgrades the tables to v3
    /// now, whatever they hold, if it hasn't yet.
    UpgradeToV3,
    /// In `V3_UPGRADED` cases, another engine upgrades the tables to v3
    /// while the materializer's next commit is in flight: what it prepared
    /// for a v2 table lands on a v3 one.
    UpgradeToV3MidCommit,
}

fn step_strategy() -> impl Strategy<Value = Step> {
    // Small id space so collisions / valid Update / valid Delete are common.
    let id = 1i32..=6;
    let qty = 0i32..=100;
    prop_oneof![
        5 => (id.clone(), qty.clone()).prop_map(|(id, qty)| Step::Insert { id, qty }),
        3 => (id.clone(), qty.clone()).prop_map(|(id, qty)| Step::Update { id, qty }),
        2 => (id.clone(), qty.clone()).prop_map(|(id, qty)| Step::ToastUpdate { id, qty }),
        1 => (id.clone(), id.clone(), any::<bool>())
            .prop_map(|(from, to, toast)| Step::ChangePk { from, to, toast }),
        2 => id.clone().prop_map(|id| Step::Delete { id }),
        1 => (id.clone(), qty.clone()).prop_map(|(id, qty)| Step::RollbackInsert { id, qty }),
        1 => prop::option::of((id.clone(), qty.clone()))
            .prop_map(|reinsert| Step::Truncate { reinsert }),
        1 => Just(Step::TruncateBoth),
        1 => Just(Step::Invalidate),
        3 => qty.clone().prop_map(|qty| Step::UnpublishedWrite { qty }),
        2 => (1usize..=8, qty.clone()).prop_map(|(inserts, qty)| Step::BigTx { inserts, qty }),
        2 => (1usize..=6).prop_map(|n| Step::DrivePartial { n }),
        1 => Just(Step::FlushTick),
        1 => Just(Step::DriveFlushWithoutAck),
        1 => Just(Step::CrashMidStream),
        1 => Just(Step::Reconnect),
        3 => Just(Step::DriveFlush),
        2 => Just(Step::MaterializerCycle),
        1 => Just(Step::CrashAndRestart),
        1 => Just(Step::RestartMaterializer),
        2 => Just(Step::Compact),
        1 => Just(Step::Expire),
        1 => Just(Step::CleanupOrphansMidCommit),
        1 => Just(Step::LoseCommitResponse),
        1 => Just(Step::CrashAfterCommit),
        2 => Just(Step::BackfillChunk),
        2 => Just(Step::OtherWorkerCycle),
        2 => (id.clone(), qty.clone()).prop_map(|(id, qty)| Step::OtherInsert { id, qty }),
        1 => (id.clone(), qty.clone()).prop_map(|(id, qty)| Step::OtherUpdate { id, qty }),
        1 => id.clone().prop_map(|id| Step::OtherDelete { id }),
        1 => Just(Step::ClockTick),
        1 => Just(Step::DropNote),
        1 => Just(Step::AddNote),
        1 => Just(Step::AddNoteWithDefault),
        2 => Just(Step::ExternalCompactPlan),
        2 => Just(Step::ExternalCompactCommit),
        1 => Just(Step::ExternalCompactMidCommit),
        2 => Just(Step::BackgroundCompactPlan),
        2 => Just(Step::BackgroundCompactCommit),
        1 => Just(Step::CleanupOrphans),
        2 => any::<bool>()
            .prop_map(|own_sequence_number| Step::CatalogCompactPlan { own_sequence_number }),
        2 => Just(Step::CatalogCompactCommit),
        1 => Just(Step::CatalogCompactMidCommit),
        1 => Just(Step::CatalogExpire),
        1 => Just(Step::CatalogRemoveDanglingDeletes),
        1 => Just(Step::UpgradeToV3),
        1 => Just(Step::UpgradeToV3MidCommit),
    ]
}

/// Half the cases under the `integration` feature — which builds
/// production's catalog, blob store and pgoutput decoder — none without.
fn integration_only() -> impl Strategy<Value = bool> {
    if cfg!(feature = "integration") {
        any::<bool>().boxed()
    } else {
        Just(false).boxed()
    }
}

fn workload() -> impl Strategy<Value = Vec<Step>> {
    prop::collection::vec(step_strategy(), 1..=24)
}

// ---------- harness ----------

/// The production file namer: a fresh instance per materializer
/// incarnation, drawing from the shared UUID sequence.
fn mat_namer(id_gen: &Arc<SeqIdGen>) -> Arc<dyn MaterializerNamer> {
    Arc::new(UuidMaterializerNamer::new(id_gen.clone(), MAT_PREFIX))
}

/// One bucket, laid out like production: staged WAL chunks and
/// materialized data files under separate prefixes. Orphan cleanup must
/// only ever touch the latter.
const STAGE_PREFIX: &str = "s3://warehouse/staged";
const MAT_PREFIX: &str = "s3://warehouse/materialized";

thread_local! {
    /// Whether this case runs on production's catalog and blob store.
    static PROD_BACKEND: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether this case's replication stream goes over the wire: the sim
    /// encodes pgoutput and production's decoder decodes it.
    static WIRE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether the source table has its `note` column right now (the
    /// workload can drop and re-add it).
    static NOTE_PRESENT: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    /// Whether `note` was added with a default since pg2iceberg last
    /// staged the stream (see `Step::DropNote`).
    static NOTE_DEFAULT_UNSTAGED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether this case starts with rows only an initial snapshot can
    /// deliver, backfilled chunk by chunk while changes stream in.
    static BACKFILL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether this case materializes with two distributed workers that
    /// hand the table back and forth as their heartbeats lapse.
    static DISTRIBUTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// A second table: 0 = none; 1 = `sales.orders`, the same name in
    /// another namespace, with `sink.namespace` unset (its Iceberg
    /// namespace is its PG schema); 2 = `sales.returns` with
    /// `sink.namespace = "public"`, which materializes it as
    /// `public.returns`.
    static SECOND_TABLE: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
    /// Whether this case's table is partitioned (by a non-key column).
    static PARTITIONED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether this case's table has Postgres's default replica identity
    /// (a DELETE sends only the key) rather than FULL.
    static DEFAULT_IDENTITY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether the catalog maintains the table itself — compacts it,
    /// expires its snapshots, drops its dangling deletes — as managed
    /// catalogs (S3 Tables, R2 Data Catalog, Glue) do. Its commits come
    /// from another engine: they carry nothing of pg2iceberg's, and no
    /// pg2iceberg process hears of them.
    static MANAGED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether this case's materializers hold a FileIndex of one key:
    /// past it, files are evicted, and keys found by reading them.
    static BOUNDED_INDEX: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether this case's tables are Iceberg v3, with row lineage:
    /// pg2iceberg creates them v3 (`sink.format_version`), unless
    /// `V3_UPGRADED`.
    static FORMAT_V3: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// With `FORMAT_V3`: pg2iceberg creates the tables v2, and another
    /// engine upgrades them to v3 while pg2iceberg runs, whatever they
    /// hold (`Step::UpgradeToV3`, or at quiescence) — tables pg2iceberg
    /// finds v3 whatever its setting.
    static V3_UPGRADED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Whether the first table has a format version of its own
    /// (`tables[].iceberg.format_version`): the one the sink's
    /// (`sink.format_version`) isn't. The second table takes the sink's,
    /// so the two are created in different versions.
    static OWN_FORMAT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The format version pg2iceberg creates this case's tables in, unless
/// one has its own (`OWN_FORMAT`).
fn sink_format_version() -> pg2iceberg_iceberg::FormatVersion {
    if FORMAT_V3.get() && !V3_UPGRADED.get() {
        pg2iceberg_iceberg::FormatVersion::V3
    } else {
        pg2iceberg_iceberg::FormatVersion::V2
    }
}

/// In `OWN_FORMAT` cases, the first table's own format version: the one
/// the sink's isn't.
fn own_format_version() -> Option<pg2iceberg_iceberg::FormatVersion> {
    use pg2iceberg_iceberg::FormatVersion;
    OWN_FORMAT.get().then(|| match sink_format_version() {
        FormatVersion::V2 => FormatVersion::V3,
        FormatVersion::V3 => FormatVersion::V2,
    })
}

/// The format version pg2iceberg creates `table` in: its own, if it has
/// one, else the sink's.
fn created_format_version(table: &TableIdent) -> pg2iceberg_iceberg::FormatVersion {
    match own_format_version() {
        Some(own) if *table == ident() => own,
        _ => sink_format_version(),
    }
}

/// A v3 table's rows by primary key, each with its `_row_id` and
/// `_last_updated_sequence_number`.
type Lineage = BTreeMap<pg2iceberg_iceberg::PkKey, (Row, i64, i64)>;

/// A FileIndex budget of one key (see `FileIndex::with_memory`): the
/// workloads' keys are a handful.
const TINY_INDEX_BYTES: usize = 64;

thread_local! {
    /// What this thread's materializers record (see [`metrics`]).
    static METRICS: Arc<pg2iceberg_core::InMemoryMetrics> =
        Arc::new(pg2iceberg_core::InMemoryMetrics::new());
}

/// The metrics this thread's materializers record.
fn metrics() -> Arc<pg2iceberg_core::InMemoryMetrics> {
    METRICS.with(Arc::clone)
}

/// A replication session on the wire: production's pgoutput decoding of
/// what the sim's walsender encodes.
#[cfg(feature = "integration")]
struct Wire {
    decoder: pg2iceberg_pg::prod::PgoutputDecoder,
    decoded: std::collections::VecDeque<DecodedMessage>,
}

#[cfg(feature = "integration")]
impl Wire {
    /// A fresh session, or none unless this case runs on the wire.
    fn for_case() -> Option<Self> {
        WIRE.get().then(|| Self {
            decoder: pg2iceberg_pg::prod::PgoutputDecoder::new(),
            decoded: Default::default(),
        })
    }

    fn next(&mut self, stream: &mut SimReplicationStream) -> Option<DecodedMessage> {
        loop {
            if let Some(m) = self.decoded.pop_front() {
                return Some(m);
            }
            match stream.recv_wire()? {
                pg2iceberg_sim::postgres::WireMessage::Pgoutput(bytes) => self.decoded.extend(
                    self.decoder
                        .decode(&bytes)
                        .expect("production decodes the sim's pgoutput"),
                ),
                pg2iceberg_sim::postgres::WireMessage::Keepalive {
                    wal_end,
                    reply_requested,
                } => {
                    return Some(DecodedMessage::Keepalive {
                        wal_end,
                        reply_requested,
                    })
                }
            }
        }
    }
}

/// Where the materialized table lives, and the oracle that reads it as
/// a query engine would.
#[derive(Clone)]
struct Storage {
    catalog: Arc<dyn Catalog>,
    blob: Arc<dyn BlobStore>,
    backend: Backend,
}

#[derive(Clone)]
enum Backend {
    Sim {
        catalog: Arc<MemoryCatalog>,
        blob: Arc<MemoryBlobStore>,
    },
    #[cfg(feature = "integration")]
    Prod {
        iceberg: Arc<iceberg::memory::MemoryCatalog>,
    },
}

impl Storage {
    fn for_case() -> Self {
        if PROD_BACKEND.get() {
            #[cfg(feature = "integration")]
            return prod_backend::storage();
        }
        Self::sim()
    }

    fn sim() -> Self {
        let mut catalog = MemoryCatalog::new().with_format_version(sink_format_version());
        if let Some(own) = own_format_version() {
            catalog = catalog.with_table_format_version(ident(), own);
        }
        let catalog = Arc::new(catalog);
        let blob = Arc::new(MemoryBlobStore::new());
        Self {
            catalog: catalog.clone(),
            blob: blob.clone(),
            backend: Backend::Sim { catalog, blob },
        }
    }

    /// The blob store's clock — what its files' `last_modified_ms` are by —
    /// for the processes to time their writes in flight by. `None`: the
    /// system's, as an object store's is.
    fn clock(&self) -> Option<Arc<dyn pg2iceberg_core::Clock>> {
        match &self.backend {
            Backend::Sim { blob, .. } => Some(Arc::new(BlobClock(blob.clone()))),
            #[cfg(feature = "integration")]
            Backend::Prod { .. } => None,
        }
    }

    /// Now, by [`Self::clock`], in milliseconds since unix epoch.
    fn now_ms(&self) -> i64 {
        match self.clock() {
            Some(clock) => clock.now().0 / 1000,
            None => std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64,
        }
    }

    /// The table as a query engine reads it, sorted by PK: ground truth
    /// for the invariants. See `pg2iceberg_sim::oracle`.
    async fn engine_rows(&self, ident: &TableIdent) -> Result<Vec<Row>, String> {
        let files = self.live_files(ident).await?;
        let schema = self
            .catalog
            .load_table(ident)
            .await
            .map_err(|e| format!("load_table: {e}"))?
            .ok_or_else(|| format!("no table {ident}"))?
            .schema;
        let mut rows = engine_read(self.blob.as_ref(), &schema, &files).await?;
        sort_by_pk(&mut rows);
        Ok(rows)
    }

    /// The table's live files, from its real state rather than
    /// `Catalog::snapshots`.
    async fn live_files(&self, ident: &TableIdent) -> Result<Vec<LiveFile>, String> {
        match &self.backend {
            Backend::Sim { catalog, .. } => Ok(live_files_from_history(&catalog.history(ident))),
            #[cfg(feature = "integration")]
            Backend::Prod { iceberg } => prod_backend::live_files(iceberg, ident).await,
        }
    }

    /// Whether `ident` is a v3 table — one with row lineage.
    async fn is_v3(&self, ident: &TableIdent) -> Result<bool, String> {
        let next_row_id = match &self.backend {
            Backend::Sim { catalog, .. } => catalog.next_row_id(ident),
            #[cfg(feature = "integration")]
            Backend::Prod { iceberg } => prod_backend::next_row_id(iceberg, ident).await?,
        };
        Ok(next_row_id.is_some())
    }

    /// Upgrade `ident`, which has no snapshots yet, to format v3.
    async fn upgrade_to_v3(&self, ident: &TableIdent) -> Result<(), String> {
        match &self.backend {
            Backend::Sim { catalog, .. } => catalog
                .upgrade_format_version(ident, pg2iceberg_iceberg::FormatVersion::V3)
                .map_err(|e| e.to_string()),
            #[cfg(feature = "integration")]
            Backend::Prod { iceberg } => prod_backend::upgrade_to_v3(iceberg, ident).await,
        }
    }

    /// The table's row lineage, if it's a v3 table: its rows, by primary
    /// key, each with its row id and last-updated sequence number.
    ///
    /// 20. Row lineage is whole: every live row of a v3 table has an id
    ///     and a last-updated sequence number, no two rows share an id,
    ///     and every id is below the table's next one — which the next
    ///     commit's rows take theirs from. (A table upgraded from v2
    ///     holds rows without, until its next commit gives them theirs.)
    ///     Rows without are left out.
    async fn lineage(&self, ident: &TableIdent) -> Result<Option<Lineage>, String> {
        let next_row_id = match &self.backend {
            Backend::Sim { catalog, .. } => catalog.next_row_id(ident),
            #[cfg(feature = "integration")]
            Backend::Prod { iceberg } => prod_backend::next_row_id(iceberg, ident).await?,
        };
        let Some(next_row_id) = next_row_id else {
            return Ok(None);
        };
        let files = self.live_files(ident).await?;
        let schema = self
            .catalog
            .load_table(ident)
            .await
            .map_err(|e| format!("load_table: {e}"))?
            .ok_or_else(|| format!("no table {ident}"))?
            .schema;
        let rows = engine_read_lineage(self.blob.as_ref(), &schema, &files).await?;
        let pk = [ColumnName("id".into())];
        let mut lineage = Lineage::new();
        let mut ids = BTreeMap::new();
        for r in rows {
            // A table upgraded from v2 gives its rows ids at its next
            // commit; until then, it has given out none.
            if (r.row_id, r.last_updated, next_row_id) == (None, None, 0) {
                continue;
            }
            let (Some(row_id), Some(last_updated)) = (r.row_id, r.last_updated) else {
                return Err(format!(
                    "invariant 20 (row lineage): {ident}'s row {:?} has row id {:?} and \
                     last-updated sequence number {:?}",
                    r.row, r.row_id, r.last_updated
                ));
            };
            if row_id >= next_row_id {
                return Err(format!(
                    "invariant 20 (row lineage): {ident}'s row {:?} has row id {row_id}, but the \
                     table's next row id is {next_row_id}",
                    r.row
                ));
            }
            if let Some(other) = ids.insert(row_id, r.row.clone()) {
                return Err(format!(
                    "invariant 20 (row lineage): {ident}'s rows {other:?} and {:?} share row id \
                     {row_id}",
                    r.row
                ));
            }
            let key = pg2iceberg_iceberg::PkKey::from_row(&r.row, &pk);
            lineage.insert(key, (r.row, row_id, last_updated));
        }
        Ok(Some(lineage))
    }

    /// The current snapshot's summary counts the files it holds. (The sim
    /// catalog writes no summaries.)
    #[cfg_attr(not(feature = "integration"), allow(unused_variables))]
    async fn summary_counts_live_files(&self, ident: &TableIdent) -> Result<(), String> {
        match &self.backend {
            Backend::Sim { .. } => Ok(()),
            #[cfg(feature = "integration")]
            Backend::Prod { iceberg } => {
                prod_backend::summary_counts_live_files(iceberg, ident).await
            }
        }
    }

    /// Object keys of every stored blob.
    async fn blob_keys(&self) -> Result<BTreeSet<String>, String> {
        Ok(self
            .blob
            .list("")
            .await
            .map_err(|e| format!("list blobs: {e}"))?
            .into_iter()
            .map(|b| object_key(&b.path).to_string())
            .collect())
    }

    /// Commit `pass` as the catalog's own compaction (see
    /// [`Step::CatalogCompactPlan`]).
    async fn commit_catalog_rewrite(
        &self,
        pass: PreparedCompaction,
        own_sequence_number: bool,
    ) -> pg2iceberg_iceberg::Result<()> {
        match &self.backend {
            Backend::Sim { catalog, .. } => catalog
                .commit_foreign_rewrite(pass, own_sequence_number)
                .map(drop),
            #[cfg(feature = "integration")]
            Backend::Prod { iceberg } => {
                let read = pass.data_sequence_number;
                prod_backend::commit_foreign(
                    iceberg,
                    &pass.ident,
                    iceberg::spec::Operation::Replace,
                    pass.added_data_files,
                    if own_sequence_number { None } else { read },
                    pass.removed_paths.into_iter().collect(),
                    if own_sequence_number { read } else { None },
                    !pass.stores_row_lineage,
                )
                .await
            }
        }
    }

    /// The catalog drops `paths` from the table without rewriting
    /// anything, in a `delete` snapshot.
    async fn commit_catalog_removal(
        &self,
        ident: &TableIdent,
        paths: Vec<String>,
    ) -> pg2iceberg_iceberg::Result<()> {
        match &self.backend {
            Backend::Sim { catalog, .. } => catalog.commit_foreign_removal(ident, paths).map(drop),
            #[cfg(feature = "integration")]
            Backend::Prod { iceberg } => {
                prod_backend::commit_foreign(
                    iceberg,
                    ident,
                    iceberg::spec::Operation::Delete,
                    Vec::new(),
                    None,
                    paths.into_iter().collect(),
                    None,
                    false,
                )
                .await
            }
        }
    }

    /// The catalog expires every snapshot but the current one, then
    /// deletes the files only the expired ones held — as Iceberg's
    /// `expireSnapshots` does, and as S3 Tables does after a while.
    async fn catalog_expire(&self, ident: &TableIdent) -> Result<(), String> {
        let dead: BTreeSet<String> = match &self.backend {
            Backend::Sim { catalog, .. } => {
                catalog
                    .expire_snapshots(ident, 0)
                    .await
                    .map_err(|e| e.to_string())?;
                // Every snapshot but the current one is gone: the files it
                // doesn't hold are held by none — Puffin files too, but
                // for one holding a vector of a live data file.
                let history = catalog.history(ident);
                let live: BTreeSet<String> = live_files_from_history(&history)
                    .into_iter()
                    .map(|f| f.path)
                    .collect();
                let live_puffins: BTreeSet<&str> =
                    pg2iceberg_iceberg::live_deletion_vectors(&history)
                        .into_iter()
                        .filter(|(file, _)| live.contains(*file))
                        .map(|(_, (dv, _))| dv.path.as_str())
                        .collect();
                let puffins = history
                    .iter()
                    .flat_map(|s| &s.deletion_vectors)
                    .map(|dv| dv.path.clone())
                    .filter(|p| !live_puffins.contains(p.as_str()));
                history
                    .iter()
                    .flat_map(|s| s.data_files.iter().chain(&s.delete_files))
                    .map(|f| f.path.clone())
                    .filter(|p| !live.contains(p))
                    .chain(puffins)
                    .collect()
            }
            #[cfg(feature = "integration")]
            Backend::Prod { iceberg } => prod_backend::expire(iceberg, ident).await?,
        };
        for path in dead {
            // Gone already: deleted by an earlier expiry.
            let _ = self.blob.delete(&path).await;
        }
        Ok(())
    }

    /// The sim blob store, for tests that count its reads.
    fn sim_blob(&self) -> &MemoryBlobStore {
        match &self.backend {
            Backend::Sim { blob, .. } => blob,
            #[cfg(feature = "integration")]
            Backend::Prod { .. } => panic!("sim backend only"),
        }
    }
}

/// Production's catalog and blob store over in-memory backends.
#[cfg(feature = "integration")]
mod prod_backend {
    use super::*;
    use iceberg::memory::{MemoryCatalogBuilder, MEMORY_CATALOG_WAREHOUSE};
    use iceberg::spec::{DataContentType, DataFileFormat, FormatVersion};
    use iceberg::{CatalogBuilder, NamespaceIdent};
    use pg2iceberg_iceberg::prod::IcebergRustCatalog;
    use pg2iceberg_sim::deletion_vector::DeletionVectorRef;
    use pg2iceberg_stream::ObjectStoreBlobStore;
    use std::collections::HashMap;

    pub fn storage() -> Storage {
        let iceberg = Arc::new(
            block_on(MemoryCatalogBuilder::default().load(
                "dst",
                HashMap::from([(
                    MEMORY_CATALOG_WAREHOUSE.to_string(),
                    "memory:///warehouse".to_string(),
                )]),
            ))
            .unwrap(),
        );
        let blob = Arc::new(WriteOnce(ObjectStoreBlobStore::new(Arc::new(
            object_store::memory::InMemory::new(),
        ))));
        let mut catalog =
            IcebergRustCatalog::new(iceberg.clone()).with_format_version(sink_format_version());
        if let Some(own) = own_format_version() {
            catalog = catalog.with_table_format_version(ident(), own);
        }
        Storage {
            catalog: Arc::new(catalog),
            blob,
            backend: Backend::Prod { iceberg },
        }
    }

    /// The current snapshot's summary totals equal what its manifests
    /// hold. Engines take them as the table's size: ClickHouse 26.2
    /// answered `count()` with `total-records`.
    pub async fn summary_counts_live_files(
        iceberg: &iceberg::memory::MemoryCatalog,
        ident: &TableIdent,
    ) -> Result<(), String> {
        use iceberg::Catalog as _;
        let err = |e: iceberg::Error| e.to_string();
        let ns = NamespaceIdent::from_strs(&ident.namespace.0).map_err(err)?;
        let table = iceberg
            .load_table(&iceberg::TableIdent::new(ns, ident.name.clone()))
            .await
            .map_err(err)?;
        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Ok(());
        };
        let list = table
            .manifest_list_reader(snapshot)
            .load()
            .await
            .map_err(err)?;
        let mut held: HashMap<&str, u64> = HashMap::new();
        for manifest_file in list.entries() {
            let manifest = table
                .manifest_reader()
                .read(manifest_file)
                .await
                .map_err(err)?;
            for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
                let df = entry.data_file();
                let (files, records) = match df.content_type() {
                    DataContentType::Data => ("total-data-files", "total-records"),
                    DataContentType::EqualityDeletes => {
                        ("total-delete-files", "total-equality-deletes")
                    }
                    DataContentType::PositionDeletes => {
                        ("total-delete-files", "total-position-deletes")
                    }
                };
                *held.entry(files).or_default() += 1;
                *held.entry(records).or_default() += df.record_count();
            }
        }
        let summary = &snapshot.summary().additional_properties;
        for key in [
            "total-records",
            "total-data-files",
            "total-delete-files",
            "total-equality-deletes",
            "total-position-deletes",
        ] {
            let claims = summary.get(key).map(String::as_str).unwrap_or("none");
            let holds = held.get(key).copied().unwrap_or(0);
            if claims != holds.to_string() {
                return Err(format!(
                    "snapshot {} summary: {key} = {claims}, its files hold {holds}",
                    snapshot.sequence_number()
                ));
            }
        }
        Ok(())
    }

    /// The live files of the table's current snapshot, straight from
    /// its manifests.
    pub async fn live_files(
        iceberg: &iceberg::memory::MemoryCatalog,
        ident: &TableIdent,
    ) -> Result<Vec<LiveFile>, String> {
        use iceberg::Catalog as _;
        let err = |e: iceberg::Error| e.to_string();
        let ns = NamespaceIdent::from_strs(&ident.namespace.0).map_err(err)?;
        let table = iceberg
            .load_table(&iceberg::TableIdent::new(ns, ident.name.clone()))
            .await
            .map_err(err)?;
        let Some(snapshot) = table.metadata().current_snapshot() else {
            return Ok(Vec::new());
        };
        let list = table
            .manifest_list_reader(snapshot)
            .load()
            .await
            .map_err(err)?;
        let mut out = Vec::new();
        for manifest_file in list.entries() {
            let manifest = table
                .manifest_reader()
                .read(manifest_file)
                .await
                .map_err(err)?;
            for entry in manifest.entries().iter().filter(|e| e.is_alive()) {
                let df = entry.data_file();
                // A v3 data file's first row id: iceberg-rust inherits it on
                // load, as Java's `ManifestReader` does.
                let (content, first_row_id) = match df.content_type() {
                    DataContentType::Data => (Content::Data, df.first_row_id()),
                    DataContentType::EqualityDeletes => (
                        Content::EqualityDeletes(df.equality_ids().unwrap_or_default()),
                        None,
                    ),
                    // Only a deletion vector: v3 tables take no position
                    // delete files, and pg2iceberg writes none to v2 ones.
                    DataContentType::PositionDeletes => {
                        let dv = match (
                            df.file_format(),
                            df.referenced_data_file(),
                            df.content_offset(),
                            df.content_size_in_bytes(),
                        ) {
                            (
                                DataFileFormat::Puffin,
                                Some(referenced),
                                Some(offset),
                                Some(size),
                            ) => DeletionVectorRef {
                                referenced_data_file: referenced,
                                offset: u64::try_from(offset).map_err(|e| e.to_string())?,
                                length: u64::try_from(size).map_err(|e| e.to_string())?,
                            },
                            (format, referenced, offset, size) => {
                                return Err(format!(
                                    "{}: a position delete file that isn't a deletion vector: \
                                     {format:?}, referenced data file {referenced:?}, content \
                                     at {offset:?}, {size:?} bytes",
                                    df.file_path()
                                ))
                            }
                        };
                        (Content::DeletionVector(dv), None)
                    }
                };
                out.push(LiveFile {
                    path: df.file_path().to_string(),
                    seq: entry
                        .sequence_number()
                        .ok_or_else(|| format!("{}: no sequence number", df.file_path()))?,
                    partition: df
                        .partition()
                        .iter()
                        .map(partition_literal)
                        .collect::<Result<_, _>>()?,
                    record_count: df.record_count(),
                    content,
                    first_row_id,
                });
            }
        }
        Ok(out)
    }

    async fn load(
        iceberg: &iceberg::memory::MemoryCatalog,
        ident: &TableIdent,
    ) -> Result<iceberg::table::Table, String> {
        use iceberg::Catalog as _;
        let err = |e: iceberg::Error| e.to_string();
        let ns = NamespaceIdent::from_strs(&ident.namespace.0).map_err(err)?;
        iceberg
            .load_table(&iceberg::TableIdent::new(ns, ident.name.clone()))
            .await
            .map_err(err)
    }

    /// Upgrade `ident` to format v3, as another engine does.
    pub async fn upgrade_to_v3(
        iceberg: &Arc<iceberg::memory::MemoryCatalog>,
        ident: &TableIdent,
    ) -> Result<(), String> {
        use iceberg::transaction::{ApplyTransactionAction, Transaction};
        let table = load(iceberg, ident).await?;
        let tx = Transaction::new(&table);
        tx.upgrade_table_version()
            .set_format_version(FormatVersion::V3)
            .apply(tx)
            .map_err(|e| e.to_string())?
            .commit(iceberg.as_ref())
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    /// v3: the table's next row id. `None` without row lineage.
    pub async fn next_row_id(
        iceberg: &iceberg::memory::MemoryCatalog,
        ident: &TableIdent,
    ) -> Result<Option<i64>, String> {
        let table = load(iceberg, ident).await?;
        let meta = table.metadata();
        Ok((meta.format_version() == FormatVersion::V3).then(|| meta.next_row_id() as i64))
    }

    /// The harness partitions by `truncate(qty)`: an int, or null.
    fn partition_literal(
        value: Option<&iceberg::spec::Literal>,
    ) -> Result<pg2iceberg_core::partition::PartitionLiteral, String> {
        use iceberg::spec::{Literal, PrimitiveLiteral};
        use pg2iceberg_core::partition::PartitionLiteral;
        match value {
            None => Ok(PartitionLiteral::Null),
            Some(Literal::Primitive(PrimitiveLiteral::Int(n))) => Ok(PartitionLiteral::Int(*n)),
            Some(other) => Err(format!("unexpected partition value {other:?}")),
        }
    }

    /// A commit by another engine, made the way Iceberg's Java
    /// implementation makes one: each manifest holding a file in
    /// `removed` is rewritten with that file as a `DELETED` entry and the
    /// rest as `EXISTING`; `added` goes in a manifest of its own, at data
    /// sequence number `added_seq` (`None`: the commit's own); the summary
    /// counts the table and holds nothing of pg2iceberg's. On a v3 table,
    /// an `EXISTING` data file records the first row id it had (loaded
    /// with it), so its rows keep their ids, and the snapshot takes a row
    /// range for the rows of the manifests that record none. (`added`'s rows would keep
    /// theirs as Java's rewrite keeps them — stored in the files — only if
    /// the files store them: they're pg2iceberg's compaction's.) With
    /// `no_deletes_since`, the commit fails if a live delete file is newer
    /// than that sequence number, as Java's rewrite validates when its
    /// outputs take the commit's own number. With `no_row_ids` — `added`
    /// stores no row lineage — it fails if a removed data file's rows
    /// have ids, as the sim's rewrites and pg2iceberg's do. The deletion
    /// vectors of the data files it removes go with them, as `DELETED`
    /// entries; and a rewrite — one that read the table at `added_seq` or
    /// `no_deletes_since` — fails if one landed after it read the table,
    /// as Java's validates.
    #[allow(clippy::too_many_arguments)]
    pub async fn commit_foreign(
        iceberg: &Arc<iceberg::memory::MemoryCatalog>,
        ident: &TableIdent,
        operation: iceberg::spec::Operation,
        added: Vec<pg2iceberg_iceberg::DataFile>,
        added_seq: Option<i64>,
        removed: BTreeSet<String>,
        no_deletes_since: Option<i64>,
        no_row_ids: bool,
    ) -> pg2iceberg_iceberg::Result<()> {
        use iceberg::transaction::{ApplyTransactionAction, Transaction};
        use iceberg::Catalog as _;
        let err = |e: iceberg::Error| match e.kind() {
            iceberg::ErrorKind::CatalogCommitConflicts => {
                pg2iceberg_iceberg::IcebergError::Conflict(e.to_string())
            }
            _ => pg2iceberg_iceberg::IcebergError::Other(e.to_string()),
        };
        let ns = NamespaceIdent::from_strs(&ident.namespace.0).map_err(err)?;
        let table = iceberg
            .load_table(&iceberg::TableIdent::new(ns, ident.name.clone()))
            .await
            .map_err(err)?;
        let action = ForeignCommit {
            operation,
            added,
            added_seq,
            removed,
            no_deletes_since,
            no_row_ids,
        };
        action
            .apply(Transaction::new(&table))
            .map_err(err)?
            .commit(iceberg.as_ref())
            .await
            .map_err(err)?;
        Ok(())
    }

    struct ForeignCommit {
        operation: iceberg::spec::Operation,
        added: Vec<pg2iceberg_iceberg::DataFile>,
        added_seq: Option<i64>,
        removed: BTreeSet<String>,
        no_deletes_since: Option<i64>,
        no_row_ids: bool,
    }

    /// The `total-*` summary properties of a table holding the files
    /// `add`ed.
    #[derive(Default)]
    struct Totals {
        data_files: u64,
        records: u64,
        delete_files: u64,
        equality_deletes: u64,
        position_deletes: u64,
        bytes: u64,
    }

    impl Totals {
        fn add(&mut self, df: &iceberg::spec::DataFile) {
            match df.content_type() {
                DataContentType::Data => {
                    self.data_files += 1;
                    self.records += df.record_count();
                }
                DataContentType::EqualityDeletes => {
                    self.delete_files += 1;
                    self.equality_deletes += df.record_count();
                }
                DataContentType::PositionDeletes => {
                    self.delete_files += 1;
                    self.position_deletes += df.record_count();
                }
            }
            // A deletion vector, at its blob's size, as Java counts it.
            self.bytes += match df.content_size_in_bytes() {
                Some(size) if df.content_type() == DataContentType::PositionDeletes => size as u64,
                _ => df.file_size_in_bytes(),
            };
        }

        fn properties(&self) -> HashMap<String, String> {
            [
                ("total-records", self.records),
                ("total-files-size", self.bytes),
                ("total-data-files", self.data_files),
                ("total-delete-files", self.delete_files),
                ("total-position-deletes", self.position_deletes),
                ("total-equality-deletes", self.equality_deletes),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
        }
    }

    #[async_trait::async_trait]
    impl iceberg::transaction::TransactionAction for ForeignCommit {
        async fn commit(
            self: Arc<Self>,
            table: &iceberg::table::Table,
        ) -> iceberg::Result<iceberg::transaction::ActionCommit> {
            use iceberg::spec::{
                ManifestContentType, ManifestListWriter, ManifestWriter, ManifestWriterBuilder,
                SnapshotReference, SnapshotRetention, Summary,
            };
            let conflict = |msg: String| {
                iceberg::Error::new(iceberg::ErrorKind::CatalogCommitConflicts, msg)
                    .with_retryable(false)
            };
            let meta = table.metadata();
            let current = meta.current_snapshot().ok_or_else(|| {
                iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "no snapshot to change")
            })?;
            let seq = meta.next_sequence_number();
            // Unique within the table: pg2iceberg's are random 63-bit.
            let snapshot_id = 1_000_000_000_000 + seq;
            let file_io = table.file_io();
            let schema = meta.current_schema().clone();
            let spec = meta.default_partition_spec().as_ref().clone();
            let v3 = meta.format_version() == FormatVersion::V3;
            let mut written = 0;
            let mut new_manifest = |content| -> iceberg::Result<ManifestWriter> {
                written += 1;
                let path = format!(
                    "{}/metadata/foreign-{snapshot_id}-m{written}.avro",
                    meta.location()
                );
                let builder = ManifestWriterBuilder::new(
                    file_io.new_output(path)?,
                    Some(snapshot_id),
                    schema.clone(),
                    spec.clone(),
                );
                Ok(match (content, v3) {
                    (ManifestContentType::Data, false) => builder.build_v2_data(),
                    (ManifestContentType::Deletes, false) => builder.build_v2_deletes(),
                    (ManifestContentType::Data, true) => builder.build_v3_data(),
                    (ManifestContentType::Deletes, true) => builder.build_v3_deletes(),
                })
            };

            let mut manifests = Vec::new();
            let mut found = BTreeSet::new();
            let mut totals = Totals::default();
            let list = table.manifest_list_reader(current).load().await?;
            let mut read_manifests = Vec::new();
            for manifest_file in list.entries() {
                let manifest = table.manifest_reader().read(manifest_file).await?;
                read_manifests.push((manifest_file, manifest));
            }
            // The vectors of the data files it removes go with them. One
            // that landed after the rewrite read the table deletes rows
            // its added files hold.
            let read = self.added_seq.or(self.no_deletes_since);
            let mut vectors: BTreeSet<(String, i64)> = BTreeSet::new();
            for (_, manifest) in &read_manifests {
                for e in manifest.entries().iter().filter(|e| e.is_alive()) {
                    let df = e.data_file();
                    let (Some(referenced), Some(offset)) =
                        (df.referenced_data_file(), df.content_offset())
                    else {
                        continue;
                    };
                    if !self.removed.contains(&referenced) {
                        continue;
                    }
                    if let (Some(read), Some(seq)) = (read, e.sequence_number()) {
                        if seq > read {
                            return Err(conflict(format!(
                                "deletion vectors landed since the rewrite read sequence \
                                 number {read}: {referenced}"
                            )));
                        }
                    }
                    vectors.insert((df.file_path().to_string(), offset));
                }
            }
            let removes = |df: &iceberg::spec::DataFile| {
                self.removed.contains(df.file_path())
                    || df
                        .content_offset()
                        .is_some_and(|o| vectors.contains(&(df.file_path().to_string(), o)))
            };
            for (manifest_file, manifest) in read_manifests {
                // A rewrite drops the entries earlier commits left `DELETED`.
                let alive: Vec<_> = manifest.entries().iter().filter(|e| e.is_alive()).collect();
                if let Some(read) = self.no_deletes_since {
                    if alive.iter().any(|e| {
                        e.data_file().content_type() != DataContentType::Data
                            && e.sequence_number().is_some_and(|s| s > read)
                    }) {
                        return Err(conflict(format!(
                            "delete files landed since the rewrite read sequence number {read}"
                        )));
                    }
                }
                if !alive.iter().any(|e| removes(e.data_file())) {
                    alive.iter().for_each(|e| totals.add(e.data_file()));
                    manifests.push(manifest_file.clone());
                    continue;
                }
                let mut writer = new_manifest(manifest_file.content)?;
                for e in alive {
                    // On v3, with the first row id it was loaded with.
                    let df = e.data_file().clone();
                    let entry_seq = e.sequence_number().expect("inherited on load");
                    if self.removed.contains(df.file_path())
                        && self.no_row_ids
                        && df.content_type() == DataContentType::Data
                        && df.first_row_id().is_some()
                    {
                        return Err(conflict(format!(
                            "{}: {}",
                            pg2iceberg_iceberg::ROW_IDS_CONFLICT,
                            df.file_path()
                        )));
                    }
                    if removes(&df) {
                        if self.removed.contains(df.file_path()) {
                            found.insert(df.file_path().to_string());
                        }
                        writer.add_delete_file(df, entry_seq, e.file_sequence_number)?;
                    } else {
                        totals.add(&df);
                        let added_by = e.snapshot_id().expect("inherited on load");
                        writer.add_existing_file(
                            df,
                            added_by,
                            entry_seq,
                            e.file_sequence_number,
                        )?;
                    }
                }
                manifests.push(writer.write_manifest_file().await?);
            }
            if found != self.removed {
                return Err(conflict(format!(
                    "removes files no longer in the table: {:?}",
                    self.removed.difference(&found).collect::<Vec<_>>()
                )));
            }
            if !self.added.is_empty() {
                let mut writer = new_manifest(ManifestContentType::Data)?;
                for f in &self.added {
                    let df = iceberg_data_file(f, meta.default_partition_spec_id())?;
                    totals.add(&df);
                    writer.add_file(df, self.added_seq.unwrap_or(-1))?;
                }
                manifests.push(writer.write_manifest_file().await?);
            }

            let list_path = format!(
                "{}/metadata/snap-foreign-{snapshot_id}.avro",
                meta.location()
            );
            let list_out = file_io.new_output(&list_path)?.writer().await?;
            let parent = Some(current.snapshot_id());
            let first_row_id = meta.next_row_id();
            let mut list_writer = if v3 {
                ManifestListWriter::v3(list_out, snapshot_id, parent, seq, Some(first_row_id))
            } else {
                ManifestListWriter::v2(list_out, snapshot_id, parent, seq)
            };
            list_writer.add_manifests(manifests.into_iter())?;
            let row_range = list_writer
                .next_row_id()
                .map(|next| (first_row_id, next - first_row_id));
            list_writer.close().await?;
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("after the epoch")
                .as_millis() as i64;
            let snapshot = iceberg::spec::Snapshot::builder()
                .with_manifest_list(list_path)
                .with_snapshot_id(snapshot_id)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(seq)
                .with_summary(Summary {
                    operation: self.operation.clone(),
                    additional_properties: totals.properties(),
                })
                .with_schema_id(meta.current_schema_id())
                .with_timestamp_ms(now_ms);
            let snapshot = match row_range {
                Some((first, added)) => snapshot.with_row_range(first, added).build(),
                None => snapshot.build(),
            };
            Ok(iceberg::transaction::ActionCommit::new(
                vec![
                    iceberg::TableUpdate::AddSnapshot { snapshot },
                    iceberg::TableUpdate::SetSnapshotRef {
                        ref_name: "main".into(),
                        reference: SnapshotReference::new(
                            snapshot_id,
                            SnapshotRetention::branch(None, None, None),
                        ),
                    },
                ],
                vec![
                    iceberg::TableRequirement::UuidMatch { uuid: meta.uuid() },
                    iceberg::TableRequirement::RefSnapshotIdMatch {
                        r#ref: "main".into(),
                        snapshot_id: Some(current.snapshot_id()),
                    },
                ],
            ))
        }
    }

    /// `f` as a manifest's data file. The harness partitions by
    /// `truncate(qty)`: an int, or null.
    fn iceberg_data_file(
        f: &pg2iceberg_iceberg::DataFile,
        spec_id: i32,
    ) -> iceberg::Result<iceberg::spec::DataFile> {
        use iceberg::spec::{DataFileBuilder, DataFileFormat, Literal, Struct};
        use pg2iceberg_core::partition::PartitionLiteral;
        let partition = if f.partition_values.is_empty() {
            Struct::empty()
        } else {
            Struct::from_iter(f.partition_values.iter().map(|v| match v {
                PartitionLiteral::Int(n) => Some(Literal::int(*n)),
                _ => None,
            }))
        };
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(f.path.clone())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(f.byte_size)
            .record_count(f.record_count)
            .partition(partition)
            .partition_spec_id(spec_id)
            .build()
            .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, e.to_string()))
    }

    /// Expire every snapshot but the current one, as another engine does,
    /// and return the files only the expired ones held.
    pub async fn expire(
        iceberg: &Arc<iceberg::memory::MemoryCatalog>,
        ident: &TableIdent,
    ) -> Result<BTreeSet<String>, String> {
        let before = held_files(iceberg, ident).await?;
        IcebergRustCatalog::new(iceberg.clone())
            .expire_snapshots(ident, 0)
            .await
            .map_err(|e| e.to_string())?;
        let after = held_files(iceberg, ident).await?;
        Ok(before.difference(&after).cloned().collect())
    }

    /// The files any of the table's snapshots holds.
    async fn held_files(
        iceberg: &iceberg::memory::MemoryCatalog,
        ident: &TableIdent,
    ) -> Result<BTreeSet<String>, String> {
        use iceberg::Catalog as _;
        let err = |e: iceberg::Error| e.to_string();
        let ns = NamespaceIdent::from_strs(&ident.namespace.0).map_err(err)?;
        let table = iceberg
            .load_table(&iceberg::TableIdent::new(ns, ident.name.clone()))
            .await
            .map_err(err)?;
        let mut out = BTreeSet::new();
        for snapshot in table.metadata().snapshots() {
            let list = table
                .manifest_list_reader(snapshot)
                .load()
                .await
                .map_err(err)?;
            for manifest_file in list.entries() {
                let manifest = table
                    .manifest_reader()
                    .read(manifest_file)
                    .await
                    .map_err(err)?;
                out.extend(
                    manifest
                        .entries()
                        .iter()
                        .filter(|e| e.is_alive())
                        .map(|e| e.data_file().file_path().to_string()),
                );
            }
        }
        Ok(out)
    }

    /// Refuses to overwrite an object, like the sim blob store: every path
    /// pg2iceberg writes must be new.
    struct WriteOnce(ObjectStoreBlobStore);

    #[async_trait::async_trait]
    impl BlobStore for WriteOnce {
        async fn put(&self, path: &str, bytes: bytes::Bytes) -> pg2iceberg_stream::Result<()> {
            if self.0.get(path).await.is_ok() {
                return Err(pg2iceberg_stream::StreamError::Io(format!(
                    "refusing to overwrite existing blob {path}"
                )));
            }
            self.0.put(path, bytes).await
        }
        async fn get(&self, path: &str) -> pg2iceberg_stream::Result<bytes::Bytes> {
            self.0.get(path).await
        }
        async fn get_range(
            &self,
            path: &str,
            range: std::ops::Range<u64>,
        ) -> pg2iceberg_stream::Result<bytes::Bytes> {
            self.0.get_range(path, range).await
        }
        async fn list(
            &self,
            prefix: &str,
        ) -> pg2iceberg_stream::Result<Vec<pg2iceberg_stream::BlobInfo>> {
            self.0.list(prefix).await
        }
        async fn delete(&self, path: &str) -> pg2iceberg_stream::Result<()> {
            self.0.delete(path).await
        }
    }
}

/// How long a distributed worker's heartbeat keeps its tables.
const WORKER_TTL: std::time::Duration = std::time::Duration::from_secs(30);

fn worker(name: &str) -> pg2iceberg_core::WorkerId {
    pg2iceberg_core::WorkerId(format!("worker-{name}"))
}

/// Set `m` up as production does: it keeps its reads of the catalog
/// until a pg2iceberg process writes the table, or a minute by `clock`;
/// and where the catalog maintains the table, it's told so.
/// The sim blob store's clock: a counter its `put`s stamp
/// `last_modified_ms` with.
struct BlobClock(Arc<MemoryBlobStore>);

#[async_trait::async_trait]
impl pg2iceberg_core::Clock for BlobClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.0.now_ms() * 1000)
    }
    async fn sleep(&self, _: std::time::Duration) {}
}

fn like_production(m: &mut Materializer<AuditedCatalog>, clock: &TestClock, storage: &Storage) {
    if let Some(blob_clock) = storage.clock() {
        m.set_clock(blob_clock);
    }
    m.set_catalog_cache_ttl(
        Arc::new(clock.clone()),
        CachingCatalog::<AuditedCatalog>::DEFAULT_TTL,
    );
    if MANAGED.get() {
        m.set_maintenance(Maintenance::Managed);
    }
    if BOUNDED_INDEX.get() {
        m.set_pk_index_memory(TINY_INDEX_BYTES);
    }
}

/// How the harness has the materializer compact: every file is worth
/// rewriting.
fn dst_compaction() -> CompactionConfig {
    CompactionConfig {
        data_file_threshold: 1,
        delete_file_threshold: 1,
        delete_ratio: 0.0,
        // Around the size of a few-row file, so the table mixes small
        // files with large ones only deletes make worth rewriting.
        target_size_bytes: 1024,
        max_input_bytes_per_pass: 1,
    }
}

/// Whether a compaction pass failing with `error` is one the lifecycle
/// shrugs off: its commit's response lost (it applied anyway), a pass
/// that lost to another process's over the same files, or one that read
/// rows before they had ids, which they've had since (the table upgraded
/// to v3) — each plans again next time.
fn compaction_may_lose(error: &str) -> bool {
    let error = error.to_lowercase();
    error.contains("response lost")
        // Production's catalog capitalizes it: "Rewrite removes ...".
        || error.contains("rewrite removes files no longer in the table")
        || error.contains(pg2iceberg_iceberg::ROW_IDS_CONFLICT)
}

/// One materializer cycle; `None` if it failed because a commit's
/// response was lost — the lifecycle just runs the next cycle.
fn cycle(m: &mut Materializer<AuditedCatalog>) -> Option<usize> {
    match block_on(m.cycle()) {
        Ok(n) => Some(n),
        Err(e) if e.to_string().contains("response lost") => None,
        Err(e) => panic!("materializer cycle: {e}"),
    }
}

/// A pipeline set up the way production sets one up — including the
/// table's primary key, without which it can't split a key-changing
/// UPDATE into a Delete of the old key and an Update of the new one, and
/// `db`'s catalog for column defaults.
fn new_pipeline(
    coord: &Arc<MemoryCoordinator>,
    blob_store: &Arc<dyn BlobStore>,
    namer: &Arc<CounterBlobNamer>,
    db: &SimPostgres,
) -> Pipeline<MemoryCoordinator> {
    let mut pipeline = backfill_pipeline(coord, blob_store, namer);
    pipeline.track_replication();
    pipeline.read_column_defaults(Arc::new(db.clone()));
    pipeline
}

/// A pipeline for the harness's tables that doesn't consume the
/// replication stream: a mid-stream backfill's, as production runs one.
fn backfill_pipeline(
    coord: &Arc<MemoryCoordinator>,
    blob_store: &Arc<dyn BlobStore>,
    namer: &Arc<CounterBlobNamer>,
) -> Pipeline<MemoryCoordinator> {
    let mut pipeline = Pipeline::new(coord.clone(), blob_store.clone(), namer.clone(), FLUSH_ROWS);
    pipeline.register_primary_keys(ident(), vec![ColumnName("id".into())]);
    if SECOND_TABLE.get() > 0 {
        pipeline.register_primary_keys(other_ident(), vec![ColumnName("id".into())]);
        pipeline.register_table_translation(other_pg_ident(), other_ident());
    }
    pipeline
}

struct DstHarness {
    db: SimPostgres,
    coord: Arc<MemoryCoordinator>,
    blob_store: Arc<dyn BlobStore>,
    /// Every staged file `blob_store` was given, deleted since or not.
    archive: Arc<Archive>,
    /// The backend behind `blob_store` and the catalog, and the oracle
    /// that reads it as a query engine would.
    storage: Storage,
    namer: Arc<CounterBlobNamer>,
    pipeline: Pipeline<MemoryCoordinator>,
    /// The backfill's own pipeline, in `BACKFILL` mode.
    backfill_pipeline: Option<Pipeline<MemoryCoordinator>>,
    materializer: Materializer<AuditedCatalog>,
    /// The materializer's catalog: checks invariant 10 after every commit.
    audited: Arc<AuditedCatalog>,
    stream: SimReplicationStream,
    /// The stream's wire session, when the case runs on the wire.
    #[cfg(feature = "integration")]
    wire: Option<Wire>,
    /// Mirror of which PK ids are currently live in the source DB. Used by
    /// the workload runner to pre-filter ops the proptest generator can't
    /// know about (state-dependent validity).
    live: BTreeSet<i32>,
    /// Next PK for `noise` inserts (always fresh, so they never conflict).
    noise_next_id: i32,
    /// Last PK handed out by `BigTx` inserts (kept clear of `1..=6`).
    next_bulk_id: i32,
    /// UUID source for materializer file names, shared by every
    /// materializer incarnation — like real UUIDs, never repeating.
    id_gen: Arc<SeqIdGen>,
    /// Whether the initial snapshot is still being backfilled.
    backfilling: bool,
    /// Ids live in the second table.
    other_live: BTreeSet<i32>,
    /// The coordinator's clock: heartbeats lapse when it moves on.
    clock: TestClock,
    /// In distributed mode, worker "b"; `materializer` is worker "a".
    other: Option<Materializer<AuditedCatalog>>,
    /// The WAL position when the slot was created: transactions committed
    /// before it reach Iceberg only through the snapshot.
    slot_start: pg2iceberg_core::Lsn,
    /// A compaction pass another process (a `pg2iceberg compact` job)
    /// has planned and written but not yet committed.
    pending_external: Option<PreparedCompaction>,
    /// The materializer's own pass, planned on a task of its own and not
    /// yet committed (see [`Step::BackgroundCompactPlan`]).
    pending_background: Option<pg2iceberg_logical::materializer::CompactionPass>,
    /// Whether a restart dropped such a pass, its write in flight
    /// recorded.
    background_dropped: bool,
    /// A pass the catalog's own compaction has planned and written but not
    /// yet committed, and whether its outputs take the commit's sequence
    /// number (see [`Step::CatalogCompactPlan`]).
    pending_catalog: Option<(PreparedCompaction, bool)>,
    /// Whether another engine has upgraded the tables to v3
    /// (`V3_UPGRADED`).
    upgraded: bool,
    /// The tokio runtime prod-backend cases run iceberg-rust on (see
    /// [`tokio_runtime`]), entered for the case. Dropped last.
    #[cfg(feature = "integration")]
    _tokio: Option<tokio::runtime::EnterGuard<'static>>,
}

/// iceberg-rust runs its work on a tokio runtime — the catalog defaults
/// to the current one, and spawns onto it — but the harness drives futures
/// with `pollster`. Prod-backend cases enter this runtime, whose worker
/// threads run what iceberg-rust spawns.
#[cfg(feature = "integration")]
fn tokio_runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("tokio runtime")
    })
}

impl DstHarness {
    /// Boot with a set of pre-existing rows. The seeds are committed BEFORE
    /// the publication + slot are created, so logical replication won't see
    /// them — they have to come in via the snapshot phase.
    fn boot_with_seeds(seeds: &[(i32, i32)]) -> Self {
        // A fresh table has its `note` column (proptest reuses the thread).
        NOTE_PRESENT.set(true);
        NOTE_DEFAULT_UNSTAGED.set(false);
        let db = SimPostgres::new();
        db.create_table(schema()).unwrap();
        db.create_table(noise_schema()).unwrap();

        if !seeds.is_empty() {
            let mut tx = db.begin_tx();
            for (id, qty) in seeds {
                tx.insert(&ident(), row(*id, *qty));
            }
            tx.commit(Timestamp(0)).unwrap();
        }

        if SECOND_TABLE.get() > 0 {
            db.create_table(other_pg_schema()).unwrap();
        }
        db.create_publication(PUB, &published()).unwrap();
        db.create_slot(SLOT, PUB).unwrap();
        let slot_start = db.current_lsn();

        let clock = TestClock::at(0);
        let arc_clock: Arc<dyn pg2iceberg_core::Clock> = Arc::new(clock.clone());
        let coord = Arc::new(MemoryCoordinator::new(
            CoordSchema::default_name(),
            arc_clock,
        ));
        #[cfg(feature = "integration")]
        let tokio = PROD_BACKEND.get().then(|| tokio_runtime().enter());
        let storage = Storage::for_case();
        let archive = Arc::new(Archive::new(storage.blob.clone(), STAGE_PREFIX));
        let blob_store: Arc<dyn BlobStore> = archive.clone();
        let catalog = storage.catalog.clone();
        let namer = Arc::new(CounterBlobNamer::new(STAGE_PREFIX));
        let pipeline = new_pipeline(&coord, &blob_store, &namer, &db);

        let id_gen = Arc::new(SeqIdGen::new());
        let mat_namer = mat_namer(&id_gen);
        let audited = Arc::new(AuditedCatalog {
            inner: catalog.clone(),
            storage: storage.clone(),
            db: db.clone(),
            violations: Mutex::new(Vec::new()),
            fail_next_commit: Default::default(),
            fail_commit_after_schema_change: Default::default(),
            audit_paused: Default::default(),
            lose_next_response: Default::default(),
            land_before_next_commit: Default::default(),
            cleanup_before_next_commit: Default::default(),
            upgrade_before_next_commit: Default::default(),
            coord: coord.clone() as Arc<dyn Coordinator>,
            applied: Default::default(),
            managed: MANAGED.get(),
            rows: Default::default(),
        });
        let mut materializer = Materializer::with_metrics(
            coord.clone() as Arc<dyn Coordinator>,
            blob_store.clone(),
            audited.clone(),
            mat_namer,
            "default",
            MAT_BATCH,
            metrics(),
        );
        like_production(&mut materializer, &clock, &storage);
        block_on(materializer.register_table(schema())).unwrap();
        register_other(&mut materializer);
        let other = DISTRIBUTED.get().then(|| {
            materializer.enable_distributed_mode(worker("a"), WORKER_TTL);
            let mut b = Materializer::with_metrics(
                coord.clone() as Arc<dyn Coordinator>,
                blob_store.clone(),
                audited.clone(),
                self::mat_namer(&id_gen),
                "default",
                MAT_BATCH,
                metrics(),
            );
            like_production(&mut b, &clock, &storage);
            block_on(b.register_table(schema())).unwrap();
            register_other(&mut b);
            b.enable_distributed_mode(worker("b"), WORKER_TTL);
            b
        });

        if SMALLINT_PK.get() {
            db.set_pg_type(&ident(), "id", PgType::Int2);
        }
        if DEFAULT_IDENTITY.get() {
            db.set_replica_identity(&ident(), ReplicaIdentity::Default);
        }
        let stream = db.start_replication(SLOT).unwrap();

        Self {
            db,
            coord,
            blob_store,
            archive,
            storage,
            namer,
            pipeline,
            materializer,
            audited,
            stream,
            #[cfg(feature = "integration")]
            wire: Wire::for_case(),
            live: seeds.iter().map(|(id, _)| *id).collect(),
            noise_next_id: 0,
            next_bulk_id: 1000,
            id_gen,
            pending_external: None,
            pending_background: None,
            background_dropped: false,
            pending_catalog: None,
            upgraded: false,
            #[cfg(feature = "integration")]
            _tokio: tokio,
            backfilling: false,
            backfill_pipeline: None,
            other_live: BTreeSet::new(),
            slot_start,
            clock,
            other,
        }
    }

    fn boot() -> Self {
        if BACKFILL.get() {
            // Rows written before the slot existed; the snapshot reads
            // them as of now while the workload keeps changing them.
            let mut h = Self::boot_with_seeds(&[(1, 10), (2, 20), (3, 30), (4, 40)]);
            // The table's changes stream from when it joined the
            // publication, a little before the backfill's snapshot.
            let mut tx = h.db.begin_tx();
            tx.update(&ident(), row(4, 41));
            tx.commit(Timestamp(0)).unwrap();
            h.db.begin_snapshot();
            h.backfilling = true;
            // As production adds a table mid-stream: its backfill runs on
            // a pipeline of its own, and the table is gated — its changes
            // stay unmaterialized — until the backfill completes.
            h.backfill_pipeline = Some(backfill_pipeline(&h.coord, &h.blob_store, &h.namer));
            block_on(h.materializer.register_table_pending(schema())).unwrap();
            if let Some(b) = h.other.as_mut() {
                block_on(b.register_table_pending(schema())).unwrap();
            }
            // A half-loaded table matches no transaction boundary; that's
            // expected of a backfill, so audits wait until it's done.
            h.audited
                .audit_paused
                .store(true, std::sync::atomic::Ordering::SeqCst);
            return h;
        }
        // A fresh table has its `note` column (proptest reuses the thread).
        NOTE_PRESENT.set(true);
        NOTE_DEFAULT_UNSTAGED.set(false);
        let db = SimPostgres::new();
        db.create_table(schema()).unwrap();
        db.create_table(noise_schema()).unwrap();
        if SECOND_TABLE.get() > 0 {
            db.create_table(other_pg_schema()).unwrap();
        }
        db.create_publication(PUB, &published()).unwrap();
        db.create_slot(SLOT, PUB).unwrap();
        let slot_start = db.current_lsn();

        let clock = TestClock::at(0);
        let arc_clock: Arc<dyn pg2iceberg_core::Clock> = Arc::new(clock.clone());
        let coord = Arc::new(MemoryCoordinator::new(
            CoordSchema::default_name(),
            arc_clock,
        ));
        #[cfg(feature = "integration")]
        let tokio = PROD_BACKEND.get().then(|| tokio_runtime().enter());
        let storage = Storage::for_case();
        let archive = Arc::new(Archive::new(storage.blob.clone(), STAGE_PREFIX));
        let blob_store: Arc<dyn BlobStore> = archive.clone();
        let catalog = storage.catalog.clone();
        let namer = Arc::new(CounterBlobNamer::new(STAGE_PREFIX));
        let pipeline = new_pipeline(&coord, &blob_store, &namer, &db);

        let id_gen = Arc::new(SeqIdGen::new());
        let mat_namer = mat_namer(&id_gen);
        let audited = Arc::new(AuditedCatalog {
            inner: catalog.clone(),
            storage: storage.clone(),
            db: db.clone(),
            violations: Mutex::new(Vec::new()),
            fail_next_commit: Default::default(),
            fail_commit_after_schema_change: Default::default(),
            audit_paused: Default::default(),
            lose_next_response: Default::default(),
            land_before_next_commit: Default::default(),
            cleanup_before_next_commit: Default::default(),
            upgrade_before_next_commit: Default::default(),
            coord: coord.clone() as Arc<dyn Coordinator>,
            applied: Default::default(),
            managed: MANAGED.get(),
            rows: Default::default(),
        });
        let mut materializer = Materializer::with_metrics(
            coord.clone() as Arc<dyn Coordinator>,
            blob_store.clone(),
            audited.clone(),
            mat_namer,
            "default",
            MAT_BATCH,
            metrics(),
        );
        like_production(&mut materializer, &clock, &storage);
        block_on(materializer.register_table(schema())).unwrap();
        register_other(&mut materializer);
        let other = DISTRIBUTED.get().then(|| {
            materializer.enable_distributed_mode(worker("a"), WORKER_TTL);
            let mut b = Materializer::with_metrics(
                coord.clone() as Arc<dyn Coordinator>,
                blob_store.clone(),
                audited.clone(),
                self::mat_namer(&id_gen),
                "default",
                MAT_BATCH,
                metrics(),
            );
            like_production(&mut b, &clock, &storage);
            block_on(b.register_table(schema())).unwrap();
            register_other(&mut b);
            b.enable_distributed_mode(worker("b"), WORKER_TTL);
            b
        });

        if SMALLINT_PK.get() {
            db.set_pg_type(&ident(), "id", PgType::Int2);
        }
        if DEFAULT_IDENTITY.get() {
            db.set_replica_identity(&ident(), ReplicaIdentity::Default);
        }
        let stream = db.start_replication(SLOT).unwrap();

        Self {
            db,
            coord,
            blob_store,
            archive,
            storage,
            namer,
            pipeline,
            materializer,
            audited,
            stream,
            #[cfg(feature = "integration")]
            wire: Wire::for_case(),
            live: BTreeSet::new(),
            noise_next_id: 0,
            next_bulk_id: 1000,
            id_gen,
            pending_external: None,
            pending_background: None,
            background_dropped: false,
            pending_catalog: None,
            upgraded: false,
            #[cfg(feature = "integration")]
            _tokio: tokio,
            backfilling: false,
            backfill_pipeline: None,
            other_live: BTreeSet::new(),
            slot_start,
            clock,
            other,
        }
    }

    fn drive(&mut self) {
        while let Some(msg) = self.next_message() {
            self.process(msg);
        }
    }

    /// Process at most `n` messages — may stop mid-transaction.
    fn drive_partial(&mut self, n: usize) {
        for _ in 0..n {
            match self.next_message() {
                Some(msg) => self.process(msg),
                None => break,
            }
        }
    }

    fn next_message(&mut self) -> Option<DecodedMessage> {
        #[cfg(feature = "integration")]
        if let Some(wire) = self.wire.as_mut() {
            return wire.next(&mut self.stream);
        }
        self.stream.recv()
    }

    /// What the lifecycle does with a message: hand it to the pipeline,
    /// which stages schema changes in order with the rows.
    fn process(&mut self, msg: DecodedMessage) {
        block_on(self.pipeline.process(msg)).unwrap();
    }

    fn flush_and_ack(&mut self) {
        block_on(self.pipeline.flush()).unwrap();
        self.stream.send_standby(self.pipeline.flushed_lsn());
    }

    /// One materializer cycle; `None` if it failed because a commit's
    /// response was lost — the lifecycle just runs the next cycle.
    fn materialize(&mut self) -> Option<usize> {
        let before = self.current_snapshot();
        let n = cycle(&mut self.materializer);
        if self.current_snapshot() != before {
            if let Err(e) = file_index_matches_catalog(self, &self.materializer, true) {
                panic!("worker a: {e}");
            }
        }
        n
    }

    /// The table's current snapshot. A worker's FileIndex is checked once
    /// it has written the table: one that doesn't hold the table catches
    /// up only when it takes it over.
    fn current_snapshot(&self) -> Option<i64> {
        block_on(self.audited.load_table(&ident()))
            .unwrap()
            .and_then(|m| m.current_snapshot_id)
    }

    /// Worker "b"'s cycle, in distributed mode.
    /// `Some(0)` without one; `None` if its commit's response was lost.
    fn materialize_other(&mut self) -> Option<usize> {
        let Some(mut other) = self.other.take() else {
            return Some(0);
        };
        let before = self.current_snapshot();
        let n = cycle(&mut other);
        if self.current_snapshot() != before {
            if let Err(e) = file_index_matches_catalog(self, &other, true) {
                panic!("worker b: {e}");
            }
        }
        self.other = Some(other);
        n
    }

    fn backfill_chunk(&mut self) {
        if !self.backfilling {
            return;
        }
        let s = Snapshotter::new(self.coord.clone() as Arc<dyn Coordinator>).with_chunk_size(1);
        let pipeline = self.backfill_pipeline.as_mut().expect("BACKFILL mode");
        block_on(s.run_chunks(&self.db, &[schema()], pipeline, Some(1))).unwrap();
        let done = block_on(self.coord.table_state(&ident()))
            .unwrap()
            .is_some_and(|t| t.snapshot_complete);
        if done {
            self.db.end_snapshot();
            self.backfilling = false;
            self.materializer.mark_snapshot_complete(&ident());
            if let Some(b) = self.other.as_mut() {
                b.mark_snapshot_complete(&ident());
            }
            self.audited
                .audit_paused
                .store(false, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Plan and write a compaction pass as a separate `compact` process
    /// would — its own FileIndex rebuilt from the catalog, its own file
    /// namer — and hold the commit for `ExternalCompactCommit`.
    fn external_compact_plan(&mut self) {
        // One job at a time.
        if self.pending_external.is_some()
            || self
                .audited
                .land_before_next_commit
                .lock()
                .unwrap()
                .is_some()
        {
            return;
        }
        let cfg = CompactionConfig {
            data_file_threshold: 1,
            delete_file_threshold: 1,
            delete_ratio: 0.0,
            target_size_bytes: 1024,
            max_input_bytes_per_pass: 1,
        };
        let pk_cols = [ColumnName("id".into())];
        let index = block_on(pg2iceberg_iceberg::rebuild_from_catalog(
            self.audited.as_ref(),
            self.blob_store.as_ref(),
            &ident(),
            &schema(),
            &pk_cols,
        ))
        .unwrap();
        let held = HeldCompaction {
            inner: self.audited.clone(),
            held: Mutex::new(None),
        };
        let namer = mat_namer(&self.id_gen);
        if MANAGED.get() {
            // As the materializer's own pass: the catalog rewrites — and
            // uploads nothing.
            block_on(pg2iceberg_iceberg::retire_deletes(
                &held,
                &ident(),
                Some(&index),
                &cfg,
            ))
            .unwrap();
        } else {
            // As `pg2iceberg compact`'s pass, its outputs a write in flight
            // until it commits.
            block_on(self.coord.begin_write(
                &ident(),
                writers::COMPACT_COMMAND,
                self.storage.now_ms(),
            ))
            .unwrap();
            block_on(pg2iceberg_iceberg::compact_table(
                &held,
                self.blob_store.as_ref(),
                |t, _| {
                    let namer = namer.clone();
                    let t = t.clone();
                    async move { namer.next_path(&t, "compact", "").await }
                },
                &ident(),
                &schema(),
                &pk_cols,
                Some(&index),
                &cfg,
            ))
            .unwrap();
        }
        self.pending_external = held.held.into_inner().unwrap();
        if self.pending_external.is_none() {
            block_on(self.coord.end_write(&ident(), writers::COMPACT_COMMAND)).unwrap();
        }
    }

    /// Plan and write a pass as the catalog's own compaction does (see
    /// [`Step::CatalogCompactPlan`]), and hold its commit.
    fn catalog_compact_plan(&mut self, own_sequence_number: bool) {
        // One pass at a time.
        if !MANAGED.get()
            || self.pending_catalog.is_some()
            || self
                .audited
                .land_before_next_commit
                .lock()
                .unwrap()
                .is_some()
        {
            return;
        }
        let cfg = CompactionConfig {
            data_file_threshold: 1,
            delete_file_threshold: 1,
            delete_ratio: 0.0,
            target_size_bytes: 1024,
            max_input_bytes_per_pass: 1,
        };
        // The table as the catalog has it: nothing pg2iceberg holds in
        // memory, the current schema.
        let schema = block_on(self.storage.catalog.load_table(&ident()))
            .unwrap()
            .expect("table exists")
            .schema;
        let held = HeldCompaction {
            inner: self.audited.clone(),
            held: Mutex::new(None),
        };
        let namer = mat_namer(&self.id_gen);
        block_on(pg2iceberg_iceberg::compact_table(
            &held,
            self.blob_store.as_ref(),
            |t, _| {
                let namer = namer.clone();
                let t = t.clone();
                async move { namer.next_path(&t, "catalog", "").await }
            },
            &ident(),
            &schema,
            &[ColumnName("id".into())],
            None,
            &cfg,
        ))
        .unwrap();
        let Some(mut pass) = held.held.into_inner().unwrap() else {
            return;
        };
        // Java's rewrite leaves delete files to an action of their own.
        let deletes: BTreeSet<String> = block_on(self.storage.live_files(&ident()))
            .unwrap()
            .into_iter()
            .filter(|f| f.equality_ids().is_some())
            .map(|f| f.path)
            .collect();
        pass.removed_paths.retain(|p| !deletes.contains(p));
        if !pass.removed_paths.is_empty() {
            self.pending_catalog = Some((pass, own_sequence_number));
        }
    }

    /// In `V3_UPGRADED` cases, another engine upgrades the tables to v3,
    /// once: pg2iceberg finds them v3 from its next read on.
    fn upgrade_to_v3(&mut self) {
        if !V3_UPGRADED.get() || self.upgraded {
            return;
        }
        self.upgraded = true;
        for table in [ident(), other_ident()] {
            if block_on(self.storage.catalog.load_table(&table))
                .unwrap()
                .is_some()
                // An upgrade mid-commit may have come first.
                && !block_on(self.storage.is_v3(&table)).unwrap()
            {
                block_on(self.storage.upgrade_to_v3(&table)).unwrap();
            }
        }
    }

    /// The catalog drops each delete file older than every data file:
    /// none is left for it to apply to.
    fn catalog_remove_dangling_deletes(&mut self) {
        if !MANAGED.get() {
            return;
        }
        let live = block_on(self.storage.live_files(&ident())).unwrap();
        let oldest_data = live.iter().filter(|f| f.is_data()).map(|f| f.seq).min();
        let dangling: Vec<String> = live
            .iter()
            .filter(|f| f.equality_ids().is_some() && oldest_data.is_none_or(|s| f.seq <= s))
            .map(|f| f.path.clone())
            .collect();
        if dangling.is_empty() {
            return;
        }
        match block_on(self.audited.keeping_lineage(
            &ident(),
            "the catalog's removal of delete files",
            self.storage.commit_catalog_removal(&ident(), dangling),
        )) {
            Ok(()) | Err(pg2iceberg_iceberg::IcebergError::Conflict(_)) => {}
            Err(e) => panic!("catalog removal commit: {e}"),
        }
    }

    /// The live data files that the pass held for
    /// [`AuditedCatalog::land_before_next_commit`] removes, if one is.
    fn racing_data_files(&self) -> Option<Vec<LiveFile>> {
        let removed: BTreeSet<String> = match &*self.audited.land_before_next_commit.lock().unwrap()
        {
            None => return None,
            Some(HeldPass::Job(pass) | HeldPass::Catalog(pass, _)) => {
                pass.removed_paths.iter().cloned().collect()
            }
        };
        let live = block_on(self.storage.live_files(&ident())).unwrap();
        Some(
            live.into_iter()
                .filter(|f| f.is_data() && removed.contains(&f.path))
                .collect(),
        )
    }

    /// A partial compaction pass must not change what readers see. The
    /// audited catalog checks the commit against transaction boundaries;
    /// this checks the stronger before == after.
    fn compact(&mut self) {
        let cfg = dst_compaction();
        let state = |h: &Self| {
            let mut rows = block_on(h.storage.engine_rows(&ident())).unwrap();
            sort_by_pk(&mut rows);
            rows
        };
        let before = state(self);
        // The data files a pass another process holds (`*MidCommit`)
        // removes, should it land just before this one's commit.
        let racing = self.racing_data_files();
        // Compaction errors are non-fatal in the lifecycle; a pass whose
        // commit response was lost applied anyway, and one that lost to
        // another process's pass over the same files plans again next time.
        // As `run` and `compact` do: first learning of other processes'
        // commits.
        match block_on(self.materializer.compact_cycle(&cfg)) {
            Ok(_) => {
                // 18. Delete files don't pile up: past a pass, none is
                //     older than every data file — nothing is left for it
                //     to apply to. Even where the catalog compacts, and
                //     leaves them. The files another process's pass
                //     removed while this one ran count still: this pass
                //     planned with them, and what they held back is the
                //     next one's to retire.
                let landed = self
                    .audited
                    .land_before_next_commit
                    .lock()
                    .unwrap()
                    .is_none();
                let removed_meanwhile = racing.iter().flatten().filter(|_| landed);
                let live = block_on(self.storage.live_files(&ident())).unwrap();
                let oldest_data = live
                    .iter()
                    .filter(|f| f.is_data())
                    .chain(removed_meanwhile)
                    .map(|f| f.seq)
                    .min();
                let dangling: Vec<&str> = live
                    .iter()
                    .filter(|f| {
                        f.equality_ids().is_some() && oldest_data.is_none_or(|s| f.seq <= s)
                    })
                    .map(|f| f.path.as_str())
                    .collect();
                if !dangling.is_empty() {
                    self.audited.violations.lock().unwrap().push(format!(
                        "invariant 18 (no dangling deletes): after a compaction pass, delete \
                         files {dangling:?} are older than every data file"
                    ));
                }
            }
            Err(e) if compaction_may_lose(&e.to_string()) => {}
            Err(e) => panic!("compaction: {e}"),
        }
        // The materializer updates its FileIndex from what the pass
        // rewrote; it must match a rebuild from catalog history.
        if !DISTRIBUTED.get() {
            if let Err(e) = file_index_matches_catalog(self, &self.materializer, true) {
                panic!("after compaction: {e}");
            }
        }
        let after = state(self);
        if before != after {
            self.audited.violations.lock().unwrap().push(format!(
                "compaction changed the table: before {before:?}, after {after:?}"
            ));
        }
    }

    /// Run the snapshot phase as pg2iceberg does for a table it starts
    /// with: written straight to the table ([`Materializer`] as the sink),
    /// a few rows a chunk, uploaded as they're read and committed once
    /// whole. Acks the slot to the snapshot LSN.
    fn run_snapshot_to_the_table(&mut self) {
        let s = Snapshotter::new(self.coord.clone() as Arc<dyn Coordinator>).with_chunk_size(2);
        let snap_lsn = block_on(s.run(&self.db, &[schema()], &mut self.materializer)).unwrap();
        self.stream.send_standby(snap_lsn);
    }

    /// Run a Snapshotter-driven snapshot phase against the harness's source.
    /// Acks the slot to the snapshot LSN so live replication picks up
    /// strictly-later events.
    fn run_snapshot(&mut self) {
        let s = Snapshotter::new(self.coord.clone() as Arc<dyn Coordinator>);
        let snap_lsn = block_on(s.run(&self.db, &[schema()], &mut self.pipeline)).unwrap();
        self.stream.send_standby(snap_lsn);
    }

    /// Arm [`Step::CleanupOrphansMidCommit`]: a `maintain` process — a
    /// materializer of its own over the same stores, as `pg2iceberg
    /// maintain` builds — whose orphan cleanup, with no grace period, runs
    /// just before the next commit. Not where the catalog maintains the
    /// tables: `maintain` refuses to run there.
    fn cleanup_orphans_mid_commit(&mut self) {
        if MANAGED.get() {
            return;
        }
        let mut maintain = Materializer::with_metrics(
            self.coord.clone() as Arc<dyn Coordinator>,
            self.blob_store.clone(),
            self.audited.clone(),
            mat_namer(&self.id_gen),
            "default",
            MAT_BATCH,
            metrics(),
        );
        like_production(&mut maintain, &self.clock, &self.storage);
        block_on(maintain.register_table(discovered_schema(&self.db))).unwrap();
        register_other(&mut maintain);
        *self.audited.cleanup_before_next_commit.lock().unwrap() = Some(Box::new(move || {
            Box::pin(async move {
                maintain.cleanup_orphans_cycle(i64::MAX, 0).await.unwrap();
            })
        }));
    }

    /// Pipeline-process crash. Slot, coord, and blob store survive (durable
    /// storage); pipeline state and replication-stream cursor are lost.
    fn restart_materializer(&mut self) {
        let mut materializer = Materializer::with_metrics(
            self.coord.clone() as Arc<dyn Coordinator>,
            self.blob_store.clone(),
            self.audited.clone(),
            mat_namer(&self.id_gen),
            "default",
            MAT_BATCH,
            metrics(),
        );
        like_production(&mut materializer, &self.clock, &self.storage);
        // As the lifecycle restarts: a table still backfilling is gated.
        if self.backfilling {
            block_on(materializer.register_table_pending(discovered_schema(&self.db))).unwrap();
        } else {
            block_on(materializer.register_table(discovered_schema(&self.db))).unwrap();
        }
        register_other(&mut materializer);
        if DISTRIBUTED.get() {
            materializer.enable_distributed_mode(worker("a"), WORKER_TTL);
        }
        self.materializer = materializer;
        // Its task died with it.
        self.background_dropped |= self.pending_background.take().is_some();
    }

    /// A cycle whose commits land but whose cursor updates don't: the
    /// process dies after committing, before recording how far it got.
    fn crash_after_commit(&mut self) {
        // It dies at its first cursor write, a commit having landed —
        // before it, and before anything after it, such as truncating the
        // log behind the cursor.
        self.coord
            .crash_on_cursor_write(&["default", "default#snapshot"]);
        let _died = block_on(self.materializer.cycle());
        self.coord.crash_on_cursor_write(&[]);
        self.restart_materializer();
    }

    /// Add `note` back — with `default`, if given — unless it's there.
    fn add_note(&mut self, default: Option<PgValue>) {
        if NOTE_PRESENT.get() {
            return;
        }
        // A column re-added in last place can't be told from one never
        // dropped unless pg2iceberg saw the drop, which pgoutput reports
        // only with the table's next change: make it first. (Without it —
        // no change between drop and re-add — the re-add is invisible.)
        write_after_schema_change(self);
        let col = schema()
            .columns
            .into_iter()
            .find(|c| c.name == "note")
            .unwrap();
        NOTE_DEFAULT_UNSTAGED.set(default.is_some());
        match default {
            Some(value) => self
                .db
                .alter_add_column_with_default(&ident(), col, value)
                .unwrap(),
            None => self.db.alter_add_column(&ident(), col).unwrap(),
        }
        NOTE_PRESENT.set(true);
    }

    fn crash_and_restart(&mut self) {
        // Drain + ack first so we model "graceful crash after a flush" — the
        // simpler case. Mid-flush crashes (orphan blobs from PUT-without-claim)
        // are a tracked follow-up.
        self.drive();
        self.flush_and_ack();
        self.crash_mid_stream();
    }

    /// Drop the pipeline + stream as-is and restart replication where
    /// the lifecycle does.
    fn crash_mid_stream(&mut self) {
        self.pipeline = new_pipeline(&self.coord, &self.blob_store, &self.namer, &self.db);
        self.restart_stream();
    }

    /// What the lifecycle does when the stream fails (`reopen_stream`).
    fn reconnect(&mut self) {
        self.pipeline.reset_session();
        self.restart_stream();
    }

    fn restart_stream(&mut self) {
        let start = block_on(replication_start_lsn(&*self.coord, None)).unwrap();
        self.stream = self.db.start_replication_at(SLOT, start).unwrap();
        #[cfg(feature = "integration")]
        {
            self.wire = Wire::for_case();
        }
    }

    fn run_step(&mut self, step: &Step) {
        match step {
            Step::Insert { id, qty } => {
                if !self.live.contains(id) {
                    let mut tx = self.db.begin_tx();
                    tx.insert(&ident(), row(*id, *qty));
                    if tx.commit(Timestamp(0)).is_ok() {
                        self.live.insert(*id);
                    }
                }
            }
            Step::ToastUpdate { id, qty } => {
                if self.live.contains(id) && NOTE_PRESENT.get() {
                    let mut tx = self.db.begin_tx();
                    tx.update_with_unchanged(&ident(), row(*id, *qty), vec![note()]);
                    let _ = tx.commit(Timestamp(0));
                }
            }
            Step::ChangePk { from, to, toast } => {
                if self.live.contains(from) && !self.live.contains(to) {
                    let id = ColumnName("id".into());
                    let before = self
                        .db
                        .read_table(&ident())
                        .unwrap()
                        .into_iter()
                        .find(|r| stored(r.clone()).get(&id) == Some(&PgValue::Int4(*from)))
                        .expect("live row");
                    let mut after = before.clone();
                    after.insert(id, id_value(*to));
                    let unchanged = if *toast && NOTE_PRESENT.get() {
                        vec![note()]
                    } else {
                        Vec::new()
                    };
                    let mut tx = self.db.begin_tx();
                    tx.update_with_pk_change_unchanged(&ident(), before, after, unchanged);
                    if tx.commit(Timestamp(0)).is_ok() {
                        self.live.remove(from);
                        self.live.insert(*to);
                    }
                }
            }
            Step::Truncate { reinsert } => {
                let mut tx = self.db.begin_tx();
                tx.truncate(&ident());
                if let Some((id, qty)) = reinsert {
                    tx.insert(&ident(), row(*id, *qty));
                }
                if tx.commit(Timestamp(0)).is_ok() {
                    self.live.clear();
                    self.live.extend(reinsert.map(|(id, _)| id));
                }
            }
            Step::Update { id, qty } => {
                if self.live.contains(id) {
                    let mut tx = self.db.begin_tx();
                    tx.update(&ident(), row(*id, *qty));
                    let _ = tx.commit(Timestamp(0));
                }
            }
            Step::Delete { id } => {
                if self.live.contains(id) {
                    let mut tx = self.db.begin_tx();
                    tx.delete(&ident(), pk_only(*id));
                    if tx.commit(Timestamp(0)).is_ok() {
                        self.live.remove(id);
                    }
                }
            }
            Step::RollbackInsert { id, qty } => {
                let mut tx = self.db.begin_tx();
                tx.insert(&ident(), row(*id, *qty));
                tx.rollback();
            }
            Step::UnpublishedWrite { qty } => {
                self.noise_next_id += 1;
                let mut tx = self.db.begin_tx();
                tx.insert(&noise_ident(), row(self.noise_next_id, *qty));
                tx.commit(Timestamp(0)).unwrap();
            }
            Step::DriveFlush => {
                self.drive();
                self.flush_and_ack();
            }
            Step::MaterializerCycle => {
                let _ = self.materialize();
            }
            Step::CrashAndRestart => self.crash_and_restart(),
            Step::BigTx { inserts, qty } => {
                let mut tx = self.db.begin_tx();
                for id in &self.live {
                    tx.update(&ident(), row(*id, *qty));
                }
                let mut fresh = Vec::with_capacity(*inserts);
                for _ in 0..*inserts {
                    self.next_bulk_id += 1;
                    tx.insert(&ident(), row(self.next_bulk_id, *qty));
                    fresh.push(self.next_bulk_id);
                }
                // Touch every row again, now in a later chunk — including
                // the ones this transaction just inserted: the materializer
                // must hide their first version within the same atomic
                // commit.
                for id in self.live.iter().chain(&fresh) {
                    tx.update(&ident(), row(*id, *qty + 1));
                }
                tx.commit(Timestamp(0)).unwrap();
                self.live.extend(fresh);
            }
            Step::DrivePartial { n } => self.drive_partial(*n),
            Step::FlushTick => self.flush_and_ack(),
            Step::DriveFlushWithoutAck => {
                self.drive();
                block_on(self.pipeline.flush()).unwrap();
                self.crash_mid_stream();
            }
            Step::CrashMidStream => self.crash_mid_stream(),
            Step::Reconnect => self.reconnect(),
            Step::RestartMaterializer => self.restart_materializer(),
            Step::Compact => self.compact(),
            Step::BackfillChunk => self.backfill_chunk(),
            Step::OtherInsert { id, qty } => {
                if SECOND_TABLE.get() > 0 && !self.other_live.contains(id) {
                    let mut tx = self.db.begin_tx();
                    tx.insert(&other_pg_ident(), other_row(*id, *qty));
                    if tx.commit(Timestamp(0)).is_ok() {
                        self.other_live.insert(*id);
                    }
                }
            }
            Step::OtherUpdate { id, qty } => {
                if self.other_live.contains(id) {
                    let mut tx = self.db.begin_tx();
                    tx.update(&other_pg_ident(), other_row(*id, *qty));
                    let _ = tx.commit(Timestamp(0));
                }
            }
            Step::OtherDelete { id } => {
                if self.other_live.contains(id) {
                    let mut tx = self.db.begin_tx();
                    let pk = Row::from([(ColumnName("id".into()), PgValue::Int4(*id))]);
                    tx.delete(&other_pg_ident(), pk);
                    if tx.commit(Timestamp(0)).is_ok() {
                        self.other_live.remove(id);
                    }
                }
            }
            Step::TruncateBoth => {
                if SECOND_TABLE.get() > 0 {
                    let mut tx = self.db.begin_tx();
                    tx.truncate_all(&[ident(), other_pg_ident()]);
                    if tx.commit(Timestamp(0)).is_ok() {
                        self.live.clear();
                        self.other_live.clear();
                    }
                }
            }
            Step::Invalidate => {
                self.db.invalidate_relation(&ident()).unwrap();
                if SECOND_TABLE.get() > 0 {
                    self.db.invalidate_relation(&other_pg_ident()).unwrap();
                }
            }
            Step::OtherWorkerCycle => {
                let _ = self.materialize_other();
            }
            Step::ClockTick => self
                .clock
                .advance(WORKER_TTL + std::time::Duration::from_secs(1)),
            Step::DropNote => {
                if NOTE_PRESENT.get() {
                    // pg2iceberg reads a column's default when it stages the
                    // column's add, and the drop clears it: dropped within
                    // pg2iceberg's lag, the column leaves older rows without
                    // it — a known gap. Model the drop coming later.
                    if NOTE_DEFAULT_UNSTAGED.replace(false) {
                        self.drive();
                        self.flush_and_ack();
                    }
                    self.db.alter_drop_column(&ident(), "note").unwrap();
                    NOTE_PRESENT.set(false);
                }
            }
            Step::AddNote => self.add_note(None),
            Step::AddNoteWithDefault => self.add_note(Some(PgValue::Text(DEFAULT_NOTE.into()))),
            Step::ExternalCompactPlan => self.external_compact_plan(),
            Step::ExternalCompactCommit => {
                if let Some(pass) = self.pending_external.take() {
                    // The job's own process, as `pg2iceberg compact` is.
                    let job = CachingCatalog::new(
                        self.audited.clone(),
                        self.coord.clone() as Arc<dyn Coordinator>,
                    );
                    let committed = block_on(job.commit_compaction(pass));
                    block_on(self.coord.end_write(&ident(), writers::COMPACT_COMMAND)).unwrap();
                    match committed {
                        Ok(_) => {}
                        Err(e) if e.to_string().contains("response lost") => {}
                        // Another pass rewrote its files first; the job
                        // plans again on its next run.
                        Err(pg2iceberg_iceberg::IcebergError::Conflict(_)) => {}
                        Err(e) => panic!("external compaction commit: {e}"),
                    }
                }
            }
            Step::ExternalCompactMidCommit => {
                if let Some(pass) = self.pending_external.take() {
                    *self.audited.land_before_next_commit.lock().unwrap() =
                        Some(HeldPass::Job(pass));
                }
            }
            Step::BackgroundCompactPlan => {
                if self.pending_background.is_none() {
                    let job = self
                        .materializer
                        .compaction_job(&ident(), &dst_compaction());
                    self.pending_background = job.map(|job| block_on(job.run()));
                }
            }
            Step::BackgroundCompactCommit => {
                if let Some(pass) = self.pending_background.take() {
                    let state = |h: &Self| {
                        let mut rows = block_on(h.storage.engine_rows(&ident())).unwrap();
                        sort_by_pk(&mut rows);
                        rows
                    };
                    let before = state(self);
                    match block_on(self.materializer.commit_compaction_pass(pass)) {
                        Ok(_) => {}
                        Err(e) if compaction_may_lose(&e.to_string()) => {}
                        Err(e) => panic!("the materializer's compaction commit: {e}"),
                    }
                    if !DISTRIBUTED.get() {
                        if let Err(e) = file_index_matches_catalog(self, &self.materializer, true) {
                            panic!("after the materializer's compaction commit: {e}");
                        }
                    }
                    let after = state(self);
                    if before != after {
                        self.audited.violations.lock().unwrap().push(format!(
                            "the materializer's held pass changed the table: before \
                             {before:?}, after {after:?}"
                        ));
                    }
                }
            }
            Step::CatalogCompactPlan {
                own_sequence_number,
            } => self.catalog_compact_plan(*own_sequence_number),
            Step::CatalogCompactCommit => {
                if let Some((pass, own_sequence_number)) = self.pending_catalog.take() {
                    let table = pass.ident.clone();
                    match block_on(
                        self.audited.keeping_lineage(
                            &table,
                            "the catalog's compaction",
                            self.storage
                                .commit_catalog_rewrite(pass, own_sequence_number),
                        ),
                    ) {
                        // Lost to another rewrite of its files, or to a
                        // delete: the catalog plans again next time.
                        Ok(()) | Err(pg2iceberg_iceberg::IcebergError::Conflict(_)) => {}
                        Err(e) => panic!("catalog compaction commit: {e}"),
                    }
                }
            }
            Step::CatalogCompactMidCommit => {
                if let Some((pass, own_sequence_number)) = self.pending_catalog.take() {
                    *self.audited.land_before_next_commit.lock().unwrap() =
                        Some(HeldPass::Catalog(pass, own_sequence_number));
                }
            }
            Step::CatalogExpire => {
                if MANAGED.get() {
                    block_on(self.storage.catalog_expire(&ident())).unwrap();
                }
            }
            Step::CatalogRemoveDanglingDeletes => self.catalog_remove_dangling_deletes(),
            Step::UpgradeToV3 => self.upgrade_to_v3(),
            Step::UpgradeToV3MidCommit => {
                if V3_UPGRADED.get() && !self.upgraded {
                    self.audited
                        .upgrade_before_next_commit
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
            Step::LoseCommitResponse => self
                .audited
                .lose_next_response
                .store(true, std::sync::atomic::Ordering::SeqCst),
            Step::CrashAfterCommit => self.crash_after_commit(),
            Step::Expire => {
                block_on(self.materializer.expire_cycle(0)).unwrap();
            }
            Step::CleanupOrphansMidCommit => self.cleanup_orphans_mid_commit(),
            Step::CleanupOrphans => {
                let cleaned =
                    block_on(self.materializer.cleanup_orphans_cycle(i64::MAX, 0)).unwrap();
                // 17. The catalog removes orphans itself: it alone knows
                //     which unreferenced files are its in-flight writes.
                let deleted: usize = cleaned.iter().map(|(_, o)| o.deleted).sum();
                if MANAGED.get() && deleted > 0 {
                    self.audited.violations.lock().unwrap().push(format!(
                        "invariant 17 (managed catalog): pg2iceberg's orphan cleanup deletes \
                         {deleted} files"
                    ));
                }
            }
        }
    }
}

// ---------- invariant checks ----------

/// Invariants that must hold after *every* step, not just at quiescence.
/// The events `entry` staged, read from the archive: the materializer
/// deletes staged files once it has applied them.
fn staged_events_of(
    h: &DstHarness,
    entry: &pg2iceberg_coord::LogEntry,
) -> Result<Vec<pg2iceberg_stream::MatEvent>, String> {
    let bytes = h
        .archive
        .archived(&entry.s3_path)
        .ok_or_else(|| format!("{} was never staged", entry.s3_path))?;
    decode_chunk(&bytes).map_err(|e| format!("decode_chunk({}): {e}", entry.s3_path))
}

fn check_step_invariants(h: &DstHarness) -> Result<(), String> {
    // 7. Bounded memory: no transaction, however large, makes the
    //    pipeline hold more than MAX_BUFFERED_ROWS change events.
    let buffered = h.pipeline.buffered_rows();
    if buffered > MAX_BUFFERED_ROWS {
        return Err(format!(
            "invariant 7 (bounded memory): pipeline buffers {buffered} rows > {MAX_BUFFERED_ROWS}"
        ));
    }

    let entries = h.coord.claimed_log(&ident());

    // 8. Bounded staged objects, so the materializer never has to load
    //    one huge file either.
    if let Some(e) = entries
        .iter()
        .find(|e| e.record_count as usize > MAX_BUFFERED_ROWS)
    {
        return Err(format!(
            "invariant 8 (bounded staged object): {} holds {} rows > {MAX_BUFFERED_ROWS}",
            e.s3_path, e.record_count
        ));
    }

    // 9. No torn transactions: each transaction is either entirely in the
    //    claimed log or absent. Staged-but-unclaimed objects don't count —
    //    only claims are visible to the materializer.
    let mut staged = BTreeSet::new();
    for entry in &entries {
        staged.extend(staged_events_of(h, entry)?.into_iter().map(|m| m.lsn));
    }
    let mut by_xid: BTreeMap<u32, Vec<_>> = BTreeMap::new();
    for c in
        h.db.dump_change_events(PUB)
            .map_err(|e| format!("dump_change_events: {e}"))?
            .into_iter()
            .filter(|c| c.table == ident())
    {
        by_xid.entry(c.xid.unwrap_or(0)).or_default().push(c.lsn);
    }
    for (xid, lsns) in &by_xid {
        let claimed = lsns.iter().filter(|l| staged.contains(*l)).count();
        if claimed != 0 && claimed != lsns.len() {
            return Err(format!(
                "invariant 9 (torn transaction): xid {xid} has {claimed} of {} events claimed",
                lsns.len()
            ));
        }
    }

    // 23. Truncation never outruns materialization: every entry not yet
    //     materialized is still in the log, and its file in the object
    //     store — or its rows never reach the table. Materialized is
    //     through the table's log end as its commits record it, or its
    //     cursor if that's further: entries with nothing to commit (a
    //     TRUNCATE of an empty table) move the cursor alone. (A cursor
    //     moved before its commit lands is invariant 5's and 16's.)
    let blob_keys = block_on(h.storage.blob_keys())?;
    let mut tables = vec![ident()];
    if SECOND_TABLE.get() > 0 {
        tables.push(other_ident());
    }
    for table in &tables {
        let logged = block_on(h.audited.load_table(table))
            .map_err(|e| format!("invariant 23: load_table: {e}"))?
            .and_then(|meta| meta.log_ends.get("default").copied())
            .map_or(-1, |end| end as i64);
        let cursor = block_on(h.coord.get_cursor("default", table))
            .map_err(|e| format!("get_cursor failed: {e}"))?
            .unwrap_or(-1);
        let committed = logged.max(cursor);
        let live = block_on(h.coord.read_log(table, 0, 1_000_000))
            .map_err(|e| format!("read_log failed: {e}"))?;
        for entry in h.coord.claimed_log(table) {
            if (entry.end_offset as i64) <= committed {
                continue;
            }
            if !live.contains(&entry) {
                return Err(format!(
                    "invariant 23 (no truncation before materialization): {table} is materialized \
                     through {committed}, and log_index lost [{}, {})",
                    entry.start_offset, entry.end_offset
                ));
            }
            if !blob_keys.contains(object_key(&entry.s3_path)) {
                return Err(format!(
                    "invariant 23 (no truncation before materialization): {table} is materialized \
                     through {committed}, and the object store lost {}, of [{}, {})",
                    entry.s3_path, entry.start_offset, entry.end_offset
                ));
            }
        }
    }

    // 10. Atomic visibility per table — now, and at every commit made
    //     (not while a backfill has the table half loaded)
    //     since the last check (a cycle may commit several times).
    if !h.backfilling {
        block_on(atomic_visibility(&h.storage, &h.db))?;
    }
    if let Some(v) = h.audited.violations.lock().unwrap().first() {
        return Err(v.clone());
    }

    // 11. The materializer's FileIndex is what the catalog holds. (A
    //     distributed worker's is checked after each cycle it writes the
    //     table in: one that doesn't hold the table catches up on taking
    //     it over.)
    if !DISTRIBUTED.get() {
        file_index_matches_catalog(h, &h.materializer, false)?;
    }

    // 12. The catalog's history replays to the table readers see —
    //     before and after snapshot expiry. The FileIndex rebuild,
    //     compaction, orphan cleanup and `verify` all read it.
    //     Both sides are read the same way (by field id, deletes scoped),
    //     so this checks the history alone.
    let readers = block_on(h.storage.engine_rows(&ident()))
        .map_err(|e| format!("invariant 12: readers' view: {e}"))?;
    let history = block_on(async {
        let snapshots = h
            .audited
            .snapshots(&ident())
            .await
            .map_err(|e| e.to_string())?;
        let schema = h
            .audited
            .load_table(&ident())
            .await
            .map_err(|e| e.to_string())?
            .expect("table exists")
            .schema;
        let mut rows = engine_read(
            h.blob_store.as_ref(),
            &schema,
            &live_files_from_history(&snapshots),
        )
        .await?;
        sort_by_pk(&mut rows);
        Ok::<_, String>(rows)
    })
    .map_err(|e| format!("invariant 12: history: {e}"))?;
    if history != readers {
        return Err(format!(
            "invariant 12: Catalog::snapshots replays to {history:?}, readers see {readers:?}"
        ));
    }
    // ... and to the very files readers read, at their sequence numbers:
    // the rows alone can't tell a file that applies nothing (a delete
    // older than every data file) from no file at all.
    // A deletion vector is its blob, not its Puffin file: one file holds
    // many.
    let files = |files: Vec<LiveFile>| -> BTreeSet<(String, i64, Content)> {
        files
            .into_iter()
            .map(|f| {
                let content = match f.content {
                    Content::EqualityDeletes(_) => Content::EqualityDeletes(Vec::new()),
                    content => content,
                };
                (f.path, f.seq, content)
            })
            .collect()
    };
    let readers = files(
        block_on(h.storage.live_files(&ident()))
            .map_err(|e| format!("invariant 12: readers' files: {e}"))?,
    );
    let history = files(live_files_from_history(
        &block_on(h.audited.snapshots(&ident())).map_err(|e| e.to_string())?,
    ));
    if history != readers {
        return Err(format!(
            "invariant 12: Catalog::snapshots replays to files {history:?}, readers read {readers:?}"
        ));
    }

    // 25. Deletion vectors are as the spec has them (see
    //     `check_deletion_vectors`).
    let live = block_on(h.storage.live_files(&ident()))
        .map_err(|e| format!("invariant 25: readers' files: {e}"))?;
    block_on(check_deletion_vectors(h.blob_store.as_ref(), &live))
        .map_err(|e| format!("invariant 25 (deletion vectors): {e}"))?;
    Ok(())
}

/// Invariant 11: the materializer's FileIndex equals a rebuild from the
/// catalog, and each file's live count equals the PKs pointing at it —
/// compaction picks dirty files by those counts, and a file's count
/// running high would make a dirty file look clean.
///
/// The index may lag behind a `compact` job's commit, which moves rows
/// between files but keeps their keys and partitions: it catches up
/// before it's next used. Not once `wrote` — the materializer just
/// committed to the table, and it takes in every commit before its own.
fn file_index_matches_catalog(
    h: &DstHarness,
    m: &Materializer<AuditedCatalog>,
    wrote: bool,
) -> Result<(), String> {
    let Some(index) = m.file_index(&ident()) else {
        return Ok(());
    };
    let at = m.file_index_snapshot(&ident());
    let current = h.current_snapshot();
    if wrote && at != current {
        return Err(format!(
            "invariant 11: after a commit, the FileIndex reflects snapshot {at:?}, the table is at {current:?}"
        ));
    }
    let rebuilt = block_on(pg2iceberg_iceberg::rebuild_from_catalog(
        h.audited.as_ref(),
        h.blob_store.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    ))
    .map_err(|e| format!("rebuild_from_catalog: {e}"))?;
    let Some(keys) = index.all_pks() else {
        // A bounded index, past its budget: it errs, only ever safely.
        return if at == current {
            bounded_index_is_safe(index, &rebuilt)
        } else {
            Ok(())
        };
    };
    let mut pks_per_file: BTreeMap<&str, u64> = BTreeMap::new();
    for pk in &keys {
        let path = index.lookup(pk).expect("an indexed PK has a file");
        *pks_per_file.entry(path).or_default() += 1;
    }
    if index.live_rows_per_file() != pks_per_file {
        return Err(format!(
            "invariant 11: FileIndex live counts {:?} != PKs per file {pks_per_file:?}",
            index.live_rows_per_file()
        ));
    }
    let drifted = if at != current {
        let keys = |fi: &pg2iceberg_iceberg::FileIndex| -> BTreeMap<String, String> {
            fi.all_pks()
                .expect("an index without a budget gives its keys back")
                .iter()
                .map(|pk| (pk.to_string(), format!("{:?}", fi.partitions_for_pk(pk))))
                .collect()
        };
        keys(index) != keys(&rebuilt)
    } else {
        *index != rebuilt
    };
    if drifted {
        return Err(format!(
            "invariant 11: FileIndex drifted from the catalog:\n  materializer={index:?}\n  rebuilt={rebuilt:?}"
        ));
    }
    Ok(())
}

/// Invariant 11, of an index past its budget, against `exact`, the
/// table's without one: it never counts a file's live rows too high,
/// holds no key wrongly, and finds every live key — in the map, or among
/// the evicted files it names for it.
fn bounded_index_is_safe(
    index: &pg2iceberg_iceberg::FileIndex,
    exact: &pg2iceberg_iceberg::FileIndex,
) -> Result<(), String> {
    let exact_live = exact.live_rows_per_file();
    for (path, live) in index.live_rows_per_file() {
        let truly = exact_live.get(path).copied().unwrap_or(0);
        if live > truly {
            return Err(format!(
                "invariant 11: bounded FileIndex counts {live} live rows in {path}, which holds {truly}"
            ));
        }
    }
    for pk in index.mapped_pks() {
        if index.lookup(&pk) != exact.lookup(&pk) {
            return Err(format!(
                "invariant 11: bounded FileIndex holds {pk} in {:?}, the table in {:?}",
                index.lookup(&pk),
                exact.lookup(&pk)
            ));
        }
    }
    for pk in exact
        .all_pks()
        .expect("an index without a budget gives its keys back")
    {
        let holding = exact.lookup(&pk).expect("an indexed PK has a file");
        let found = match index.lookup(&pk) {
            Some(path) => path == holding,
            None => index.may_contain(&pk) && index.candidates(&pk).contains(&holding),
        };
        if !found {
            return Err(format!(
                "invariant 11: bounded FileIndex can't find {pk}, in {holding}: map {:?}, candidates {:?}",
                index.lookup(&pk),
                index.candidates(&pk)
            ));
        }
    }
    Ok(())
}

/// One transaction boundary of the source table, as its WAL replays.
struct Boundary {
    rows: Vec<Row>,
    /// The source's columns then.
    columns: Vec<String>,
    /// Each row's identity in Postgres, by primary key — the same from
    /// its INSERT to its DELETE, through its updates, a key change too —
    /// and how many updates it has had.
    identities: BTreeMap<i32, (u64, u64)>,
}

/// The source table at each of its transaction boundaries, oldest first.
fn boundaries(db: &SimPostgres) -> Result<Vec<Boundary>, String> {
    let events: Vec<_> = db
        .dump_change_events(PUB)
        .map_err(|e| format!("dump_change_events: {e}"))?
        .into_iter()
        .filter(|c| c.table == ident())
        .collect();
    let pk = |r: &Row| match r.get(&ColumnName("id".into())) {
        Some(PgValue::Int4(n)) => *n,
        _ => i32::MAX,
    };
    let mut state: BTreeMap<i32, Row> = BTreeMap::new();
    let mut identities: BTreeMap<i32, (u64, u64)> = BTreeMap::new();
    let mut next_identity: u64 = 0;
    let mut boundaries = vec![Boundary {
        rows: Vec::new(),
        columns: Vec::new(),
        identities: BTreeMap::new(),
    }];
    let mut i = 0;
    let mut last_lsn = None;
    while i < events.len() {
        let xid = events[i].xid;
        // A column dropped since the last transaction takes its values
        // with it: one re-added later starts out NULL. Iceberg can show
        // that state too, once it has applied the drop.
        let columns = db.columns_at(&ident(), events[i].lsn);
        let kept = match last_lsn {
            Some(from) => db.columns_kept(&ident(), from, events[i].lsn),
            None => columns.clone(),
        };
        let dropped = state
            .values()
            .any(|r| r.keys().any(|c| !kept.contains(&c.0)));
        if dropped {
            for row in state.values_mut() {
                row.retain(|c, _| kept.contains(&c.0));
            }
            boundaries.push(Boundary {
                rows: state.values().cloned().collect(),
                columns: columns.clone(),
                identities: identities.clone(),
            });
        }
        // A column added since has, in the rows already there, the value
        // Postgres gave them (its default), which no WAL carries.
        let added: Vec<ColumnName> = columns
            .iter()
            .filter(|c| !kept.contains(c))
            .map(|c| ColumnName(c.clone()))
            .collect();
        if !added.is_empty() && !state.is_empty() {
            let before: BTreeMap<i32, Row> = db
                .rows_at(&ident(), pg2iceberg_core::Lsn(events[i].lsn.0 - 1))
                .into_iter()
                .map(|r| {
                    let r = stored(r);
                    (pk(&r), r)
                })
                .collect();
            for (k, row) in state.iter_mut() {
                for c in &added {
                    if let Some(v) = before.get(k).and_then(|r| r.get(c)) {
                        row.insert(c.clone(), v.clone());
                    }
                }
            }
            boundaries.push(Boundary {
                rows: state.values().cloned().collect(),
                columns: columns.clone(),
                identities: identities.clone(),
            });
        }
        while i < events.len() && events[i].xid == xid {
            let e = &events[i];
            match e.op {
                Op::Insert | Op::Update => {
                    let mut after = stored(e.after.clone().expect("insert/update carries after"));
                    // A key-changing UPDATE moves the row.
                    let old_pk = e.before.as_ref().map(|b| pk(&stored(b.clone())));
                    let (prev, identity) = match old_pk {
                        Some(k) if k != pk(&after) => (state.remove(&k), identities.remove(&k)),
                        _ => (
                            state.get(&pk(&after)).cloned(),
                            identities.get(&pk(&after)).copied(),
                        ),
                    };
                    // Unchanged (TOASTed) columns keep their stored values.
                    for col in &e.unchanged_cols {
                        if let Some(v) = prev.as_ref().and_then(|p| p.get(col)) {
                            after.insert(col.clone(), v.clone());
                        }
                    }
                    let identity = match (e.op, identity) {
                        (Op::Update, Some((identity, updates))) => (identity, updates + 1),
                        _ => {
                            next_identity += 1;
                            (next_identity, 0)
                        }
                    };
                    identities.insert(pk(&after), identity);
                    state.insert(pk(&after), after);
                }
                Op::Delete => {
                    let before = stored(e.before.clone().expect("delete carries before"));
                    state.remove(&pk(&before));
                    identities.remove(&pk(&before));
                }
                _ => {
                    state.clear();
                    identities.clear();
                }
            }
            last_lsn = Some(e.lsn);
            i += 1;
        }
        boundaries.push(Boundary {
            rows: state.values().cloned().collect(),
            columns,
            identities: identities.clone(),
        });
    }
    Ok(boundaries)
}

/// The transaction boundaries `iceberg` — the table's rows, sorted by
/// primary key — matches. Compared on the source's columns at each:
/// Iceberg keeps dropped columns, and learns of a schema change only with
/// the table's next change (a column dropped then re-added still reads as
/// the dropped one until then).
fn matching_boundaries(iceberg: &[Row], db: &SimPostgres) -> Result<Vec<Boundary>, String> {
    Ok(boundaries(db)?
        .into_iter()
        .filter(|b| {
            on_columns(&b.columns, iceberg.to_vec()) == on_columns(&b.columns, b.rows.clone())
        })
        .collect())
}

/// Invariant 10: Iceberg matches PG as of some transaction boundary.
/// Lagging behind is fine; a partly applied transaction is not.
async fn atomic_visibility(storage: &Storage, db: &SimPostgres) -> Result<(), String> {
    let mut iceberg = storage.engine_rows(&ident()).await?;
    sort_by_pk(&mut iceberg);
    if matching_boundaries(&iceberg, db)?.is_empty() {
        return Err(format!(
            "invariant 10 (atomic visibility): Iceberg state matches no transaction boundary: {iceberg:?}"
        ));
    }
    Ok(())
}

/// What the commits so far showed of each source row's lineage
/// ([`lineage_follows_rows`]).
#[derive(Default)]
struct RowHistory {
    /// By the row's identity in Postgres: the row id it was seen with,
    /// and the number of updates it had then, with its last-updated
    /// sequence number — when the boundary Iceberg was at told them.
    by_identity: BTreeMap<u64, (i64, Option<(u64, i64)>)>,
    /// Which row each row id was seen on.
    by_row_id: BTreeMap<i64, u64>,
}

/// 26. A row's lineage follows the source row: on a v3 table, an update
///     — of a key too — keeps the row's id and gives it the sequence
///     number of the commit that applied it; a row deleted and inserted
///     again is a new row, with a new id. pg2iceberg finds each row it
///     replaces — its deletion vector names it — so it reads the id it
///     had: the spec has a writer that modifies a row keep it.
///
/// Checked against every transaction boundary Iceberg's rows match
/// (invariant 10): where several do and disagree on which source row a
/// key holds, Iceberg's must fit one of them, and teaches nothing.
async fn lineage_follows_rows(
    storage: &Storage,
    db: &SimPostgres,
    history: &Mutex<RowHistory>,
) -> Result<(), String> {
    let Some(lineage) = storage.lineage(&ident()).await? else {
        return Ok(());
    };
    let mut iceberg = storage.engine_rows(&ident()).await?;
    sort_by_pk(&mut iceberg);
    let candidates = matching_boundaries(&iceberg, db)?;
    let mut history = history.lock().unwrap();
    for (row, row_id, seq) in lineage.values() {
        let pk = match row.get(&ColumnName("id".into())) {
            Some(PgValue::Int4(n)) => *n,
            _ => continue,
        };
        let options: BTreeSet<(u64, u64)> = candidates
            .iter()
            .filter_map(|b| b.identities.get(&pk).copied())
            .collect();
        let fits = |&(identity, updates): &(u64, u64)| -> Result<(), String> {
            if let Some((was_id, was)) = history.by_identity.get(&identity) {
                if was_id != row_id {
                    return Err(format!(
                        "{row:?} had row id {was_id}, now {row_id}: an update gave it a new one"
                    ));
                }
                if let Some((was_updates, was_seq)) = was {
                    if updates > *was_updates && seq <= was_seq {
                        return Err(format!(
                            "{row:?} was updated since it had last-updated sequence number \
                             {was_seq}, but has {seq}"
                        ));
                    }
                }
            }
            match history.by_row_id.get(row_id) {
                Some(other) if *other != identity => Err(format!(
                    "{row:?} has row id {row_id}, another row's: a row inserted again took \
                     the id of the one deleted"
                )),
                _ => Ok(()),
            }
        };
        let fit: Vec<Result<(), String>> = options.iter().map(fits).collect();
        if let Some(Err(e)) = fit.first().filter(|_| fit.iter().all(Result::is_err)) {
            return Err(format!("invariant 26 (lineage follows the row): {e}"));
        }
        let identities: BTreeSet<u64> = options.iter().map(|(identity, _)| *identity).collect();
        let [identity] = identities.into_iter().collect::<Vec<_>>()[..] else {
            continue;
        };
        let seen = history
            .by_identity
            .entry(identity)
            .or_insert((*row_id, None));
        if let [(_, updates)] = options.iter().collect::<Vec<_>>()[..] {
            seen.1 = Some((*updates, *seq));
        }
        history.by_row_id.insert(*row_id, identity);
    }
    Ok(())
}

/// A catalog that holds a compaction commit back instead of applying it,
/// so another process's pass can commit after the table moved on.
struct HeldCompaction {
    inner: Arc<AuditedCatalog>,
    held: Mutex<Option<PreparedCompaction>>,
}

#[async_trait::async_trait]
impl Catalog for HeldCompaction {
    async fn ensure_namespace(&self, ns: &Namespace) -> pg2iceberg_iceberg::Result<()> {
        self.inner.ensure_namespace(ns).await
    }
    async fn load_table(
        &self,
        ident: &TableIdent,
    ) -> pg2iceberg_iceberg::Result<Option<TableMetadata>> {
        self.inner.load_table(ident).await
    }
    async fn create_table(
        &self,
        schema: &TableSchema,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        self.inner.create_table(schema).await
    }
    async fn commit_snapshot(
        &self,
        prepared: PreparedCommit,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        self.inner.commit_snapshot(prepared).await
    }
    async fn commit_snapshots(
        &self,
        steps: Vec<PreparedCommit>,
        log_range: Option<LogRange>,
        remove_properties: BTreeSet<String>,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        self.inner
            .commit_snapshots(steps, log_range, remove_properties)
            .await
    }
    async fn commit_compaction(
        &self,
        prepared: PreparedCompaction,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        let ident = prepared.ident.clone();
        *self.held.lock().unwrap() = Some(prepared);
        Ok(self.inner.load_table(&ident).await?.expect("table exists"))
    }
    async fn evolve_schema(
        &self,
        ident: &TableIdent,
        changes: Vec<SchemaChange>,
        set_properties: BTreeMap<String, String>,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        self.inner
            .evolve_schema(ident, changes, set_properties)
            .await
    }
    async fn snapshots(&self, ident: &TableIdent) -> pg2iceberg_iceberg::Result<Vec<Snapshot>> {
        self.inner.snapshots(ident).await
    }
}

/// The materializer's catalog in the DST: delegates to the in-memory
/// catalog and checks invariant 10 after every commit — the moments a
/// reader could observe the table — since one materializer cycle can
/// commit several times between two DST steps.
struct AuditedCatalog {
    inner: Arc<dyn Catalog>,
    storage: Storage,
    db: SimPostgres,
    violations: Mutex<Vec<String>>,
    /// When set, the next multi-step commit fails without committing.
    fail_next_commit: std::sync::atomic::AtomicBool,
    /// When set, the commit after the next schema change fails without
    /// committing — a crash between the two.
    fail_commit_after_schema_change: std::sync::atomic::AtomicBool,
    /// When set, commits aren't audited — for tests that count blob reads
    /// (an audit reads the whole table).
    audit_paused: std::sync::atomic::AtomicBool,
    /// When set, the next commit — data or compaction — applies and then
    /// reports failure, as a REST catalog does when the response is lost
    /// (a timeout, a 502/504): "commit state unknown".
    lose_next_response: std::sync::atomic::AtomicBool,
    /// Another process's compaction pass, committed first when the next
    /// commit — data or compaction — is.
    land_before_next_commit: Mutex<Option<HeldPass>>,
    /// `maintain`'s orphan cleanup, run first when the next commit — data
    /// or compaction — is ([`Step::CleanupOrphansMidCommit`]).
    cleanup_before_next_commit: Mutex<Option<CleanupHook>>,
    /// Another engine's upgrade of the tables to v3, made first when the
    /// next commit — data or compaction — is
    /// ([`Step::UpgradeToV3MidCommit`]).
    upgrade_before_next_commit: std::sync::atomic::AtomicBool,
    /// Where a pg2iceberg process records its writes, as every one does
    /// (see `CachingCatalog`).
    coord: Arc<dyn Coordinator>,
    /// Per table and cursor group, how far commits that landed applied
    /// the log (invariant 16).
    applied: Mutex<BTreeMap<(TableIdent, String), u64>>,
    /// Whether the catalog maintains the table itself (`MANAGED`).
    managed: bool,
    /// What the commits so far showed of the source rows' lineage
    /// (invariant 26).
    rows: Mutex<RowHistory>,
}

/// A `maintain` process's orphan cleanup, held for
/// [`AuditedCatalog::cleanup_before_next_commit`].
type CleanupHook =
    Box<dyn FnOnce() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send>;

/// A compaction pass held for [`AuditedCatalog::land_before_next_commit`].
enum HeldPass {
    /// A `pg2iceberg compact` job's.
    Job(PreparedCompaction),
    /// The catalog's own, and whether its outputs take the commit's
    /// sequence number.
    Catalog(PreparedCompaction, bool),
}

impl AuditedCatalog {
    /// 27. pg2iceberg creates each table in the format version configured
    ///     for it: its own (`tables[].iceberg.format_version`), else the
    ///     sink's (`sink.format_version`) — as the table is, not as the
    ///     catalog's response says.
    async fn check_created_format_version(&self, ident: &TableIdent) {
        let want = created_format_version(ident) == pg2iceberg_iceberg::FormatVersion::V3;
        match self.storage.is_v3(ident).await {
            Ok(v3) if v3 == want => {}
            Ok(v3) => self.violations.lock().unwrap().push(format!(
                "invariant 27 (format version): pg2iceberg created {ident} {}, configured {:?}",
                if v3 { "v3" } else { "v2" },
                created_format_version(ident),
            )),
            Err(e) => self
                .violations
                .lock()
                .unwrap()
                .push(format!("invariant 27: {ident}'s format version: {e}")),
        }
    }

    /// 24. A v3 table takes no new equality deletes: pg2iceberg deletes
    ///     its rows through deletion vectors, as v4 requires. (Those it
    ///     took while v2 stay, until compaction retires them.)
    async fn check_deletes_by_vector(&self, ident: &TableIdent, equality_deletes: usize) {
        if equality_deletes == 0 {
            return;
        }
        match self.storage.is_v3(ident).await {
            Ok(false) => {}
            Ok(true) => self.violations.lock().unwrap().push(format!(
                "invariant 24 (deletion vectors): pg2iceberg commits {equality_deletes} \
                 equality delete files to v3 table {ident}"
            )),
            Err(e) => self
                .violations
                .lock()
                .unwrap()
                .push(format!("invariant 24: {ident}'s format version: {e}")),
        }
    }

    /// `result` of a commit that applied; turned into an error if this
    /// commit's response is to be lost.
    fn respond<T>(&self, result: T) -> pg2iceberg_iceberg::Result<T> {
        if self
            .lose_next_response
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(pg2iceberg_iceberg::IcebergError::Other(
                "commit applied, response lost".into(),
            ));
        }
        Ok(result)
    }
}

impl AuditedCatalog {
    /// Commit [`Self::land_before_next_commit`]'s pass, if one is held —
    /// after [`Self::cleanup_before_next_commit`]'s cleanup, if one is.
    async fn land_other_pass(&self) -> pg2iceberg_iceberg::Result<()> {
        if self
            .upgrade_before_next_commit
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            for table in [ident(), other_ident()] {
                if self.inner.load_table(&table).await?.is_some()
                    && !self.storage.is_v3(&table).await.unwrap()
                {
                    self.storage.upgrade_to_v3(&table).await.unwrap();
                }
            }
        }
        let cleanup = self.cleanup_before_next_commit.lock().unwrap().take();
        if let Some(cleanup) = cleanup {
            cleanup().await;
        }
        let pass = self.land_before_next_commit.lock().unwrap().take();
        let result = match pass {
            None => return Ok(()),
            Some(HeldPass::Job(pass)) => {
                let table = pass.ident.clone();
                let result = self
                    .keeping_lineage(
                        &table,
                        "a compaction job",
                        self.inner.commit_compaction(pass),
                    )
                    .await
                    .map(drop);
                self.coord.bump_table_epoch(&table).await.unwrap();
                self.coord
                    .end_write(&table, writers::COMPACT_COMMAND)
                    .await
                    .unwrap();
                result
            }
            // Another engine's: no pg2iceberg process hears of it.
            Some(HeldPass::Catalog(pass, own_sequence_number)) => {
                let table = pass.ident.clone();
                self.keeping_lineage(
                    &table,
                    "the catalog's compaction",
                    self.storage
                        .commit_catalog_rewrite(pass, own_sequence_number),
                )
                .await
            }
        };
        match result {
            // The pass lost to a newer rewrite of its files, or (the
            // catalog's, at its own sequence number) to a delete: its
            // process fails, not this commit.
            Ok(()) | Err(pg2iceberg_iceberg::IcebergError::Conflict(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// 17. Where the catalog maintains the table, pg2iceberg leaves the
    ///     data files and the snapshots to it: rewriting them too doubles
    ///     the work and races the catalog's own passes.
    async fn check_leaves_maintenance_to_the_catalog(&self, prepared: &PreparedCompaction) {
        if !self.managed {
            return;
        }
        let data: BTreeSet<String> = match self.storage.live_files(&prepared.ident).await {
            Ok(files) => files
                .into_iter()
                .filter(|f| f.is_data())
                .map(|f| f.path)
                .collect(),
            Err(e) => {
                self.violations.lock().unwrap().push(e);
                return;
            }
        };
        let rewritten: Vec<&String> = prepared
            .removed_paths
            .iter()
            .filter(|p| data.contains(*p))
            .collect();
        if !prepared.added_data_files.is_empty() || !rewritten.is_empty() {
            self.violations.lock().unwrap().push(format!(
                "invariant 17 (managed catalog): pg2iceberg rewrites data files {rewritten:?} \
                 into {} new ones",
                prepared.added_data_files.len()
            ));
        }
    }

    async fn audit(&self) {
        if self.audit_paused.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        if let Err(e) = atomic_visibility(&self.storage, &self.db).await {
            self.violations
                .lock()
                .unwrap()
                .push(format!("after a commit: {e}"));
        }
        if let Err(e) = lineage_follows_rows(&self.storage, &self.db, &self.rows).await {
            self.violations
                .lock()
                .unwrap()
                .push(format!("after a commit: {e}"));
        }
    }

    /// Run `commit`, `who`'s, which only moves rows: a compaction's, or a
    /// removal of delete files.
    ///
    /// 21. A commit that only moves rows keeps their lineage: on a v3
    ///     table, each row it leaves live has the row id and last-updated
    ///     sequence number it had before. Engines that read the table
    ///     incrementally tell rows apart by id, and tell what changed by
    ///     the sequence number.
    async fn keeping_lineage<T>(
        &self,
        ident: &TableIdent,
        who: &str,
        commit: impl std::future::Future<Output = pg2iceberg_iceberg::Result<T>>,
    ) -> pg2iceberg_iceberg::Result<T> {
        let before = self.storage.lineage(ident).await;
        let result = commit.await;
        // Whether or not it says it applied: a lost response applied.
        let after = self.storage.lineage(ident).await;
        let violation = match (before, after) {
            (Ok(Some(before)), Ok(Some(after))) => lineage_kept(&before, &after)
                .err()
                .map(|e| format!("invariant 21 (row lineage): {who} on {ident}: {e}")),
            (Ok(_), Ok(_)) => None,
            (Err(e), _) => Some(format!("before {who} on {ident}: {e}")),
            (_, Err(e)) => Some(format!("after {who} on {ident}: {e}")),
        };
        if let Some(v) = violation {
            self.violations.lock().unwrap().push(v);
        }
        result
    }
}

/// Every row live both `before` and `after` keeps its row id and
/// last-updated sequence number.
fn lineage_kept(before: &Lineage, after: &Lineage) -> Result<(), String> {
    for (key, (row, id, seq)) in after {
        let Some((_, was_id, was_seq)) = before.get(key) else {
            continue;
        };
        if (id, seq) != (was_id, was_seq) {
            return Err(format!(
                "row {row:?} had row id {was_id} and last-updated sequence number {was_seq}, \
                 now {id} and {seq}"
            ));
        }
    }
    Ok(())
}

#[async_trait::async_trait]
impl Catalog for AuditedCatalog {
    async fn ensure_namespace(&self, ns: &Namespace) -> pg2iceberg_iceberg::Result<()> {
        self.inner.ensure_namespace(ns).await
    }
    async fn load_table(
        &self,
        ident: &TableIdent,
    ) -> pg2iceberg_iceberg::Result<Option<TableMetadata>> {
        self.inner.load_table(ident).await
    }
    async fn create_table(
        &self,
        schema: &TableSchema,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        let meta = self.inner.create_table(schema).await?;
        self.check_created_format_version(&schema.ident).await;
        Ok(meta)
    }
    async fn commit_snapshot(
        &self,
        prepared: PreparedCommit,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        let ident = prepared.ident.clone();
        let equality_deletes = prepared.equality_deletes.len();
        let meta = self.inner.commit_snapshot(prepared).await?;
        self.check_deletes_by_vector(&ident, equality_deletes).await;
        self.audit().await;
        let meta = self.respond(meta)?;
        Ok(meta)
    }
    async fn commit_snapshots(
        &self,
        steps: Vec<PreparedCommit>,
        log_range: Option<LogRange>,
        remove_properties: BTreeSet<String>,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        if self
            .fail_next_commit
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(pg2iceberg_iceberg::IcebergError::Other(
                "injected: commit_snapshots".into(),
            ));
        }
        self.land_other_pass().await?;
        let ident = steps.first().map(|s| s.ident.clone());
        let equality_deletes = steps.iter().map(|s| s.equality_deletes.len()).sum();
        let meta = self
            .inner
            .commit_snapshots(steps, log_range.clone(), remove_properties)
            .await?;
        if let Some(ident) = &ident {
            self.check_deletes_by_vector(ident, equality_deletes).await;
        }
        // 16. Each log entry is applied at most once: a commit's range
        //     starts where the last one that landed ended, or later.
        if let (Some(ident), Some(range)) = (ident, log_range) {
            let mut applied = self.applied.lock().unwrap();
            let end = applied
                .entry((ident.clone(), range.group.clone()))
                .or_default();
            if range.start < *end {
                self.violations.lock().unwrap().push(format!(
                    "invariant 16 (log applied at most once): {ident} ({}) commits log [{}, {}), \
                     but commits already applied it up to {end}",
                    range.group, range.start, range.end
                ));
            }
            *end = (*end).max(range.end);
        }
        self.audit().await;
        let meta = self.respond(meta)?;
        Ok(meta)
    }
    async fn commit_compaction(
        &self,
        prepared: PreparedCompaction,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        self.land_other_pass().await?;
        self.check_leaves_maintenance_to_the_catalog(&prepared)
            .await;
        let table = prepared.ident.clone();
        let meta = self
            .keeping_lineage(
                &table,
                "pg2iceberg's compaction",
                self.inner.commit_compaction(prepared),
            )
            .await?;
        self.audit().await;
        let meta = self.respond(meta)?;
        Ok(meta)
    }
    async fn evolve_schema(
        &self,
        ident: &TableIdent,
        changes: Vec<SchemaChange>,
        set_properties: BTreeMap<String, String>,
    ) -> pg2iceberg_iceberg::Result<TableMetadata> {
        let meta = self
            .inner
            .evolve_schema(ident, changes, set_properties)
            .await?;
        if self
            .fail_commit_after_schema_change
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.fail_next_commit
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(meta)
    }
    async fn expire_snapshots(
        &self,
        ident: &TableIdent,
        retention_ms: i64,
    ) -> pg2iceberg_iceberg::Result<usize> {
        if self.managed {
            self.violations.lock().unwrap().push(format!(
                "invariant 17 (managed catalog): pg2iceberg expires {ident}'s snapshots"
            ));
        }
        self.inner.expire_snapshots(ident, retention_ms).await
    }
    async fn snapshots(&self, ident: &TableIdent) -> pg2iceberg_iceberg::Result<Vec<Snapshot>> {
        self.inner.snapshots(ident).await
    }
}

/// pgoutput tells pg2iceberg about a schema change only with the table's
/// next change; until a write comes, Iceberg can't reflect it — a column
/// dropped and re-added still shows its old values. That write comes
/// eventually: make it now, writing a row back unchanged, so the end
/// state compares what pg2iceberg can know.
fn write_after_schema_change(h: &DstHarness) {
    if !h.db.relation_changed_since_last_change(&ident()) {
        return;
    }
    if let Some(row) = h.db.read_table(&ident()).unwrap().into_iter().next() {
        let mut tx = h.db.begin_tx();
        tx.update(&ident(), row);
        tx.commit(Timestamp(0)).unwrap();
    }
}

fn check_invariants(h: &mut DstHarness) -> Result<(), String> {
    // The materializer's own pass commits once written, as on `run`'s
    // task. One a restart dropped left its write in flight recorded,
    // which the restarted process's next pass ends — `run` passes over
    // every table, due or not (invariant 19).
    h.run_step(&Step::BackgroundCompactCommit);
    if std::mem::take(&mut h.background_dropped) {
        h.run_step(&Step::BackgroundCompactPlan);
        h.run_step(&Step::BackgroundCompactCommit);
    }
    // The upgrade comes, if the workload didn't bring it.
    h.upgrade_to_v3();
    while h.backfilling {
        h.backfill_chunk();
    }
    write_after_schema_change(h);
    // Reach quiescence: drain WAL, flush, ack, then materialize until idle.
    // Loop because a flush may produce events the materializer hasn't seen.
    h.drive();
    h.flush_and_ack();
    // Drain materializer; safety bound to catch infinite loops.
    // A cycle whose commit response was lost (`None`) did work: retry.
    for _ in 0..1000 {
        let a = h.materialize();
        let b = h.materialize_other();
        if a == Some(0) && b == Some(0) {
            break;
        }
    }
    // A cycle truncates what the ones before it applied, as it applies
    // more; the last may have moved a cursor with nothing to commit.
    h.materialize();
    h.materialize_other();

    // 10, 16. Every commit along the way.
    if let Some(v) = h.audited.violations.lock().unwrap().first() {
        return Err(v.clone());
    }

    // 19. A write is recorded in flight only while it is: once its writer
    //     commits what it uploaded, or gives it up, orphan cleanup may
    //     delete what's left. A `compact` job yet to commit is one still.
    let job_held = h.pending_external.is_some()
        || matches!(
            *h.audited.land_before_next_commit.lock().unwrap(),
            Some(HeldPass::Job(_))
        );
    let mut tables = vec![ident()];
    if SECOND_TABLE.get() > 0 {
        tables.push(other_ident());
    }
    for table in &tables {
        let stale: Vec<String> = block_on(h.coord.writes_in_flight(table))
            .map_err(|e| format!("writes_in_flight failed: {e}"))?
            .into_iter()
            .filter(|w| !(job_held && *table == ident() && w.writer == writers::COMPACT_COMMAND))
            .map(|w| w.writer)
            .collect();
        if !stale.is_empty() {
            return Err(format!(
                "invariant 19 (writes in flight end): at quiescence, {table} records writes in \
                 flight by {stale:?}"
            ));
        }
    }

    // 6. No WAL retention at quiescence: the slot is acked up to the end
    //    of WAL, including WAL that only touched unpublished tables.
    //    Otherwise PG can't recycle it until the next published change.
    let slot =
        h.db.slot_state(SLOT)
            .map_err(|e| format!("slot_state failed: {e}"))?;
    let wal_end = h.db.current_lsn();
    if slot.confirmed_flush_lsn != wal_end {
        return Err(format!(
            "invariant 6 (WAL retention): slot confirmed_flush_lsn {:?} != WAL end {wal_end:?} at quiescence",
            slot.confirmed_flush_lsn
        ));
    }

    let live = block_on(h.coord.read_log(&ident(), 0, 1_000_000))
        .map_err(|e| format!("read_log failed: {e}"))?;
    let entries = h.coord.claimed_log(&ident());

    // 1. Every log_index s3_path resolves in blob_store.
    let blob_keys = block_on(h.storage.blob_keys())?;
    for entry in &live {
        if !blob_keys.contains(object_key(&entry.s3_path)) {
            return Err(format!(
                "invariant 1 (blob completeness) violated: log_index references {} but blob_store doesn't have it",
                entry.s3_path
            ));
        }
    }

    // 22. The staged log keeps what's left to apply, and the entry the
    //     table's cursor sits at the end of — nothing before it: by the
    //     cycle after the one that applied them, those entries are gone
    //     from log_index, and their files from the object store.
    //     Otherwise both grow with every flush, forever.
    let mut tables = vec![ident()];
    if SECOND_TABLE.get() > 0 {
        tables.push(other_ident());
    }
    for table in &tables {
        let cursor = block_on(h.coord.get_cursor("default", table))
            .map_err(|e| format!("get_cursor failed: {e}"))?
            .unwrap_or(-1);
        let live = block_on(h.coord.read_log(table, 0, 1_000_000))
            .map_err(|e| format!("read_log failed: {e}"))?;
        // The watcher finds where the log is applied to by it.
        if cursor > 0 && !live.iter().any(|e| e.end_offset as i64 >= cursor) {
            return Err(format!(
                "invariant 22 (bounded staged log): {table}'s cursor is at {cursor}, and no \
                 entry of its log ends there: {live:?}"
            ));
        }
        for entry in h.coord.claimed_log(table) {
            if (entry.end_offset as i64) >= cursor {
                continue;
            }
            if live.contains(&entry) {
                return Err(format!(
                    "invariant 22 (bounded staged log): {table}'s cursor is at {cursor}, \
                     and log_index still holds [{}, {})",
                    entry.start_offset, entry.end_offset
                ));
            }
            if blob_keys.contains(object_key(&entry.s3_path)) {
                return Err(format!(
                    "invariant 22 (bounded staged log): {table}'s cursor is at {cursor}, \
                     and the object store still holds {}, of [{}, {})",
                    entry.s3_path, entry.start_offset, entry.end_offset
                ));
            }
        }
    }

    // 2. Contiguous offsets per table, from 0 for all ever claimed; the
    //    log still held is the end of them.
    if !entries.ends_with(&live) {
        return Err(format!(
            "invariant 2 (contiguous offsets): log_index holds {live:?}, not the end of the \
             claimed {entries:?}"
        ));
    }
    let mut prev_end = 0u64;
    for entry in &entries {
        if entry.start_offset != prev_end {
            return Err(format!(
                "invariant 2 (contiguous offsets) violated: prev_end={} but next start={}",
                prev_end, entry.start_offset
            ));
        }
        if entry.end_offset != entry.start_offset + entry.record_count {
            return Err(format!(
                "invariant 2 (offset arithmetic): start={}, end={}, record_count={}",
                entry.start_offset, entry.end_offset, entry.record_count
            ));
        }
        prev_end = entry.end_offset;
    }

    // 3. pipeline.flushed_lsn <= slot.confirmed_flush_lsn (after ack).
    let slot =
        h.db.slot_state(SLOT)
            .map_err(|e| format!("slot_state: {e}"))?;
    if h.pipeline.flushed_lsn() > slot.confirmed_flush_lsn {
        return Err(format!(
            "invariant 3 (LSN ordering): pipeline.flushed_lsn={} > slot.confirmed_flush_lsn={}",
            h.pipeline.flushed_lsn(),
            slot.confirmed_flush_lsn
        ));
    }

    // 4. Sorted staged events == sorted committed WAL events.
    //    (Read only blobs that are in coord — orphans from a hypothetical
    //    mid-flush crash would be ignored. We don't currently produce orphans
    //    in this harness, but this keeps the check robust to future expansion.)
    let mut staged_events = Vec::new();
    for entry in &entries {
        staged_events.append(&mut staged_events_of(h, entry)?);
    }
    // Staging is exactly-once: the stream resumes past the last
    // transaction staged — at its commit's end, not its commit LSN — so
    // Postgres doesn't send it again after a crash or a reconnect. Staged
    // twice, it would be applied twice: a v3 table's rows it deleted and
    // inserted again, or moved to another key, would take new row ids
    // (invariant 26). So per transaction, staging holds its events, once.
    // 14. Staging keeps commit order: it never stages an older transaction
    //     after a newer one: the materializer applies the log in order,
    //     so that would publish the older transaction's rows over the
    //     newer ones. Snapshot chunks interleave with CDC by design.
    let mut last: Option<(u32, pg2iceberg_core::Lsn)> = None;
    for e in &staged_events {
        let Some(xid) = e
            .xid
            .filter(|x| *x < pg2iceberg_snapshot::SNAPSHOT_XID_BASE)
        else {
            continue;
        };
        if last.is_some_and(|(x, _)| x == xid) {
            continue;
        }
        let commit = h.db.commit_lsn(xid);
        if let Some((prev, prev_commit)) = last {
            if commit <= prev_commit {
                return Err(format!(
                    "invariant 14 (commit order): xid {xid} (commit {commit:?}) staged after \
                     xid {prev} (commit {prev_commit:?})"
                ));
            }
        }
        last = Some((xid, commit));
    }
    let mut staged: BTreeMap<u32, Vec<pg2iceberg_stream::MatEvent>> = BTreeMap::new();
    // Staged schema changes aren't WAL changes.
    for e in staged_events.into_iter().filter(|e| e.op != Op::Relation) {
        staged.entry(e.xid.unwrap_or(0)).or_default().push(e);
    }
    // What staging should hold for each WAL event: its row as sent, except
    // that the pipeline splits a key-changing UPDATE into a Delete of the
    // old key and an Update of the new one (taking unchanged TOAST values
    // from the old tuple when it has them), and a TRUNCATE carries no row.
    // On the wire every change carries its transaction's commit LSN.
    let id = ColumnName("id".into());
    let mut expected: BTreeMap<u32, Vec<(pg2iceberg_core::Lsn, Op, Row)>> = BTreeMap::new();
    for c in
        h.db.dump_change_events_as_sent(PUB)
            .map_err(|e| format!("dump_change_events: {e}"))?
            .into_iter()
            .filter(|c| c.table == ident())
    {
        let xid = c.xid.unwrap_or(0);
        if h.db.commit_lsn(xid) <= h.slot_start {
            // Before the slot: only the snapshot carries it.
            continue;
        }
        let lsn = if WIRE.get() {
            h.db.commit_lsn(xid)
        } else {
            c.lsn
        };
        let row = |r: &Option<Row>| {
            r.clone().ok_or_else(|| {
                format!("invariant 4: WAL event at lsn={} has no payload row", c.lsn)
            })
        };
        let tx = expected.entry(xid).or_default();
        match c.op {
            Op::Update
                if c.before.is_some()
                    && c.before.as_ref().map(|b| b.get(&id))
                        != c.after.as_ref().map(|a| a.get(&id)) =>
            {
                let before = row(&c.before)?;
                let mut after = row(&c.after)?;
                for col in &c.unchanged_cols {
                    match before.get(col) {
                        Some(v) if *v != PgValue::Null => {
                            after.insert(col.clone(), v.clone());
                        }
                        _ => {}
                    }
                }
                tx.push((lsn, Op::Delete, before));
                tx.push((lsn, Op::Update, after));
            }
            Op::Insert | Op::Update => tx.push((lsn, c.op, row(&c.after)?)),
            Op::Delete => tx.push((lsn, Op::Delete, row(&c.before)?)),
            Op::Truncate => tx.push((lsn, Op::Truncate, Row::new())),
            _ => return Err(format!("invariant 4: unexpected op in WAL: {:?}", c.op)),
        }
    }
    // The snapshot stages its chunks as synthetic transactions.
    staged.retain(|xid, _| expected.contains_key(xid) || !BACKFILL.get());
    if staged.keys().ne(expected.keys()) {
        return Err(format!(
            "invariant 4 (WAL == staged): staged transactions {:?}, WAL transactions {:?}",
            staged.keys().collect::<Vec<_>>(),
            expected.keys().collect::<Vec<_>>()
        ));
    }
    for (xid, want) in &expected {
        let got = &staged[xid];
        if got.len() != want.len() {
            return Err(format!(
                "invariant 4 (staged once): xid {xid} staged {} events, not its {}",
                got.len(),
                want.len()
            ));
        }
        for (m, (lsn, op, row)) in got.iter().zip(want) {
            if m.lsn != *lsn || m.op != *op || m.row != *row {
                return Err(format!(
                    "invariant 4: xid {xid} staged ({}, {:?}, {:?}), WAL ({lsn}, {op:?}, {row:?})",
                    m.lsn, m.op, m.row
                ));
            }
        }
    }

    // 5. Iceberg materialized state == PG ground truth.
    let mut iceberg_rows = block_on(h.storage.engine_rows(&ident()))
        .map_err(|e| format!("read_materialized_state: {e}"))?;
    sort_by_pk(&mut iceberg_rows);

    let mut pg_rows =
        h.db.read_table(&ident())
            .map(stored_rows)
            .map_err(|e| format!("read_table: {e}"))?;
    sort_by_pk(&mut pg_rows);

    let iceberg_rows = on_source_columns(&h.db, iceberg_rows);
    let pg_rows = on_source_columns(&h.db, pg_rows);
    if iceberg_rows != pg_rows {
        return Err(format!(
            "invariant 5 (PG == Iceberg) violated:\n  pg={pg_rows:?}\n  iceberg={iceberg_rows:?}"
        ));
    }

    // 5b. The second table: PG == Iceberg, apart from the first.
    if SECOND_TABLE.get() > 0 {
        let iceberg = block_on(h.storage.engine_rows(&other_ident()))
            .map_err(|e| format!("read {}: {e}", other_ident()))?;
        let mut pg =
            h.db.read_table(&other_pg_ident())
                .map_err(|e| e.to_string())?;
        sort_by_pk(&mut pg);
        let cols = [ColumnName("id".into()), note(), ColumnName("qty".into())];
        let keep = |rows: Vec<Row>| -> Vec<Row> {
            rows.into_iter()
                .map(|r| {
                    cols.iter()
                        .map(|c| (c.clone(), r.get(c).cloned().unwrap_or(PgValue::Null)))
                        .collect()
                })
                .collect()
        };
        let (iceberg, pg) = (keep(iceberg), keep(pg));
        if iceberg != pg {
            return Err(format!(
                "invariant 5 ({} → {}): pg={pg:?}\n  iceberg={iceberg:?}",
                other_pg_ident(),
                other_ident()
            ));
        }
    }

    // 13. `pg2iceberg verify`, run as the binary runs it — with the schema
    //     discovered from the source — finds the tables equal: they are
    //     (5). A difference it reports is a false alarm.
    let diff = block_on(pg2iceberg_validate::verify::verify_table(
        &h.db,
        h.audited.as_ref(),
        h.blob_store.as_ref(),
        &discovered_schema(&h.db),
        3,
    ))
    .map_err(|e| format!("invariant 13: verify: {e}"))?;
    if !diff.is_empty() {
        return Err(format!(
            "invariant 13 (verify finds PG == Iceberg): it reports {diff:?}"
        ));
    }

    // 15. The snapshot summary's totals count the table's files: engines
    //     plan with them, and some answer `count()` from them.
    block_on(h.storage.summary_counts_live_files(&ident()))
        .map_err(|e| format!("invariant 15: {e}"))?;

    // 20. Row lineage is whole (see `Storage::lineage`), at quiescence as
    //     after every commit.
    block_on(h.storage.lineage(&ident()))?;

    // 27. Each table is still in the format version pg2iceberg created it
    //     in — v3, if another engine upgraded it (`V3_UPGRADED`, which has
    //     by now): pg2iceberg changes no table's.
    let mut tables = vec![ident()];
    if SECOND_TABLE.get() > 0 {
        tables.push(other_ident());
    }
    for table in tables {
        let want = V3_UPGRADED.get()
            || created_format_version(&table) == pg2iceberg_iceberg::FormatVersion::V3;
        let v3 = block_on(h.storage.is_v3(&table))?;
        if v3 != want {
            return Err(format!(
                "invariant 27 (format version): {table} is {}, but was created {:?}{}",
                if v3 { "v3" } else { "v2" },
                created_format_version(&table),
                if V3_UPGRADED.get() {
                    " and upgraded to v3"
                } else {
                    ""
                },
            ));
        }
    }
    if let Some(v) = h.audited.violations.lock().unwrap().first() {
        return Err(v.clone());
    }

    Ok(())
}

fn sort_by_pk(rows: &mut [Row]) {
    rows.sort_by_key(|r| match r.get(&ColumnName("id".into())) {
        Some(PgValue::Int4(n)) => *n,
        _ => i32::MAX,
    });
}

/// Relaxed invariant set for snapshot-aware tests.
///
/// Invariant 4 (`staged events == WAL events sorted by LSN`) doesn't apply
/// once the snapshot phase is in play: snapshot stages all rows at
/// `snap_lsn`, while their WAL counterparts have varying earlier LSNs. The
/// LSN-sorted comparison would falsely flag this as a mismatch.
///
/// We keep invariants 1, 2, 3, and 5 — the headline correctness property
/// (PG == Iceberg at quiescence) still holds, which is what matters.
fn check_invariants_with_snapshot(h: &mut DstHarness) -> Result<(), String> {
    write_after_schema_change(h);
    h.drive();
    h.flush_and_ack();
    for _ in 0..16 {
        if h.materialize() == Some(0) {
            break;
        }
    }

    let live = block_on(h.coord.read_log(&ident(), 0, 1_000_000))
        .map_err(|e| format!("read_log failed: {e}"))?;
    let entries = h.coord.claimed_log(&ident());
    let blob_keys = block_on(h.storage.blob_keys())?;
    for entry in &live {
        if !blob_keys.contains(object_key(&entry.s3_path)) {
            return Err(format!(
                "invariant 1: log_index references {} but blob_store doesn't have it",
                entry.s3_path
            ));
        }
    }

    if !entries.ends_with(&live) {
        return Err(format!(
            "invariant 2: log_index holds {live:?}, not the end of the claimed {entries:?}"
        ));
    }
    let mut prev_end = 0u64;
    for entry in &entries {
        if entry.start_offset != prev_end {
            return Err(format!(
                "invariant 2: prev_end={} but next start={}",
                prev_end, entry.start_offset
            ));
        }
        prev_end = entry.end_offset;
    }

    let slot =
        h.db.slot_state(SLOT)
            .map_err(|e| format!("slot_state: {e}"))?;
    if h.pipeline.flushed_lsn() > slot.confirmed_flush_lsn {
        return Err(format!(
            "invariant 3: pipeline.flushed_lsn={} > slot.confirmed_flush_lsn={}",
            h.pipeline.flushed_lsn(),
            slot.confirmed_flush_lsn
        ));
    }

    // Invariant 5: PG == Iceberg at quiescence.
    let mut iceberg_rows = block_on(h.storage.engine_rows(&ident()))
        .map_err(|e| format!("read_materialized_state: {e}"))?;
    sort_by_pk(&mut iceberg_rows);
    let mut pg_rows =
        h.db.read_table(&ident())
            .map(stored_rows)
            .map_err(|e| format!("read_table: {e}"))?;
    sort_by_pk(&mut pg_rows);
    let iceberg_rows = on_source_columns(&h.db, iceberg_rows);
    let pg_rows = on_source_columns(&h.db, pg_rows);
    if iceberg_rows != pg_rows {
        return Err(format!(
            "invariant 5: pg={pg_rows:?}\n  iceberg={iceberg_rows:?}"
        ));
    }
    Ok(())
}

// ---------- proptest ----------

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Random workloads (including rollbacks and pipeline crashes) preserve
    /// every checked invariant at quiescence, with an `int` or a
    /// `smallint` primary key.
    #[test]
    fn pipeline_preserves_invariants_under_random_workload(
        steps in workload(),
        smallint_pk in any::<bool>(),
        prod_backend in integration_only(),
        wire in integration_only(),
        partitioned in any::<bool>(),
        default_identity in any::<bool>(),
        backfill in any::<bool>(),
        distributed in any::<bool>(),
        second_table in 0u8..3,
        managed in any::<bool>(),
        bounded_index in any::<bool>(),
        format in 0u8..3,
        own_format in any::<bool>(),
    ) {
        FORMAT_V3.set(format > 0);
        V3_UPGRADED.set(format == 2);
        OWN_FORMAT.set(own_format);
        MANAGED.set(managed);
        BOUNDED_INDEX.set(bounded_index);
        SECOND_TABLE.set(second_table);
        DISTRIBUTED.set(distributed);
        BACKFILL.set(backfill);
        SMALLINT_PK.set(smallint_pk);
        PROD_BACKEND.set(prod_backend);
        WIRE.set(wire);
        PARTITIONED.set(partitioned);
        DEFAULT_IDENTITY.set(default_identity);
        let mut h = DstHarness::boot();
        for (i, step) in steps.iter().enumerate() {
            h.run_step(step);
            if let Err(e) = check_step_invariants(&h) {
                panic!("workload {:?}\nfailed after step {i}: {}", steps, e);
            }
        }
        if let Err(e) = check_invariants(&mut h) {
            // proptest will shrink and re-print this as needed.
            panic!("workload {:?}\nfailed: {}", steps, e);
        }
    }
}

// ---------- pinned regressions ----------
//
// As DST surfaces failing seeds we pin them here as deterministic tests so the
// regression doesn't reappear silently. None yet.

/// A materializer restart must never write over a file a committed
/// snapshot still references (the sim blob store refuses overwrites).
#[test]
fn materializer_restart_never_overwrites_committed_files() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::RestartMaterializer);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// A `smallint` key reads back from Iceberg as `int`. After a restart
/// the FileIndex is rebuilt from data files, and a delete + re-insert of
/// the key that folds into one `Insert` must still find the old row, or
/// it survives next to the new one.
#[test]
fn smallint_pk_reinsert_after_restart_replaces_the_row() {
    SMALLINT_PK.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::RestartMaterializer);
    h.run_step(&Step::Delete { id: 1 });
    h.run_step(&Step::Insert { id: 1, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// Compaction feeds FileIndex keys read back from data files; for a
/// `smallint` key they must match the keys of incoming events.
#[test]
fn smallint_pk_file_index_survives_compaction() {
    SMALLINT_PK.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Insert { id: 2, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Compact);
    check_invariants(&mut h).unwrap();
}

/// `maintain` = expire, then delete unreferenced files. Files added by
/// expired snapshots are still part of the table; cleanup must keep them.
#[test]
fn orphan_cleanup_after_expiry_keeps_live_files() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Expire);
    h.run_step(&Step::CleanupOrphans);
    check_invariants(&mut h).unwrap();
}

/// Orphan cleanup must keep every file the table references. The
/// catalog holds full `s3://` URIs while object stores list keys.
#[test]
fn orphan_cleanup_keeps_live_files() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::CleanupOrphans);
    check_invariants(&mut h).unwrap();
}

/// `maintain` runs while a writer has uploaded files it hasn't committed:
/// its orphan cleanup must leave them, or the commit references files
/// that are gone. A `pg2iceberg compact` job's pass, held across it.
#[test]
fn orphan_cleanup_keeps_a_compact_jobs_outputs() {
    orphan_case(false, &a_compact_job_across_cleanup());
}

#[cfg(feature = "integration")]
#[test]
fn orphan_cleanup_keeps_a_compact_jobs_outputs_on_iceberg() {
    orphan_case(true, &a_compact_job_across_cleanup());
}

fn a_compact_job_across_cleanup() -> Vec<Step> {
    [
        &dirty_file()[..],
        &[
            Step::ExternalCompactPlan,
            Step::CleanupOrphans,
            Step::ExternalCompactCommit,
        ],
    ]
    .concat()
}

/// As above, `maintain` running just before the materializer's own
/// compaction pass commits.
#[test]
fn orphan_cleanup_keeps_a_compaction_passs_outputs() {
    orphan_case(false, &a_pass_across_cleanup());
}

#[cfg(feature = "integration")]
#[test]
fn orphan_cleanup_keeps_a_compaction_passs_outputs_on_iceberg() {
    orphan_case(true, &a_pass_across_cleanup());
}

fn a_pass_across_cleanup() -> Vec<Step> {
    [
        &dirty_file()[..],
        &[Step::CleanupOrphansMidCommit, Step::Compact],
    ]
    .concat()
}

/// As above, just before a transaction folded in several steps — each
/// uploaded as it's folded — commits.
#[test]
fn orphan_cleanup_keeps_a_big_transactions_steps() {
    orphan_case(false, &a_big_transaction_across_cleanup());
}

#[cfg(feature = "integration")]
#[test]
fn orphan_cleanup_keeps_a_big_transactions_steps_on_iceberg() {
    orphan_case(true, &a_big_transaction_across_cleanup());
}

fn a_big_transaction_across_cleanup() -> Vec<Step> {
    vec![
        Step::BigTx { inserts: 6, qty: 0 },
        Step::DriveFlush,
        Step::CleanupOrphansMidCommit,
        Step::MaterializerCycle,
    ]
}

/// As above, just before the initial snapshot — written to the table as
/// it's read, and committed once whole — commits.
#[test]
fn orphan_cleanup_keeps_a_snapshots_chunks() {
    a_snapshot_across_cleanup(false);
}

#[cfg(feature = "integration")]
#[test]
fn orphan_cleanup_keeps_a_snapshots_chunks_on_iceberg() {
    a_snapshot_across_cleanup(true);
}

fn a_snapshot_across_cleanup(prod: bool) {
    PROD_BACKEND.set(prod);
    let seeds: Vec<(i32, i32)> = (1..=10).map(|i| (i, i * 10)).collect();
    let mut h = DstHarness::boot_with_seeds(&seeds);
    h.run_step(&Step::CleanupOrphansMidCommit);
    h.run_snapshot_to_the_table();
    for step in [
        Step::Insert { id: 11, qty: 110 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// Run `steps`, checking the invariants after each and at quiescence.
fn orphan_case(prod: bool, steps: &[Step]) {
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    for step in steps {
        h.run_step(step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// A materializer restarted after expiry rebuilds its FileIndex; rows
/// from expired snapshots must be in it, or a delete + re-insert of one
/// folds into an `Insert` that leaves the old row live beside the new.
#[test]
fn restart_after_expiry_keeps_reinserted_rows_unique() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Expire);
    h.run_step(&Step::RestartMaterializer);
    h.run_step(&Step::Delete { id: 1 });
    h.run_step(&Step::Insert { id: 1, qty: 30 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// A TRUNCATE wipes every row the table holds — including rows written
/// since the last materializer cycle, which share its fold step and
/// aren't in the FileIndex yet.
#[test]
fn truncate_removes_rows_not_yet_materialized() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Truncate { reinsert: None });
    check_invariants(&mut h).unwrap();
}

/// A key change with a TOASTed column unchanged, then a crash between its
/// claim and the slot ack: the stream resumes past it. (When it resumed at
/// the commit LSN, the transaction came again, and its second copy's
/// delete of the old key followed the first copy's move of the row: a
/// delete has no TOASTed value to resolve, and must not look for one.)
#[test]
fn replayed_key_change_with_toast_deletes_without_resolving() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 0 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::ChangePk {
        from: 1,
        to: 5,
        toast: true,
    });
    // Its Begin, change and Commit, claimed before any keepalive: the
    // restart resumes past the claimed transaction's commit.
    h.run_step(&Step::DrivePartial { n: 3 });
    block_on(h.pipeline.flush()).unwrap();
    h.run_step(&Step::CrashMidStream);
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// A row updated twice in one batch with its TOASTed column unchanged
/// both times keeps that column's value: the second update must not
/// take the first one's unchanged placeholder for a value.
#[test]
fn repeated_toast_updates_keep_the_unchanged_value() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 4, qty: 0 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::ToastUpdate { id: 4, qty: 7 });
    h.run_step(&Step::ToastUpdate { id: 4, qty: 8 });
    check_invariants(&mut h).unwrap();
}

/// An UPDATE that moves a row to a new key with its TOASTed column
/// unchanged: the column's value lives under the old key.
#[test]
fn key_change_with_toast_resolves_from_the_old_key() {
    key_change_with_toast(false, false);
}

/// Under REPLICA IDENTITY DEFAULT the old tuple is key-only, so the value
/// comes from the old key's committed row.
#[test]
fn key_change_with_toast_under_default_identity_resolves_from_the_old_key() {
    key_change_with_toast(true, false);
}

/// The same through production's decoder, whose key-only old tuple has
/// NULL in every other column.
#[cfg(feature = "integration")]
#[test]
fn key_change_with_toast_under_default_identity_resolves_on_the_wire() {
    key_change_with_toast(true, true);
}

fn key_change_with_toast(default_identity: bool, wire: bool) {
    DEFAULT_IDENTITY.set(default_identity);
    WIRE.set(wire);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 5, qty: 0 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::ChangePk {
        from: 5,
        to: 1,
        toast: true,
    });
    check_invariants(&mut h).unwrap();
}

/// A row moved twice and then updated in one batch, its TOASTed column
/// unchanged throughout: the value is under the first key.
#[test]
fn moves_within_a_batch_resolve_toast_from_the_first_key() {
    for default_identity in [false, true] {
        DEFAULT_IDENTITY.set(default_identity);
        let mut h = DstHarness::boot();
        h.run_step(&Step::Insert { id: 5, qty: 0 });
        h.run_step(&Step::DriveFlush);
        h.run_step(&Step::MaterializerCycle);
        for (from, to) in [(5, 1), (1, 2)] {
            h.run_step(&Step::ChangePk {
                from,
                to,
                toast: true,
            });
        }
        h.run_step(&Step::ToastUpdate { id: 2, qty: 3 });
        check_invariants(&mut h).unwrap();
    }
}

/// A compaction pass can rewrite inputs whose rows were all deleted
/// since, leaving no output file. Iceberg must still accept the commit
/// that removes them — the sim catalog does; production's must too.
#[cfg(feature = "integration")]
#[test]
fn compaction_with_no_surviving_rows_commits_on_iceberg() {
    PROD_BACKEND.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::BigTx { inserts: 1, qty: 0 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Compact);
    check_invariants(&mut h).unwrap();
}

/// The current snapshot's summary counts the table's files, after
/// updates, deletes and a compaction.
#[cfg(feature = "integration")]
#[test]
fn snapshot_summary_counts_the_live_files_on_iceberg() {
    PROD_BACKEND.set(true);
    let mut h = DstHarness::boot();
    for id in 1..=4 {
        h.run_step(&Step::Insert { id, qty: 10 });
    }
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Update { id: 1, qty: 11 });
    h.run_step(&Step::Delete { id: 2 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Compact);
    check_invariants(&mut h).unwrap();
}

/// An UPDATE that moves a row to another partition must delete it from
/// the old one: Iceberg scopes an equality delete to its partition.
#[test]
fn update_moving_a_row_between_partitions_leaves_no_copy() {
    PARTITIONED.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Update { id: 1, qty: 60 });
    check_invariants(&mut h).unwrap();
}

/// Under Postgres's default replica identity a DELETE carries only the
/// key: a partitioned table's delete must still reach the row's
/// partition.
#[test]
fn delete_under_default_replica_identity_reaches_the_rows_partition() {
    PARTITIONED.set(true);
    DEFAULT_IDENTITY.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Delete { id: 1 });
    check_invariants(&mut h).unwrap();
}

/// A commit can apply and still report failure (REST timeout, 502/504).
/// The materializer then retries the same transaction, and must not
/// apply it twice.
#[test]
fn retry_after_a_lost_commit_response_applies_once() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::BigTx { inserts: 3, qty: 0 });
    h.run_step(&Step::LoseCommitResponse);
    h.run_step(&Step::Insert { id: 1, qty: 0 });
    check_invariants(&mut h).unwrap();
}

/// A key change leaving a TOASTed value unchanged, whose commit applies
/// but whose response is lost. The retry must not fail resolving the
/// value from the old key — a key the applied commit deleted.
#[test]
fn retry_after_a_lost_response_resolves_a_key_changes_toast() {
    DEFAULT_IDENTITY.set(true);
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 3, qty: 0 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::ChangePk {
            from: 3,
            to: 4,
            toast: true,
        },
        Step::LoseCommitResponse,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// A commit whose response is lost but which landed is no failure: the
/// cycle carries on as committed. (The lifecycle stops on a failed cycle.)
#[test]
fn lost_response_to_a_commit_that_landed_is_not_an_error() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 0 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::LoseCommitResponse);
    let cycle = block_on(h.materializer.cycle());
    assert!(cycle.is_ok(), "{cycle:?}");
    check_invariants(&mut h).unwrap();
}

/// A commit whose response is lost but which landed is recorded as
/// committed: a catalog restored to before it is seen, not built on.
#[test]
fn a_catalog_restored_to_before_a_commit_with_a_lost_response_is_seen() {
    let mut h = DstHarness::boot();
    let catalog = match &h.storage.backend {
        Backend::Sim { catalog, .. } => catalog.clone(),
        #[cfg(feature = "integration")]
        Backend::Prod { .. } => unreachable!("a sim case"),
    };
    h.run_step(&Step::Insert { id: 1, qty: 0 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    let backup = catalog.backup();

    h.run_step(&Step::Insert { id: 2, qty: 0 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::LoseCommitResponse);
    let cycle = block_on(h.materializer.cycle());
    assert!(cycle.is_ok(), "{cycle:?}");

    catalog.restore(&backup);
    h.run_step(&Step::Insert { id: 3, qty: 0 });
    h.run_step(&Step::DriveFlush);
    let cycle = block_on(h.materializer.cycle());
    assert!(
        matches!(
            cycle,
            Err(pg2iceberg_logical::MaterializerError::CatalogBehind { .. })
        ),
        "{cycle:?}"
    );
}

/// As above, with the old key inserted again in the same unit. The retry
/// would resolve the moved row's value from the row now at the old key:
/// silently wrong.
#[test]
fn retry_after_a_lost_response_keeps_a_moved_rows_toast() {
    lost_response_after_a_moved_row(false);
}

#[cfg(feature = "integration")]
#[test]
fn retry_after_a_lost_response_keeps_a_moved_rows_toast_on_iceberg() {
    lost_response_after_a_moved_row(true);
}

fn lost_response_after_a_moved_row(prod: bool) {
    DEFAULT_IDENTITY.set(true);
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 3, qty: 0 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::ChangePk {
            from: 3,
            to: 4,
            toast: true,
        },
        Step::Insert { id: 3, qty: 7 },
        Step::LoseCommitResponse,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// A materializer crash between a commit landing and its cursor update:
/// the restarted materializer must not apply the commit again — here,
/// resolving the moved row's value from the row now at the old key.
#[test]
fn crash_after_a_commit_does_not_apply_it_again() {
    crash_after_a_commit(false);
}

#[cfg(feature = "integration")]
#[test]
fn crash_after_a_commit_does_not_apply_it_again_on_iceberg() {
    crash_after_a_commit(true);
}

fn crash_after_a_commit(prod: bool) {
    DEFAULT_IDENTITY.set(true);
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 3, qty: 0 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::ChangePk {
            from: 3,
            to: 4,
            toast: true,
        },
        Step::Insert { id: 3, qty: 7 },
        Step::DriveFlush,
        Step::CrashAfterCommit,
        // Past the commit: applied once the restarted materializer has
        // skipped it.
        Step::Update { id: 4, qty: 9 },
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// As above, with the commit's snapshot expired before the restart: a
/// compaction — the materializer's own, or a `compact` job's — went on
/// top, and `maintain` expired every snapshot but that one. The
/// compaction carries the log position forward.
#[test]
fn crash_after_a_commit_survives_its_snapshot_expiring() {
    expiry_after_a_crash_after_a_commit(false, false);
    expiry_after_a_crash_after_a_commit(false, true);
}

#[cfg(feature = "integration")]
#[test]
fn crash_after_a_commit_survives_its_snapshot_expiring_on_iceberg() {
    expiry_after_a_crash_after_a_commit(true, false);
    expiry_after_a_crash_after_a_commit(true, true);
}

fn expiry_after_a_crash_after_a_commit(prod: bool, external: bool) {
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    let compact: &[Step] = if external {
        &[Step::ExternalCompactPlan, Step::ExternalCompactCommit]
    } else {
        &[Step::Compact]
    };
    let steps = [
        &[
            Step::BigTx { inserts: 1, qty: 0 },
            Step::DriveFlush,
            Step::CrashAfterCommit,
        ][..],
        compact,
        &[Step::Expire],
    ]
    .concat();
    for step in steps {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("external={external}: after {step:?}: {e}");
        }
    }
    if let Err(e) = check_invariants(&mut h) {
        panic!("external={external}: {e}");
    }
}

// ---------- a managed catalog maintaining the table ----------

/// Run `steps` on a table the catalog maintains itself (`MANAGED`),
/// checking the invariants after each step and at quiescence.
fn managed_case(prod: bool, steps: &[Step]) {
    MANAGED.set(true);
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    for step in steps {
        h.run_step(step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    if let Err(e) = check_invariants(&mut h) {
        panic!("at quiescence: {e}");
    }
}

/// Leave the table with a data file holding a row a later delete hides,
/// next to one that doesn't — the file the catalog's compaction rewrites,
/// keeping row 2.
fn dirty_file() -> Vec<Step> {
    vec![
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Update { id: 1, qty: 11 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ]
}

/// Six rows, each committed in a file of its own, then one updated: past
/// a one-key FileIndex ([`BOUNDED_INDEX`]), all but the newest files are
/// evicted.
fn evicted_files() -> Vec<Step> {
    let mut steps = Vec::new();
    for id in 1..=6 {
        steps.extend([
            Step::Insert { id, qty: id * 10 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ]);
    }
    steps.extend([
        Step::Update { id: 2, qty: 21 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ]);
    steps
}

/// Run `steps` over a one-key FileIndex, checking the invariants after
/// each, and that it evicted a file.
fn run_bounded(steps: &[Step]) -> DstHarness {
    let h = run_bounded_unchecked(steps);
    let evicted = h
        .materializer
        .file_index(&ident())
        .is_some_and(|i| !i.evicted_files().is_empty());
    assert!(evicted, "the FileIndex evicted no file");
    h
}

/// Compacting files the FileIndex evicted moves their rows — those whose
/// keys it doesn't hold too — to the pass's outputs: it finds each there
/// after, and counts none too many (invariant 11, checked after a pass).
#[test]
fn a_bounded_index_follows_rows_compaction_moves_from_evicted_files() {
    let mut h = run_bounded(&[&evicted_files()[..], &[Step::Compact, Step::Compact]].concat());
    check_invariants(&mut h).unwrap();
}

/// Rows of evicted files a pass rewrites may die while it runs, unseen:
/// its outputs count that many fewer of them.
#[test]
fn a_bounded_index_counts_rows_dying_while_a_pass_runs() {
    let mut h = run_bounded(&evicted_files());
    let cfg = CompactionConfig {
        data_file_threshold: 1,
        delete_file_threshold: 1,
        delete_ratio: 0.0,
        target_size_bytes: 1 << 20,
        max_input_bytes_per_pass: u64::MAX,
    };
    let job = h
        .materializer
        .compaction_job(&ident(), &cfg)
        .expect("a pass to prepare");
    let pass = block_on(job.run());
    // Meanwhile, rows of the evicted files die.
    for step in [
        Step::Delete { id: 1 },
        Step::Delete { id: 3 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
    }
    let outcome = block_on(h.materializer.commit_compaction_pass(pass)).unwrap();
    assert!(
        outcome.is_some_and(|o| !o.added_files.is_empty()),
        "the pass rewrote nothing"
    );
    file_index_matches_catalog(&h, &h.materializer, true).unwrap();
    check_invariants(&mut h).unwrap();
}

/// Another process compacting files the FileIndex evicted: catching up,
/// it finds their rows in the outputs.
#[test]
fn a_bounded_index_follows_another_process_compacting_evicted_files() {
    let mut h = run_bounded(&evicted_files());
    // `pg2iceberg compact`, say: every file, in one pass.
    let pk_cols = [ColumnName("id".into())];
    let index = block_on(pg2iceberg_iceberg::rebuild_from_catalog(
        h.audited.as_ref(),
        h.blob_store.as_ref(),
        &ident(),
        &schema(),
        &pk_cols,
    ))
    .unwrap();
    let cfg = CompactionConfig {
        data_file_threshold: 1,
        delete_file_threshold: 1,
        delete_ratio: 0.0,
        target_size_bytes: 1 << 20,
        max_input_bytes_per_pass: u64::MAX,
    };
    let namer = mat_namer(&h.id_gen);
    let outcome = block_on(pg2iceberg_iceberg::compact_table(
        h.audited.as_ref(),
        h.blob_store.as_ref(),
        |t, _| {
            let namer = namer.clone();
            let t = t.clone();
            async move { namer.next_path(&t, "compact", "").await }
        },
        &ident(),
        &schema(),
        &pk_cols,
        Some(&index),
        &cfg,
    ))
    .unwrap();
    assert!(
        outcome.is_some_and(|o| !o.added_files.is_empty()),
        "the pass rewrote nothing"
    );
    // Once its catalog cache lapses, the materializer learns of the pass,
    // and replays it.
    h.clock
        .advance(CachingCatalog::<AuditedCatalog>::DEFAULT_TTL + std::time::Duration::from_secs(1));
    for step in [
        Step::Insert { id: 7, qty: 70 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
    }
    check_invariants(&mut h).unwrap();
}

/// A TRUNCATE of a partitioned table, past a one-key FileIndex, reads
/// the keys of the evicted files — those of rows a truncate before
/// deleted too, which the index knows the table surely doesn't hold: no
/// delete is written for them, with no partition to write it to.
#[test]
fn a_bounded_index_truncates_a_partitioned_table_twice() {
    PARTITIONED.set(true);
    let mut h = run_bounded_unchecked(&[
        Step::BigTx { inserts: 3, qty: 0 },
        Step::Truncate { reinsert: None },
        Step::DriveFlush,
        Step::Truncate { reinsert: None },
    ]);
    check_invariants(&mut h).unwrap();
}

/// Run `steps` over a one-key FileIndex, checking the invariants after
/// each.
fn run_bounded_unchecked(steps: &[Step]) -> DstHarness {
    BOUNDED_INDEX.set(true);
    let mut h = DstHarness::boot();
    for (i, step) in steps.iter().enumerate() {
        h.run_step(step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("failed after step {i} ({step:?}): {e}");
        }
    }
    h
}

/// The catalog's compaction pass, planned and committed.
fn catalog_compaction() -> [Step; 2] {
    [
        Step::CatalogCompactPlan {
            own_sequence_number: false,
        },
        Step::CatalogCompactCommit,
    ]
}

/// The process dies after a commit lands, before recording its cursor;
/// then the catalog compacts the table and expires every snapshot but
/// its own — which records nothing of pg2iceberg's. The restarted
/// materializer must still know how far the table applied the log.
#[test]
fn crash_after_a_commit_survives_the_catalogs_compaction_and_expiry() {
    crash_after_a_commit_then_the_catalogs_maintenance(false);
}

#[cfg(feature = "integration")]
#[test]
fn crash_after_a_commit_survives_the_catalogs_compaction_and_expiry_on_iceberg() {
    crash_after_a_commit_then_the_catalogs_maintenance(true);
}

fn crash_after_a_commit_then_the_catalogs_maintenance(prod: bool) {
    let steps = [
        &dirty_file()[..],
        &[
            Step::Update { id: 2, qty: 21 },
            Step::DriveFlush,
            Step::CrashAfterCommit,
        ],
        &catalog_compaction(),
        &[Step::CatalogExpire],
    ]
    .concat();
    managed_case(prod, &steps);
}

/// The catalog writes its compaction's output into the table's location,
/// where pg2iceberg writes its files, and commits once it's done. Until
/// then the outputs are unreferenced: orphan cleanup must leave them be.
#[test]
fn orphan_cleanup_leaves_the_catalogs_compaction_be() {
    let steps = [
        &dirty_file()[..],
        &[
            Step::CatalogCompactPlan {
                own_sequence_number: false,
            },
            Step::CleanupOrphans,
            Step::CatalogCompactCommit,
        ],
    ]
    .concat();
    managed_case(false, &steps);
}

/// A `compact` job's pass retires a delete file first, and pg2iceberg's
/// own pass, which would retire it too, loses: its commit fails, and the
/// next pass plans again. Production's catalog words the conflict its
/// own way.
#[test]
fn a_pass_losing_to_a_jobs_pass_plans_again() {
    managed_case(false, &pass_losing_to_a_jobs_pass());
}

#[cfg(feature = "integration")]
#[test]
fn a_pass_losing_to_a_jobs_pass_plans_again_on_iceberg() {
    managed_case(true, &pass_losing_to_a_jobs_pass());
}

fn pass_losing_to_a_jobs_pass() -> Vec<Step> {
    [
        &[
            Step::BigTx { inserts: 2, qty: 0 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Compact,
        ][..],
        &catalog_compaction(),
        &[
            Step::ExternalCompactPlan,
            Step::ExternalCompactMidCommit,
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Compact,
        ],
        &catalog_compaction(),
    ]
    .concat()
}

/// Where the catalog compacts the table, pg2iceberg leaves its data files
/// and snapshots to it.
#[test]
fn pg2iceberg_leaves_a_managed_tables_files_and_snapshots_to_the_catalog() {
    let steps = [&dirty_file()[..], &[Step::Compact, Step::Expire]].concat();
    managed_case(false, &steps);
}

/// Java's rewrite leaves the delete files it applied behind; pg2iceberg
/// retires them, or they pile up, one per commit.
#[test]
fn deletes_the_catalogs_compaction_leaves_behind_are_retired() {
    let steps = [&dirty_file()[..], &catalog_compaction(), &[Step::Compact]].concat();
    managed_case(false, &steps);
}

/// Java writes the files a rewrite removes into its manifests, as
/// `DELETED` entries: pg2iceberg's view of the table's history must not
/// take them for files the rewrite added.
#[cfg(feature = "integration")]
#[test]
fn history_reads_the_catalogs_compaction_on_iceberg() {
    let steps = [&dirty_file()[..], &catalog_compaction()].concat();
    managed_case(true, &steps);
}

/// A snapshot that removes files without rewriting any — a `delete`, as
/// the catalog commits to drop delete files nothing is left for — must
/// take them out of pg2iceberg's view of the table too.
#[test]
fn history_reads_the_catalog_dropping_dangling_deletes() {
    let steps = [
        &dirty_file()[..],
        &catalog_compaction(),
        &[Step::CatalogRemoveDanglingDeletes],
    ]
    .concat();
    managed_case(false, &steps);
}

#[cfg(feature = "integration")]
#[test]
fn history_reads_the_catalog_dropping_dangling_deletes_on_iceberg() {
    let steps = [
        &dirty_file()[..],
        &catalog_compaction(),
        &[Step::CatalogRemoveDanglingDeletes],
    ]
    .concat();
    managed_case(true, &steps);
}

/// The catalog compacts the file a row lives in and expires it away, with
/// no word to pg2iceberg; then the row's TOASTed column comes unchanged.
/// pg2iceberg must take the value from where the row is now.
#[test]
fn toast_resolves_after_the_catalog_moves_the_row() {
    toast_after_the_catalog_moves_the_row(false);
}

#[cfg(feature = "integration")]
#[test]
fn toast_resolves_after_the_catalog_moves_the_row_on_iceberg() {
    toast_after_the_catalog_moves_the_row(true);
}

fn toast_after_the_catalog_moves_the_row(prod: bool) {
    let steps = [
        &dirty_file()[..],
        &catalog_compaction(),
        &[
            Step::CatalogExpire,
            Step::ToastUpdate { id: 2, qty: 21 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat();
    managed_case(prod, &steps);
}

/// pg2iceberg changes a row the catalog's compaction is rewriting. At the
/// sequence number its pass read, the rewrite stays under the change's
/// delete; at its own, Java's rewrite refuses to commit. Either way, the
/// change holds — including when the rewrite lands just before the
/// change's commit.
#[test]
fn the_catalogs_compaction_keeps_a_change_made_meanwhile() {
    the_catalogs_compaction_racing_a_change(false);
}

#[cfg(feature = "integration")]
#[test]
fn the_catalogs_compaction_keeps_a_change_made_meanwhile_on_iceberg() {
    the_catalogs_compaction_racing_a_change(true);
}

fn the_catalogs_compaction_racing_a_change(prod: bool) {
    for own_sequence_number in [false, true] {
        for mid_commit in [false, true] {
            let mut steps = dirty_file();
            steps.push(Step::CatalogCompactPlan {
                own_sequence_number,
            });
            if mid_commit {
                steps.push(Step::CatalogCompactMidCommit);
            }
            steps.extend([
                Step::Update { id: 2, qty: 21 },
                Step::DriveFlush,
                Step::MaterializerCycle,
            ]);
            if !mid_commit {
                steps.push(Step::CatalogCompactCommit);
            }
            managed_case(prod, &steps);
        }
    }
}

/// The catalog's compaction lands while pg2iceberg's pass retiring deletes
/// commits, and drops the last data file a delete applies to — the pass
/// planned to keep that delete, and leaves it to the next. Invariant 18
/// holds the pass to the table it planned with.
#[test]
fn the_catalogs_compaction_landing_mid_pass_leaves_a_delete_to_the_next() {
    managed_case(false, &the_catalogs_compaction_landing_mid_pass());
}

#[cfg(feature = "integration")]
#[test]
fn the_catalogs_compaction_landing_mid_pass_leaves_a_delete_to_the_next_on_iceberg() {
    managed_case(true, &the_catalogs_compaction_landing_mid_pass());
}

/// A dangling delete (the catalog rewrote the file it applied to), a
/// truncate's delete over the one data file left, and a newer row. The
/// pass retires the first delete, as the file it read is older; the
/// catalog's pass, landing first, drops that file.
fn the_catalogs_compaction_landing_mid_pass() -> Vec<Step> {
    let cycle = |s: Step| [s, Step::DriveFlush, Step::MaterializerCycle];
    let catalog_pass = Step::CatalogCompactPlan {
        own_sequence_number: false,
    };
    [
        &cycle(Step::Insert { id: 1, qty: 10 })[..],
        &cycle(Step::Update { id: 1, qty: 11 }),
        &[catalog_pass.clone(), Step::CatalogCompactCommit],
        &cycle(Step::Truncate { reinsert: None }),
        &cycle(Step::Insert { id: 2, qty: 20 }),
        &[catalog_pass, Step::CatalogCompactMidCommit, Step::Compact],
    ]
    .concat()
}

/// As above, with a column dropped and re-added in what landed: applying
/// those schema changes again, on top of the schema they produced, reads
/// as more columns moving — `qty` among them — and renames them away.
#[test]
fn crash_after_a_commit_does_not_apply_its_schema_changes_again() {
    let mut h = DstHarness::boot();
    for step in [
        Step::BigTx { inserts: 1, qty: 0 },
        Step::DropNote,
        Step::AddNote,
        Step::BigTx { inserts: 1, qty: 0 },
        Step::DriveFlush,
        Step::CrashAfterCommit,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// As above, for a transaction committed in several steps at once: the
/// log range goes on the last of their snapshots.
#[cfg(feature = "integration")]
#[test]
fn crash_after_a_multi_step_commit_does_not_apply_it_again_on_iceberg() {
    PROD_BACKEND.set(true);
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 1 },
        Step::BigTx { inserts: 6, qty: 2 },
        Step::DriveFlush,
        Step::CrashAfterCommit,
        Step::Update { id: 1, qty: 3 },
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// A materializer crash after a backfill's rows commit, before they're
/// marked applied: the restarted materializer must not apply them again
/// — and goes on to the changes after them.
#[test]
fn crash_after_a_backfill_commit_does_not_apply_it_again() {
    BACKFILL.set(true);
    let mut h = DstHarness::boot();
    while h.backfilling {
        h.run_step(&Step::BackfillChunk);
    }
    h.run_step(&Step::Insert { id: 5, qty: 50 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::CrashAfterCommit);
    check_invariants(&mut h).unwrap();
}

/// A key change with a TOASTed column unchanged, then a crash between its
/// claim and the slot ack, with it already in Iceberg: the stream resumes
/// past it. (When it resumed at the commit LSN, the transaction came
/// again, and its second copy couldn't resolve the value from the old
/// key: the first copy had moved the row off it.)
#[test]
fn replayed_key_change_with_toast_resolves_after_its_first_copy_landed() {
    DEFAULT_IDENTITY.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 0 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::ChangePk {
        from: 1,
        to: 5,
        toast: true,
    });
    // Its Begin, change and Commit, claimed before any keepalive: the
    // restart resumes past the claimed transaction's commit.
    h.run_step(&Step::DrivePartial { n: 3 });
    block_on(h.pipeline.flush()).unwrap();
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::CrashMidStream);
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// A pipeline crash partway through staging a transaction, then a replay
/// from the slot, must never make part of that transaction visible.
#[test]
fn pipeline_crash_mid_transaction_keeps_it_atomic() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 0 },
        Step::BigTx { inserts: 1, qty: 0 },
        // Begin, Relation, Insert, Commit, then into the big transaction.
        Step::DrivePartial { n: 7 },
        Step::DrivePartial { n: 3 },
        Step::CrashMidStream,
        Step::DriveFlush,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
}

/// The replication connection dropping partway through a large
/// transaction: the reopened stream sends it again from its Begin, and
/// none of the first copy — chunks already staged included — may be
/// claimed with it.
#[test]
fn reconnect_mid_transaction_keeps_it_atomic() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 0 },
        Step::BigTx { inserts: 6, qty: 0 },
        // Begin, Relation, Insert, Commit, then far enough into the big
        // transaction that a chunk of it is staged.
        Step::DrivePartial { n: 10 },
        Step::Reconnect,
        Step::DriveFlush,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// The connection drops after a re-added column's Relation arrived but
/// before it was staged. The reopened stream sends the Relation again;
/// were it taken for the one already seen, pg2iceberg would never learn
/// of the re-add, and row 3 would get back its dropped value.
#[test]
fn reconnect_keeps_a_relation_not_yet_staged() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 3, qty: 30 },
        Step::DropNote,
        Step::Update { id: 1, qty: 20 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::AddNote,
        Step::Insert { id: 2, qty: 40 },
        // Begin, Relation, Insert, Commit: buffered, not yet staged.
        Step::DrivePartial { n: 4 },
        Step::Reconnect,
        Step::DriveFlush,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// A keepalive received before the connection dropped vouches for the
/// transactions buffered before it — which the reset discards. Kept, it
/// would let the first flush after the reconnect, of only part of their
/// replay, claim and ack past the rest: lost to the next crash.
#[test]
fn reconnect_forgets_keepalives_from_the_old_stream() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::DriveFlush,
        Step::Insert { id: 2, qty: 20 },
        Step::Insert { id: 3, qty: 30 },
        Step::UnpublishedWrite { qty: 0 },
        // Both transactions, then the keepalive past them.
        Step::DrivePartial { n: 7 },
        Step::Reconnect,
        // Row 2's transaction again, with the Relation a new stream sends.
        Step::DrivePartial { n: 4 },
        Step::FlushTick,
        Step::CrashMidStream,
        Step::DriveFlush,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// A compaction commit that applied but reported failure must not leave
/// the materializer's FileIndex pointing at the files it rewrote.
#[test]
fn file_index_stays_true_after_a_lost_compaction_response() {
    let mut h = DstHarness::boot();
    // One data file holding a live row (2) and a deleted one (1): the
    // pass rewrites it, moving row 2 to a new file.
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Update { id: 1, qty: 11 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::LoseCommitResponse);
    h.run_step(&Step::Compact);
    check_invariants(&mut h).unwrap();
}

/// A `compact` job plans a pass, the materializer then commits an update
/// to a row in the pass's input, and only then does the job commit: the
/// rewritten copy of the old row must not come back.
#[test]
fn external_compaction_racing_an_update_keeps_the_new_row() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Insert { id: 2, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    // Row 2 moves on: the first file now holds a dead row, so it's worth
    // rewriting.
    h.run_step(&Step::Update { id: 2, qty: 11 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::ExternalCompactPlan);
    assert!(h.pending_external.is_some(), "the job planned a pass");
    h.run_step(&Step::Update { id: 1, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::ExternalCompactCommit);
    check_invariants(&mut h).unwrap();
    // The rewritten copy is dead: the next pass must drop it, not keep it.
    h.run_step(&Step::Compact);
    check_invariants(&mut h).unwrap();
}

/// A `compact` job's commit lands while the materializer's is in flight,
/// and the materializer's goes on top: its FileIndex must take in both.
#[test]
fn a_commit_landing_on_a_compaction_keeps_the_index_true() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Insert { id: 2, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    // Row 2 moves on: the first file now holds a dead row, so it's worth
    // rewriting.
    h.run_step(&Step::Update { id: 2, qty: 11 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::ExternalCompactPlan);
    h.run_step(&Step::ExternalCompactMidCommit);
    // Leaves row 1, which the pass rewrites, alone.
    h.run_step(&Step::Insert { id: 3, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// As above, with the materializer's own compaction pass going on top:
/// the two passes rewrite different partitions.
#[test]
fn a_compaction_landing_on_another_keeps_the_index_true() {
    PARTITIONED.set(true);
    let mut h = DstHarness::boot();
    let cycle = |h: &mut DstHarness| {
        h.run_step(&Step::DriveFlush);
        h.run_step(&Step::MaterializerCycle);
    };
    // The oldest file, in partition 50..100.
    h.run_step(&Step::Insert { id: 3, qty: 60 });
    cycle(&mut h);
    // A file in partition 0..50, made dirty: the job takes it.
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Insert { id: 2, qty: 10 });
    cycle(&mut h);
    h.run_step(&Step::Update { id: 2, qty: 20 });
    cycle(&mut h);
    h.run_step(&Step::ExternalCompactPlan);
    assert!(h.pending_external.is_some(), "the job planned a pass");
    // The oldest file made dirty: the materializer's pass takes it.
    h.run_step(&Step::Update { id: 3, qty: 70 });
    cycle(&mut h);
    h.run_step(&Step::ExternalCompactMidCommit);
    h.run_step(&Step::Compact);
    assert!(
        h.audited.land_before_next_commit.lock().unwrap().is_none(),
        "the job's pass landed"
    );
    check_invariants(&mut h).unwrap();
}
/// A `compact` job's pass lands while the materializer compacts the same
/// files: the materializer's pass loses, as a conflict, and plans again
/// on its next one — not a failure.
#[test]
fn compaction_losing_to_a_compact_job_is_no_failure() {
    let mut h = DstHarness::boot();
    for step in [
        Step::BigTx { inserts: 1, qty: 0 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::ExternalCompactPlan,
        Step::ExternalCompactMidCommit,
        Step::Compact,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// `external_compaction_racing_an_update_keeps_the_new_row` on
/// iceberg-rust: the rewritten copy keeps the sequence number its pass
/// read the table at.
#[cfg(feature = "integration")]
#[test]
fn external_compaction_racing_an_update_keeps_the_new_row_on_iceberg() {
    PROD_BACKEND.set(true);
    external_compaction_racing_an_update_keeps_the_new_row();
}

/// A `compact` job and the materializer rewrite the same file; the job
/// commits second. Its commit must fail rather than add a second copy of
/// the file's rows.
fn two_compactions_of_one_file(prod: bool) {
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Insert { id: 2, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Update { id: 2, qty: 11 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::ExternalCompactPlan);
    assert!(h.pending_external.is_some(), "the job planned a pass");
    h.run_step(&Step::Compact);
    h.run_step(&Step::ExternalCompactCommit);
    check_invariants(&mut h).unwrap();
}

#[test]
fn two_compactions_of_one_file_keep_one_copy() {
    two_compactions_of_one_file(false);
}

#[cfg(feature = "integration")]
#[test]
fn two_compactions_of_one_file_keep_one_copy_on_iceberg() {
    two_compactions_of_one_file(true);
}

/// Dropping a column and adding one with the same name gives a new,
/// empty column: the dropped column's values must not come back.
#[test]
fn re_added_column_does_not_bring_back_dropped_values() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::DropNote);
    h.run_step(&Step::AddNote);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    check_invariants(&mut h).unwrap();
}

/// Rows staged before a column is dropped and re-added, but materialized
/// after: their values belong to the dropped column, not the new one.
/// (Fails today: schema changes apply when the Relation message arrives,
/// ahead of rows already staged, which are keyed by column name.)
#[test]
fn rows_staged_before_a_re_add_keep_their_values_out_of_the_new_column() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DropNote);
    h.run_step(&Step::AddNote);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    check_invariants(&mut h).unwrap();
}

/// The materializer fails between applying a schema change and committing
/// the rows after it. The retry re-reads the log from the last commit, so
/// that commit must cover every row staged before the change: re-read
/// under the changed schema, a dropped and re-added column would take
/// their values.
#[test]
fn a_failed_commit_after_a_schema_change_retries_cleanly() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    // Drop and re-add `note` with no write between (unlike `AddNote`):
    // seen by order, as it moves last, and staged in the same flush as
    // row 1.
    h.db.alter_drop_column(&ident(), "note").unwrap();
    let note = schema().columns.into_iter().find(|c| c.name == "note");
    h.db.alter_add_column(&ident(), note.unwrap()).unwrap();
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.audited
        .fail_commit_after_schema_change
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let err = block_on(h.materializer.cycle()).unwrap_err();
    assert!(err.to_string().contains("injected"), "{err}");
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
    // Nor may the retry re-apply the older schema change on top of the
    // newer one: that renames columns that were never re-added.
    let schema = block_on(h.audited.load_table(&ident()))
        .unwrap()
        .unwrap()
        .schema;
    let columns: Vec<(String, i32)> = schema
        .columns
        .into_iter()
        .map(|c| (c.name, c.field_id))
        .collect();
    let want = [("id", 1), ("note__dropped_2", 2), ("qty", 3), ("note", 4)];
    assert_eq!(columns, want.map(|(n, i)| (n.to_string(), i)));
}

/// Compaction and TOAST resolution read older data files, which hold the
/// dropped column's values under the re-added column's name: they must
/// read columns by field id, or those values come back.
#[test]
fn reading_old_files_after_a_re_add_keeps_the_new_column_empty() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::DropNote);
    h.run_step(&Step::AddNote);
    h.run_step(&Step::Insert { id: 3, qty: 30 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::ToastUpdate { id: 1, qty: 11 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Compact);
    check_invariants(&mut h).unwrap();
}

/// After a column ahead of others is dropped, a restarted materializer
/// discovers the remaining columns at new positions; it must keep
/// writing each value under its column's Iceberg field id.
#[test]
fn restart_after_dropping_a_column_keeps_field_ids() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::DropNote);
    h.run_step(&Step::RestartMaterializer);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    check_invariants(&mut h).unwrap();
}

/// A backfill reads rows as of its snapshot; a change streamed (and
/// staged) before the backfill reaches that row is newer, and must win.
#[test]
fn backfill_does_not_overwrite_newer_changes() {
    BACKFILL.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Update { id: 1, qty: 99 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// A row deleted while the backfill runs stays deleted: its snapshot copy
/// (from before the delete) mustn't bring it back.
#[test]
fn backfill_does_not_bring_back_rows_deleted_during_it() {
    BACKFILL.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Delete { id: 2 });
    h.run_step(&Step::DriveFlush);
    check_invariants(&mut h).unwrap();
}

/// An update made while the backfill runs, leaving a TOASTed column
/// unchanged, resolves that column from the row's snapshot copy — which
/// has to be in Iceberg first.
#[test]
fn backfill_resolves_toast_updates_made_during_it() {
    BACKFILL.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::ToastUpdate { id: 1, qty: 99 });
    h.run_step(&Step::DriveFlush);
    check_invariants(&mut h).unwrap();
}

/// A commit that fails while the backfill's rows are applied: the retry
/// picks up from the snapshot cursor, and the changes still come after.
#[test]
fn a_failed_commit_while_applying_a_backfill_retries_cleanly() {
    BACKFILL.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Update { id: 1, qty: 99 });
    h.run_step(&Step::Delete { id: 2 });
    h.run_step(&Step::DriveFlush);
    while h.backfilling {
        h.backfill_chunk();
    }
    h.audited
        .fail_next_commit
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let err = block_on(h.materializer.cycle()).unwrap_err();
    assert!(err.to_string().contains("injected"), "{err}");
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// A backfill's rows are applied only once it has staged them all — even
/// if the table is ungated early — or the rows staged after would be
/// skipped as already applied.
#[test]
fn backfill_rows_wait_for_the_backfill_to_complete() {
    BACKFILL.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::BackfillChunk);
    h.materializer.mark_snapshot_complete(&ident());
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// A column dropped and re-added while it's the last one — order can't
/// show the re-add — across a materializer restart: the restarted
/// materializer must still know it was dropped, or row 3 gets its old
/// value back under the re-added column.
#[test]
fn re_adding_the_last_column_after_a_restart_keeps_old_values_out() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 1 },
        // Drop and re-add: `note` moves last.
        Step::DropNote,
        Step::AddNote,
        Step::Update { id: 1, qty: 2 },
        // Written before the next drop, and not after.
        Step::Insert { id: 3, qty: 5 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        // Again, now that it's last: only having seen the drop tells.
        Step::DropNote,
        Step::Update { id: 1, qty: 3 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::RestartMaterializer,
        Step::AddNote,
        Step::Insert { id: 2, qty: 4 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// Worker b applies a column's drop and re-add; worker a, which didn't,
/// writes the table next. With the columns it had, a's value for the
/// re-added column would land in the dropped one's field.
#[test]
fn worker_writing_after_anothers_schema_change_uses_the_new_columns() {
    DISTRIBUTED.set(true);
    let mut h = DstHarness::boot();
    for step in [
        Step::DropNote,
        Step::AddNote,
        Step::Insert { id: 1, qty: 0 },
        Step::DriveFlush,
        Step::OtherWorkerCycle,
        Step::Invalidate,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// As above, with rows on both sides of the schema change.
#[test]
fn worker_writing_after_anothers_schema_change_keeps_old_rows_apart() {
    DISTRIBUTED.set(true);
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 0 },
        Step::DropNote,
        Step::AddNote,
        Step::Insert { id: 2, qty: 0 },
        Step::DriveFlush,
        Step::OtherWorkerCycle,
        Step::Insert { id: 3, qty: 0 },
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// `pg2iceberg verify` after a column is dropped: data files hold values
/// by field id, and the source's schema numbers columns by position — so
/// read by the source's, `qty` would read the dropped `note`'s values (and
/// fail to decode them).
#[test]
fn verify_after_a_column_drop_reads_the_right_columns() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::DropNote,
        Step::Update { id: 1, qty: 20 },
    ] {
        h.run_step(&step);
    }
    check_invariants(&mut h).unwrap();
}

/// `pg2iceberg verify` on a table keyed by a `smallint`: Postgres reads
/// the key as one, Iceberg stores it as an `int` — the same key, or every
/// row is reported missing on both sides.
#[test]
fn verify_matches_rows_keyed_by_a_smallint() {
    SMALLINT_PK.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    check_invariants(&mut h).unwrap();
}

/// A column added with a default: rows already in the table read it —
/// Postgres stores the value once instead of writing it into them, so the
/// WAL carries nothing for rows 1 and 2 — and must read it in Iceberg too.
/// Row 4, deleted, shares a data file with row 2, and stays deleted.
#[test]
fn a_default_reaches_rows_that_predate_its_column() {
    default_reaches_older_rows(false);
}

#[cfg(feature = "integration")]
#[test]
fn a_default_reaches_rows_that_predate_its_column_on_iceberg() {
    default_reaches_older_rows(true);
}

fn default_reaches_older_rows(prod: bool) {
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Insert { id: 2, qty: 20 },
        Step::Insert { id: 4, qty: 40 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Delete { id: 4 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::DropNote,
        Step::AddNoteWithDefault,
        Step::Insert { id: 3, qty: 30 },
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// The commit after the column's schema change fails: the schema change
/// stays, the rows given the default don't. The retry must still give
/// them the default.
#[test]
fn a_failed_commit_after_adding_a_default_still_fills_it_in() {
    failed_commit_after_adding_a_default(false);
}

#[cfg(feature = "integration")]
#[test]
fn a_failed_commit_after_adding_a_default_still_fills_it_in_on_iceberg() {
    failed_commit_after_adding_a_default(true);
}

fn failed_commit_after_adding_a_default(prod: bool) {
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::DropNote,
        Step::AddNoteWithDefault,
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
    ] {
        h.run_step(&step);
    }
    h.audited
        .fail_commit_after_schema_change
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let err = block_on(h.materializer.cycle()).unwrap_err();
    assert!(err.to_string().contains("injected"), "{err}");
    check_invariants(&mut h).unwrap();
}

/// A restarted stream sends the column's Relation again — and Postgres
/// still stores its default. Rows given a value of their own since must
/// keep it: the default is filled in once.
#[test]
fn a_default_is_filled_in_once() {
    default_filled_in_once(false);
}

#[cfg(feature = "integration")]
#[test]
fn a_default_is_filled_in_once_on_iceberg() {
    default_filled_in_once(true);
}

fn default_filled_in_once(prod: bool) {
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::DropNote,
        Step::AddNoteWithDefault,
        Step::Insert { id: 3, qty: 30 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Update { id: 1, qty: 11 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::CrashMidStream,
        Step::Insert { id: 4, qty: 40 },
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// The column is dropped again before pg2iceberg reads its default:
/// Postgres has cleared it, so the rows that predate the column keep NULL
/// for it — a known gap, which pg2iceberg must report rather than pass
/// over.
#[test]
fn a_default_dropped_before_it_was_read_is_reported() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::DropNote,
        Step::AddNoteWithDefault,
        Step::Insert { id: 3, qty: 30 },
    ] {
        h.run_step(&step);
    }
    // Not `Step::DropNote`, which lets pg2iceberg read the default first.
    h.db.alter_drop_column(&ident(), "note").unwrap();
    NOTE_PRESENT.set(false);
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    let mut labels = pg2iceberg_core::Labels::new();
    labels.insert("table".into(), ident().to_string());
    labels.insert("column".into(), "note".into());
    labels.insert("reason".into(), "column_gone".into());
    assert_eq!(
        metrics().counter_value(
            pg2iceberg_core::metrics::names::UNFILLED_COLUMN_DEFAULTS,
            &labels
        ),
        1
    );
}

/// A column added with a default and dropped again: rows that predate it
/// read the default until the drop, and keep it under the dropped
/// column's name. (Found by the random DST.)
#[test]
fn a_default_dropped_after_it_was_staged_stays_filled_in() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 0 },
        Step::DropNote,
        Step::AddNoteWithDefault,
        Step::Insert { id: 2, qty: 0 },
        Step::DropNote,
        Step::DriveFlushWithoutAck,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// The table is rewritten (`VACUUM FULL`) before pg2iceberg reads the new
/// column's default: Postgres no longer stores the value rows 1 and 2
/// read, so there's nothing to fill them in with — a known gap, which
/// pg2iceberg must report rather than pass over.
#[test]
fn a_default_postgres_no_longer_stores_is_reported() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::DropNote,
        Step::AddNoteWithDefault,
    ] {
        h.run_step(&step);
    }
    h.db.rewrite_table(&ident()).unwrap();
    h.run_step(&Step::Insert { id: 3, qty: 30 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    let mut labels = pg2iceberg_core::Labels::new();
    labels.insert("table".into(), ident().to_string());
    labels.insert("column".into(), "note".into());
    labels.insert("reason".into(), "not_stored".into());
    assert_eq!(
        metrics().counter_value(
            pg2iceberg_core::metrics::names::UNFILLED_COLUMN_DEFAULTS,
            &labels
        ),
        1
    );
}

/// When a table changes owner between distributed workers, the new owner
/// must know the rows the previous one wrote — or a delete + re-insert
/// leaves the old row, and TOAST updates fail.
#[test]
fn worker_taking_over_a_table_knows_its_rows() {
    DISTRIBUTED.set(true);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    // Worker "b" cycles first, alone: it owns the table and writes row 1.
    h.run_step(&Step::OtherWorkerCycle);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::ToastUpdate { id: 1, qty: 11 });
    h.run_step(&Step::DriveFlush);
    // Worker "a" joins and takes the table over.
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// With `sink.namespace` set, `sales.returns` materializes as
/// `public.returns`: its changes are staged under the Iceberg name.
/// (`public.orders` and `sales.orders` would collide there; config
/// loading refuses that.)
#[test]
fn table_mapped_into_the_sink_namespace_replicates() {
    SECOND_TABLE.set(2);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::OtherInsert { id: 1, qty: 99 });
    check_invariants(&mut h).unwrap();
}

/// Worker "b" loses its commit's response, as the harness drains to
/// quiescence: the drain retries it rather than stop with the rows staged.
#[test]
fn draining_retries_a_second_workers_lost_commit() {
    DISTRIBUTED.set(true);
    SECOND_TABLE.set(1);
    let mut h = DstHarness::boot();
    h.run_step(&Step::LoseCommitResponse);
    h.run_step(&Step::OtherInsert { id: 1, qty: 0 });
    h.run_step(&Step::OtherInsert { id: 2, qty: 0 });
    h.run_step(&Step::TruncateBoth);
    h.run_step(&Step::OtherWorkerCycle);
    check_invariants(&mut h).unwrap();
}

/// One TRUNCATE naming both tables empties both, in the sim's decoded
/// stream and, with `wire`, through production's decoder, which splits
/// pgoutput's single message per table.
fn truncate_both_tables(wire: bool) {
    SECOND_TABLE.set(1);
    WIRE.set(wire);
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::OtherInsert { id: 1, qty: 10 });
    // Materialized first: rows sharing a fold step with a TRUNCATE are
    // `truncate_removes_rows_not_yet_materialized`.
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::TruncateBoth);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    check_invariants(&mut h).unwrap();
}

#[test]
fn truncating_two_tables_in_one_statement_empties_both() {
    truncate_both_tables(false);
}

#[cfg(feature = "integration")]
#[test]
fn truncating_two_tables_in_one_statement_empties_both_on_the_wire() {
    truncate_both_tables(true);
}

/// pgoutput resends a table's Relation after anything that invalidates
/// its cache entry, unchanged; applying it again must change nothing.
#[test]
fn redundant_relation_messages_change_nothing() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::Invalidate);
    h.run_step(&Step::Update { id: 1, qty: 11 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::Invalidate);
    h.run_step(&Step::DropNote);
    h.run_step(&Step::Invalidate);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    check_invariants(&mut h).unwrap();
}

#[test]
fn happy_path_one_insert_one_flush() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    check_invariants(&mut h).unwrap();
}

/// One transaction far bigger than `FLUSH_ROWS`: staged in bounded
/// chunks, never partly visible while it streams in (invariants 7-9),
/// and intact once it lands.
#[test]
fn large_transaction_is_staged_in_bounded_chunks() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::BigTx {
        inserts: 20,
        qty: 1,
    });
    for _ in 0..8 {
        h.run_step(&Step::DrivePartial { n: 3 });
        check_step_invariants(&h).unwrap();
        h.run_step(&Step::FlushTick);
        check_step_invariants(&h).unwrap();
    }
    check_invariants(&mut h).unwrap();
}

/// A transaction spanning many staged chunks, materialized in batches
/// far smaller than it: readers must still see all of it or none of it.
#[test]
fn large_transaction_becomes_visible_atomically() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 1 });
    h.run_step(&Step::BigTx {
        inserts: 20,
        qty: 2,
    });
    h.run_step(&Step::DriveFlush);
    for _ in 0..100 {
        h.run_step(&Step::MaterializerCycle);
        check_step_invariants(&h).unwrap();
    }
    check_invariants(&mut h).unwrap();
}

/// A transaction that inserts rows, truncates, then inserts more, spread
/// over several materializer steps. The TRUNCATE becomes deletes for
/// every row the materializer knows about — which must include rows this
/// same, not-yet-committed unit wrote in earlier steps.
#[test]
fn truncate_inside_large_transaction_hides_its_earlier_inserts() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 1 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    let mut tx = h.db.begin_tx();
    for id in 100..106 {
        tx.insert(&ident(), row(id, 1));
    }
    tx.truncate(&ident());
    for id in 200..202 {
        tx.insert(&ident(), row(id, 2));
    }
    tx.commit(Timestamp(0)).unwrap();
    h.run_step(&Step::DriveFlush);
    for _ in 0..100 {
        h.run_step(&Step::MaterializerCycle);
        check_step_invariants(&h).unwrap();
    }
    let mut iceberg = block_on(h.storage.engine_rows(&ident())).unwrap();
    sort_by_pk(&mut iceberg);
    let mut pg = stored_rows(h.db.read_table(&ident()).unwrap());
    sort_by_pk(&mut pg);
    assert_eq!(
        on_source_columns(&h.db, iceberg),
        on_source_columns(&h.db, pg)
    );
}

/// The atomic commit of a multi-step transaction fails: nothing may
/// become visible, and the next cycle must land the whole transaction
/// intact — despite FileIndex having been updated for the lost steps.
#[test]
fn failed_multi_step_commit_leaves_nothing_and_retry_lands_it() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 1 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::BigTx {
        inserts: 20,
        qty: 2,
    });
    h.run_step(&Step::DriveFlush);
    h.audited
        .fail_next_commit
        .store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(block_on(h.materializer.cycle()).is_err());
    check_step_invariants(&h).unwrap();
    for _ in 0..100 {
        h.run_step(&Step::MaterializerCycle);
        check_step_invariants(&h).unwrap();
    }
    check_invariants(&mut h).unwrap();
}

/// A compaction pass that rewrites one dirty file must not re-read the
/// rest of the table: the materializer's FileIndex is updated from what
/// the pass rewrote, not rebuilt from catalog history.
#[test]
fn compaction_does_not_replay_the_table() {
    let mut h = DstHarness::boot();
    for id in 1..=20 {
        h.run_step(&Step::Insert { id, qty: 1 });
        h.run_step(&Step::DriveFlush);
        h.run_step(&Step::MaterializerCycle);
    }
    // Row 1's first file is now dirty: its only row is dead.
    h.run_step(&Step::Update { id: 1, qty: 2 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    let cfg = CompactionConfig {
        data_file_threshold: 1,
        delete_file_threshold: 1,
        delete_ratio: 0.0,
        target_size_bytes: 1024,
        max_input_bytes_per_pass: 1,
    };
    h.audited
        .audit_paused
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let before = h.storage.sim_blob().gets();
    let out = block_on(h.materializer.compact_table(&ident(), &cfg))
        .unwrap()
        .expect("the dirty file is rewritten");
    let reads = h.storage.sim_blob().gets() - before;
    h.audited
        .audit_paused
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(out.input_data_files, 1);
    assert!(reads <= 4, "one compaction pass read {reads} files");
    check_invariants(&mut h).unwrap();
}

/// A pass that carries live rows into a new file must point FileIndex at
/// it (the `Compact` step checks FileIndex against a catalog rebuild).
#[test]
fn compaction_moves_live_rows_in_file_index() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::BigTx {
        inserts: 10,
        qty: 1,
    });
    h.run_step(&Step::DriveFlush);
    for _ in 0..20 {
        h.run_step(&Step::MaterializerCycle);
    }
    // Kill one row of the first multi-row file; its other rows stay live.
    h.run_step(&Step::Update { id: 1001, qty: 9 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    for _ in 0..10 {
        h.run_step(&Step::Compact);
    }
    check_invariants(&mut h).unwrap();
}

/// A flush that runs mid-transaction — here on a keepalive received just
/// before the transaction began — must not claim the chunks already
/// staged for it.
#[test]
fn flush_mid_transaction_never_claims_its_chunks() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::UnpublishedWrite { qty: 0 });
    h.run_step(&Step::DrivePartial { n: 1 }); // just the caught-up keepalive
    h.run_step(&Step::BigTx {
        inserts: 20,
        qty: 1,
    });
    h.run_step(&Step::DrivePartial { n: 10 }); // spills, stays open
    h.run_step(&Step::FlushTick);
    check_step_invariants(&h).unwrap();
    check_invariants(&mut h).unwrap();
}

/// Crash partway through a large transaction: chunks staged so far are
/// never claimed, the slot replays the whole transaction, and nothing is
/// lost or torn.
#[test]
fn crash_mid_large_transaction_replays_cleanly() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::BigTx {
        inserts: 20,
        qty: 1,
    });
    h.run_step(&Step::DrivePartial { n: 10 });
    check_step_invariants(&h).unwrap();
    h.run_step(&Step::CrashMidStream);
    h.run_step(&Step::BigTx { inserts: 5, qty: 2 });
    h.run_step(&Step::DriveFlush);
    check_step_invariants(&h).unwrap();
    check_invariants(&mut h).unwrap();
}

/// Writes only to tables outside the publication after the last
/// published change: pgoutput sends nothing for them, so the slot must
/// advance from the caught-up keepalive alone (invariant 6).
#[test]
fn unpublished_writes_do_not_pin_the_slot() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    for qty in 0..3 {
        h.run_step(&Step::UnpublishedWrite { qty });
    }
    check_invariants(&mut h).unwrap();
}

#[test]
fn crash_after_some_inserts_then_more_inserts() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::CrashAndRestart);
    h.run_step(&Step::Insert { id: 3, qty: 30 });
    h.run_step(&Step::DriveFlush);
    check_invariants(&mut h).unwrap();
}

/// Row changes staged for the main table (schema events aside).
fn staged_changes(h: &DstHarness) -> usize {
    h.coord
        .claimed_log(&ident())
        .iter()
        .flat_map(|e| staged_events_of(h, e).unwrap())
        .filter(|e| e.op != Op::Relation)
        .count()
}

#[test]
fn rollback_does_not_appear_in_staged_or_coord() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::RollbackInsert { id: 99, qty: 1 });
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    check_invariants(&mut h).unwrap();
    assert_eq!(
        staged_changes(&h),
        1,
        "only the committed insert should be staged"
    );
}

#[test]
fn update_then_delete_round_trips_to_staged() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::Update { id: 1, qty: 99 });
    h.run_step(&Step::Delete { id: 1 });
    h.run_step(&Step::DriveFlush);
    check_invariants(&mut h).unwrap();
    assert_eq!(staged_changes(&h), 3, "I + U + D");
}

#[test]
fn materializer_runs_between_writes_keeps_iceberg_in_sync() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::Update { id: 1, qty: 99 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

#[test]
fn materializer_idempotent_when_run_extra_times() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::MaterializerCycle);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

/// Entries a table hasn't applied, gone from its log — however that came
/// about — fail its cycle, loudly: what they held is lost, and the table
/// needs a new snapshot. Reading on from what's left would lose them
/// silently.
#[test]
fn a_gap_in_the_log_fails_the_cycle() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::Insert { id: 3, qty: 30 },
        Step::DriveFlush,
    ] {
        h.run_step(&step);
    }
    let cursor = block_on(h.coord.get_cursor("default", &ident()))
        .unwrap()
        .unwrap();
    let unapplied = block_on(h.coord.read_log(&ident(), cursor as u64, 1_000_000)).unwrap();
    assert!(unapplied.len() > 1, "{unapplied:?}");
    // The first entry past the cursor goes (with the applied one before).
    block_on(
        h.coord
            .truncate_log(&ident(), unapplied[0].end_offset, 1_000),
    )
    .unwrap();

    let failed = block_on(h.materializer.cycle()).expect_err("the cycle read past the gap");
    assert!(
        failed
            .to_string()
            .contains("the table needs a new snapshot"),
        "{failed}"
    );
}

/// Another process — a worker that owned the table too, for a moment —
/// applies the table's log and truncates it between this one reading the
/// cursor and reading the log. The gap that leaves is no loss: the cycle
/// finds nothing to do, rather than failing for a new snapshot.
#[test]
fn a_gap_another_process_left_is_no_loss() {
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::Insert { id: 3, qty: 30 },
        Step::DriveFlush,
    ] {
        h.run_step(&step);
    }
    let end = h.coord.claimed_log(&ident()).last().unwrap().end_offset;
    let coord = h.coord.clone();
    h.coord.before_next_read_log(move || {
        block_on(coord.set_cursor("default", &ident(), end as i64)).unwrap();
        block_on(coord.truncate_log(&ident(), end - 1, 1_000)).unwrap();
    });
    assert_eq!(block_on(h.materializer.cycle()).unwrap(), 0);
}

/// A cycle that stops at its row budget leaves a backlog: truncating the
/// log behind its cursor leaves every entry it hasn't applied.
#[test]
fn a_backlog_survives_truncation() {
    let mut h = DstHarness::boot();
    // Transactions of their own: a cycle can stop between any two.
    for id in 1..=20 {
        h.run_step(&Step::Insert { id, qty: id });
    }
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    assert!(
        h.materializer.backlogged(),
        "the cycle applied the whole log"
    );
    check_step_invariants(&h).unwrap();
    check_invariants(&mut h).unwrap();
}

/// Once a backfill's rows are applied, the LSN of its snapshot — changes
/// before it are skipped — is recorded: truncating the log drops the rows
/// it's read from, and a restarted materializer would find none.
#[test]
fn an_applied_backfill_records_its_snapshot_lsn() {
    BACKFILL.set(true);
    let mut h = DstHarness::boot();
    check_invariants(&mut h).unwrap();
    let first = h
        .coord
        .claimed_log(&ident())
        .iter()
        .flat_map(|e| staged_events_of(&h, e).unwrap())
        .find(|e| {
            e.xid
                .is_some_and(|x| x >= pg2iceberg_snapshot::SNAPSHOT_XID_BASE)
        })
        .expect("the backfill staged its rows")
        .lsn;
    assert_eq!(
        block_on(h.coord.get_cursor("default#snapshot-lsn", &ident())).unwrap(),
        Some(first.0 as i64)
    );
}

// ---------- snapshot integration ----------

#[test]
fn snapshot_then_workload_keeps_all_invariants() {
    // Pre-seed 10 rows. Snapshot bootstraps Iceberg with them. Then run
    // mixed live-replication workload on top. All 5 invariants must hold.
    let seeds: Vec<(i32, i32)> = (1..=10).map(|i| (i, i * 10)).collect();
    let mut h = DstHarness::boot_with_seeds(&seeds);
    h.run_snapshot();
    h.materialize();

    // Now run live workload that mutates the snapshot rows.
    h.run_step(&Step::Update { id: 1, qty: 999 });
    h.run_step(&Step::Delete { id: 2 });
    h.run_step(&Step::Insert { id: 11, qty: 110 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants_with_snapshot(&mut h).unwrap();
}

#[test]
fn snapshot_resume_keeps_invariants() {
    // Partial snapshot (chunk_size=3, max_chunks=2 → 6 of 10 rows staged).
    // Pipeline + Snapshotter dropped; rebuild and resume to completion.
    // Invariants must hold across the resume boundary.
    let seeds: Vec<(i32, i32)> = (1..=10).map(|i| (i, i * 10)).collect();
    let mut h = DstHarness::boot_with_seeds(&seeds);
    {
        let s = Snapshotter::new(h.coord.clone() as Arc<dyn Coordinator>).with_chunk_size(3);
        block_on(s.run_chunks(&h.db, &[schema()], &mut h.pipeline, Some(2))).unwrap();
    }
    // Crash the pipeline (replay from slot's restart_lsn) so subsequent
    // snapshot run rebuilds state cleanly.
    h.crash_and_restart();

    // Resume the snapshot.
    {
        let s = Snapshotter::new(h.coord.clone() as Arc<dyn Coordinator>).with_chunk_size(3);
        let snap_lsn = block_on(s.run(&h.db, &[schema()], &mut h.pipeline)).unwrap();
        h.stream.send_standby(snap_lsn);
    }
    h.materialize();
    check_invariants_with_snapshot(&mut h).unwrap();
}

#[test]
fn pipeline_crash_then_materializer_catches_up() {
    let mut h = DstHarness::boot();
    h.run_step(&Step::Insert { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::CrashAndRestart);
    h.run_step(&Step::Insert { id: 2, qty: 20 });
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    check_invariants(&mut h).unwrap();
}

// ---------- Iceberg v3: row lineage ----------

/// Run `steps` on v3 tables (`FORMAT_V3`), checking the invariants after
/// each step and at quiescence.
fn v3_case(prod: bool, managed: bool, steps: &[Step]) {
    FORMAT_V3.set(true);
    MANAGED.set(managed);
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    for step in steps {
        h.run_step(step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    if let Err(e) = check_invariants(&mut h) {
        panic!("at quiescence: {e}");
    }
}

/// Rounds of random steps, each ending in a commit and a compaction —
/// the catalog's too, where it maintains the table: the random workload
/// compacts too rarely to move many rows (invariant 21).
fn compacting_rounds(managed: bool) -> impl Strategy<Value = Vec<Step>> {
    prop::collection::vec(prop::collection::vec(step_strategy(), 1..=6), 1..=6).prop_map(
        move |rounds| {
            let mut steps = Vec::new();
            for round in rounds {
                steps.extend(round);
                steps.extend([Step::DriveFlush, Step::MaterializerCycle, Step::Compact]);
                if managed {
                    steps.extend(catalog_compaction());
                }
            }
            steps
        },
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// A v3 table keeps its row lineage under random workloads that
    /// compact after every round.
    #[test]
    fn row_lineage_survives_random_workloads_that_compact(
        (managed, steps) in any::<bool>()
            .prop_flat_map(|managed| (Just(managed), compacting_rounds(managed))),
        prod_backend in integration_only(),
        partitioned in any::<bool>(),
        upgraded in any::<bool>(),
    ) {
        PARTITIONED.set(partitioned);
        FORMAT_V3.set(true);
        V3_UPGRADED.set(upgraded);
        MANAGED.set(managed);
        PROD_BACKEND.set(prod_backend);
        let mut h = DstHarness::boot();
        for (i, step) in steps.iter().enumerate() {
            h.run_step(step);
            if let Err(e) = check_step_invariants(&h) {
                panic!("workload {steps:?}\nfailed after step {i}: {e}");
            }
        }
        if let Err(e) = check_invariants(&mut h) {
            panic!("workload {steps:?}\nfailed: {e}");
        }
    }
}

/// Inserts, updates and deletes over several commits, without compaction.
fn writes() -> Vec<Step> {
    [
        &dirty_file()[..],
        &[
            Step::Insert { id: 3, qty: 30 },
            Step::Delete { id: 2 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

/// Every row pg2iceberg writes to a v3 table has its lineage: the
/// commits give its file a row range.
#[test]
fn rows_written_to_a_v3_table_have_row_lineage() {
    v3_case(false, false, &writes());
}

#[cfg(feature = "integration")]
#[test]
fn rows_written_to_a_v3_table_have_row_lineage_on_iceberg() {
    v3_case(true, false, &writes());
}

/// pg2iceberg's compaction moves the rows of a dirty file into a new
/// one: they keep their ids and sequence numbers.
#[test]
fn compaction_keeps_row_lineage() {
    v3_case(
        false,
        false,
        &[&dirty_file()[..], &[Step::Compact]].concat(),
    );
}

#[cfg(feature = "integration")]
#[test]
fn compaction_keeps_row_lineage_on_iceberg() {
    v3_case(true, false, &[&dirty_file()[..], &[Step::Compact]].concat());
}

/// So does the catalog's — as Java's rewrite does, writing the rows' ids
/// into the files it writes, and recording the first row id of each file
/// it carries into a manifest it rewrites.
#[test]
fn the_catalogs_compaction_keeps_row_lineage() {
    v3_case(
        false,
        true,
        &[&dirty_file()[..], &catalog_compaction()].concat(),
    );
}

#[cfg(feature = "integration")]
#[test]
fn the_catalogs_compaction_keeps_row_lineage_on_iceberg() {
    v3_case(
        true,
        true,
        &[&dirty_file()[..], &catalog_compaction()].concat(),
    );
}

/// The catalog's compaction, which counts every file older than a delete
/// as dirty, rewrites its own output: the rows it moves again keep the
/// lineage that output stores.
#[test]
fn the_catalogs_compaction_of_its_own_output_keeps_row_lineage() {
    v3_case(false, true, &catalog_compacted_repeatedly());
}

#[cfg(feature = "integration")]
#[test]
fn the_catalogs_compaction_of_its_own_output_keeps_row_lineage_on_iceberg() {
    v3_case(true, true, &catalog_compacted_repeatedly());
}

/// Rounds of changes, each ending in pg2iceberg's compaction and then the
/// catalog's, whose passes merge their earlier outputs with new files
/// (the shrunk case of `row_lineage_survives_random_workloads_that_compact`).
fn catalog_compacted_repeatedly() -> Vec<Step> {
    let rounds = [
        vec![Step::BigTx { inserts: 3, qty: 0 }],
        vec![Step::DrivePartial { n: 1 }],
        vec![Step::Insert { id: 2, qty: 0 }],
        vec![Step::Update { id: 2, qty: 0 }],
        vec![Step::DrivePartial { n: 1 }],
    ];
    rounds
        .into_iter()
        .flat_map(|round| {
            round
                .into_iter()
                .chain([Step::DriveFlush, Step::MaterializerCycle, Step::Compact])
                .chain(catalog_compaction())
        })
        .collect()
}

/// Compaction rewrites the manifest that lists the file it rewrites, and
/// carries the files it leaves into the new one. Each must record the
/// first row id it had, or the manifest list gives the new manifest's
/// files fresh ones: the rows of a file nothing touched (row 1, alone in
/// its partition) would change ids. Manifests are production's alone.
#[cfg(feature = "integration")]
#[test]
fn compaction_keeps_the_lineage_of_the_files_it_leaves_on_iceberg() {
    PARTITIONED.set(true);
    v3_case(
        true,
        false,
        &[
            Step::Insert { id: 1, qty: 10 },
            Step::Insert { id: 2, qty: 100 },
            Step::Insert { id: 3, qty: 110 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Update { id: 3, qty: 111 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Compact,
        ],
    );
}

/// The harness's model of another engine's commit (`commit_foreign`)
/// carries a file it leaves into the manifest it rewrites with the file's
/// first row id, as Java does: the file's rows keep their ids.
#[cfg(feature = "integration")]
#[test]
fn the_catalogs_commit_keeps_the_lineage_of_the_files_it_leaves_on_iceberg() {
    PARTITIONED.set(true);
    FORMAT_V3.set(true);
    MANAGED.set(true);
    PROD_BACKEND.set(true);
    let mut h = DstHarness::boot();
    // One commit, so one manifest: a file per partition.
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 100 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ] {
        h.run_step(&step);
    }
    let files = block_on(h.storage.live_files(&ident())).unwrap();
    assert_eq!(files.len(), 2, "a file per partition: {files:?}");
    let second = files
        .iter()
        .find(|f| f.partition == [pg2iceberg_core::partition::PartitionLiteral::Int(100)])
        .expect("row 2's file")
        .path
        .clone();
    let before = block_on(h.storage.lineage(&ident())).unwrap().unwrap();
    // The catalog drops row 2's file, keeping row 1's.
    block_on(h.storage.commit_catalog_removal(&ident(), vec![second])).unwrap();
    let after = block_on(h.storage.lineage(&ident())).unwrap().unwrap();
    assert_eq!(after.len(), 1, "row 1 is left: {after:?}");
    lineage_kept(&before, &after).unwrap();
}

/// A compaction pass planned while the table is still v2 stores no row
/// lineage; another engine upgrades the table, and its next commit gives
/// the rows ids. The pass, committed after, would move them to new ones:
/// the catalog refuses it, and it plans again.
#[test]
fn a_pass_planned_before_an_upgrade_keeps_row_lineage() {
    upgraded_while_a_pass_is_in_flight(false);
}

#[cfg(feature = "integration")]
#[test]
fn a_pass_planned_before_an_upgrade_keeps_row_lineage_on_iceberg() {
    upgraded_while_a_pass_is_in_flight(true);
}

fn upgraded_while_a_pass_is_in_flight(prod: bool) {
    PARTITIONED.set(true);
    V3_UPGRADED.set(true);
    let round = |first: Step| {
        [
            first,
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Compact,
        ]
    };
    let steps = [
        &round(Step::Insert { id: 1, qty: 0 })[..],
        &catalog_compaction(),
        &round(Step::BigTx { inserts: 1, qty: 0 }),
        &catalog_compaction(),
        &[
            Step::CatalogCompactPlan {
                own_sequence_number: false,
            },
            Step::UpgradeToV3,
        ],
        &round(Step::DriveFlush),
        &catalog_compaction(),
    ]
    .concat();
    v3_case(prod, true, &steps);
}

/// A transaction too big for one step — every row updated, more added —
/// commits its steps as one update, written together: on a v3 table, each
/// step's rows take the row ids after the last's (invariant 20).
#[test]
fn a_commit_of_several_steps_gives_each_row_an_id() {
    several_steps_on_v3(false, false);
}

#[cfg(feature = "integration")]
#[test]
fn a_commit_of_several_steps_gives_each_row_an_id_on_iceberg() {
    several_steps_on_v3(true, false);
}

/// So does the first such commit since the table was upgraded to v3,
/// whose first step gives the files from before the upgrade ids too.
#[test]
fn a_commit_of_several_steps_after_an_upgrade_gives_each_row_an_id() {
    several_steps_on_v3(false, true);
}

#[cfg(feature = "integration")]
#[test]
fn a_commit_of_several_steps_after_an_upgrade_gives_each_row_an_id_on_iceberg() {
    several_steps_on_v3(true, true);
}

fn several_steps_on_v3(prod: bool, upgraded: bool) {
    V3_UPGRADED.set(upgraded);
    let mut steps = vec![
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::Insert { id: 3, qty: 30 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ];
    if upgraded {
        steps.push(Step::UpgradeToV3);
    }
    steps.extend([
        Step::BigTx { inserts: 5, qty: 1 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ]);
    v3_case(prod, false, &steps);
}

/// So does a `compact` job's pass, planned before the upgrade and
/// committed after pg2iceberg's next commit gave the rows ids.
#[test]
fn a_jobs_pass_planned_before_an_upgrade_keeps_row_lineage() {
    a_jobs_pass_across_an_upgrade(false);
}

#[cfg(feature = "integration")]
#[test]
fn a_jobs_pass_planned_before_an_upgrade_keeps_row_lineage_on_iceberg() {
    a_jobs_pass_across_an_upgrade(true);
}

fn a_jobs_pass_across_an_upgrade(prod: bool) {
    V3_UPGRADED.set(true);
    let steps = [
        &dirty_file()[..],
        &[
            Step::ExternalCompactPlan,
            Step::UpgradeToV3,
            Step::Insert { id: 3, qty: 30 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::ExternalCompactCommit,
        ],
    ]
    .concat();
    v3_case(prod, false, &steps);
}

// ---------- Iceberg v3: deletion vectors ----------

/// Run `steps` on v3 tables — `upgraded` ones, created v2 — as
/// [`v3_case`] does.
fn dv_case(prod: bool, managed: bool, upgraded: bool, steps: &[Step]) {
    V3_UPGRADED.set(upgraded);
    v3_case(prod, managed, steps);
}

/// Updates and a delete of rows committed before, each in its own
/// commit: the table takes a deletion vector for each, never an equality
/// delete (invariant 24).
#[test]
fn a_v3_table_deletes_rows_through_deletion_vectors() {
    dv_case(false, false, false, &writes());
}

#[cfg(feature = "integration")]
#[test]
fn a_v3_table_deletes_rows_through_deletion_vectors_on_iceberg() {
    dv_case(true, false, false, &writes());
}

/// The catalog maintains the table (`MANAGED`): it compacts what the
/// materializer committed, then expires every snapshot but the current
/// one, deleting the files only expired ones held. The materializer's
/// next commit reads only what the table still holds. (Found by
/// `deletion_vectors_survive_random_workloads_that_compact`.)
fn compacted_then_expired_by_the_catalog() -> Vec<Step> {
    let compact = [
        Step::Compact,
        Step::CatalogCompactPlan {
            own_sequence_number: false,
        },
        Step::CatalogCompactCommit,
    ];
    [
        &[Step::DropNote, Step::DriveFlush, Step::MaterializerCycle][..],
        &compact[..],
        &[
            Step::BigTx { inserts: 2, qty: 0 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ][..],
        &compact[..],
        &[
            Step::AddNote,
            Step::CatalogExpire,
            Step::DriveFlush,
            Step::MaterializerCycle,
        ][..],
        &compact[..],
    ]
    .concat()
}

#[test]
fn a_table_the_catalog_compacted_and_expired_reads_only_its_live_files() {
    BOUNDED_INDEX.set(true);
    dv_case(false, true, false, &compacted_then_expired_by_the_catalog());
}

#[cfg(feature = "integration")]
#[test]
fn a_table_the_catalog_compacted_and_expired_reads_only_its_live_files_on_iceberg() {
    BOUNDED_INDEX.set(true);
    dv_case(true, true, false, &compacted_then_expired_by_the_catalog());
}

/// A transaction too big for one step updates every row twice: its later
/// steps delete rows its earlier ones wrote — vectors on data files of the
/// same commit, which apply at their own sequence number.
fn rows_of_the_same_commit() -> Vec<Step> {
    vec![
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::BigTx { inserts: 3, qty: 5 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ]
}

#[test]
fn a_transaction_deletes_rows_its_earlier_steps_wrote() {
    dv_case(false, false, false, &rows_of_the_same_commit());
}

#[cfg(feature = "integration")]
#[test]
fn a_transaction_deletes_rows_its_earlier_steps_wrote_on_iceberg() {
    dv_case(true, false, false, &rows_of_the_same_commit());
}

/// Rows of one file deleted over several commits: each commit's vector
/// for the file holds the deletes of the vectors before it, and replaces
/// the last — a file has one (invariant 25).
fn one_file_deleted_from_repeatedly() -> Vec<Step> {
    let mut steps: Vec<Step> = (1..=4)
        .map(|id| Step::Insert { id, qty: id * 10 })
        .collect();
    steps.extend([Step::DriveFlush, Step::MaterializerCycle]);
    for step in [
        Step::Update { id: 1, qty: 11 },
        Step::Delete { id: 2 },
        Step::Update { id: 1, qty: 12 },
        Step::Update { id: 3, qty: 31 },
    ] {
        steps.extend([step, Step::DriveFlush, Step::MaterializerCycle]);
    }
    steps
}

#[test]
fn a_files_deletion_vector_grows_one_commit_at_a_time() {
    dv_case(false, false, false, &one_file_deleted_from_repeatedly());
}

#[cfg(feature = "integration")]
#[test]
fn a_files_deletion_vector_grows_one_commit_at_a_time_on_iceberg() {
    dv_case(true, false, false, &one_file_deleted_from_repeatedly());
}

/// Rows of files a one-key FileIndex evicted ([`BOUNDED_INDEX`]): their
/// positions aren't in memory, but their deletes are still vectors —
/// found by reading the files their keys may be in.
fn evicted_rows_deleted() -> Vec<Step> {
    [
        &evicted_files()[..],
        &[
            Step::Delete { id: 1 },
            Step::Update { id: 3, qty: 31 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Truncate { reinsert: None },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

#[test]
fn rows_the_index_evicted_are_deleted_through_deletion_vectors() {
    BOUNDED_INDEX.set(true);
    dv_case(false, false, false, &evicted_rows_deleted());
}

#[cfg(feature = "integration")]
#[test]
fn rows_the_index_evicted_are_deleted_through_deletion_vectors_on_iceberg() {
    BOUNDED_INDEX.set(true);
    dv_case(true, false, false, &evicted_rows_deleted());
}

/// Rows deleted while a `pg2iceberg compact` pass holds their file, its
/// commit after theirs: the pass must not bring them back — nor leave
/// their vector behind on the file it removes.
fn deleted_under_a_held_pass(mid_commit: bool) -> Vec<Step> {
    let mut steps = dirty_file();
    steps.extend([
        Step::ExternalCompactPlan,
        Step::Update { id: 2, qty: 21 },
        Step::Delete { id: 1 },
        Step::DriveFlush,
    ]);
    if mid_commit {
        // The pass lands first; the materializer's vectors name the files
        // it removed.
        steps.extend([Step::ExternalCompactMidCommit, Step::MaterializerCycle]);
    } else {
        steps.extend([Step::MaterializerCycle, Step::ExternalCompactCommit]);
    }
    steps.extend([
        Step::Insert { id: 5, qty: 50 },
        Step::Update { id: 2, qty: 22 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Compact,
    ]);
    steps
}

#[test]
fn a_held_pass_keeps_the_deletes_made_meanwhile() {
    dv_case(false, false, false, &deleted_under_a_held_pass(false));
}

#[cfg(feature = "integration")]
#[test]
fn a_held_pass_keeps_the_deletes_made_meanwhile_on_iceberg() {
    dv_case(true, false, false, &deleted_under_a_held_pass(false));
}

#[test]
fn deletes_of_files_a_pass_removed_mid_commit_find_the_rows_again() {
    dv_case(false, false, false, &deleted_under_a_held_pass(true));
}

#[cfg(feature = "integration")]
#[test]
fn deletes_of_files_a_pass_removed_mid_commit_find_the_rows_again_on_iceberg() {
    dv_case(true, false, false, &deleted_under_a_held_pass(true));
}

/// Rows deleted while the materializer's own pass — on a task of its own,
/// as `run` compacts — holds their file: its commit carries their deletes
/// over to its outputs, as vectors of their own.
fn deleted_under_the_materializers_pass() -> Vec<Step> {
    let mut steps = dirty_file();
    steps.extend([
        Step::BackgroundCompactPlan,
        Step::Update { id: 2, qty: 21 },
        Step::Delete { id: 1 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::BackgroundCompactCommit,
        Step::Insert { id: 5, qty: 50 },
        Step::Update { id: 2, qty: 22 },
        Step::Delete { id: 5 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Compact,
    ]);
    steps
}

#[test]
fn the_materializers_pass_carries_the_deletes_made_meanwhile() {
    dv_case(false, false, false, &deleted_under_the_materializers_pass());
}

#[cfg(feature = "integration")]
#[test]
fn the_materializers_pass_carries_the_deletes_made_meanwhile_on_iceberg() {
    dv_case(true, false, false, &deleted_under_the_materializers_pass());
}

/// The workload ends with the materializer's own pass written, its commit
/// yet to come (`BackgroundCompactPlan`): as on `run`'s task, it commits
/// once written, which ends its write in flight (invariant 19).
fn a_pass_held_at_the_end() -> Vec<Step> {
    [&dirty_file()[..], &[Step::BackgroundCompactPlan]].concat()
}

#[test]
fn the_materializers_pass_held_at_the_end_commits() {
    orphan_case(false, &a_pass_held_at_the_end());
}

#[cfg(feature = "integration")]
#[test]
fn the_materializers_pass_held_at_the_end_commits_on_iceberg() {
    orphan_case(true, &a_pass_held_at_the_end());
}

/// A restart drops the pass's task with the process, its write in flight
/// recorded: the restarted materializer's own passes end it.
fn a_pass_dropped_by_a_restart() -> Vec<Step> {
    [
        &dirty_file()[..],
        &[Step::BackgroundCompactPlan, Step::RestartMaterializer],
    ]
    .concat()
}

#[test]
fn a_pass_a_restart_drops_leaves_no_write_in_flight() {
    orphan_case(false, &a_pass_dropped_by_a_restart());
}

#[cfg(feature = "integration")]
#[test]
fn a_pass_a_restart_drops_leaves_no_write_in_flight_on_iceberg() {
    orphan_case(true, &a_pass_dropped_by_a_restart());
}

/// A column added with a default, over files the FileIndex evicted whose
/// rows vectors deleted: those stay deleted — the fill rewrites only the
/// rows the table holds.
fn default_over_evicted_deleted_rows() -> Vec<Step> {
    [
        &evicted_files()[..],
        &[
            Step::Delete { id: 1 },
            Step::Delete { id: 4 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::DropNote,
            Step::AddNoteWithDefault,
            Step::Insert { id: 7, qty: 70 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

#[test]
fn a_default_fills_none_of_the_rows_vectors_deleted() {
    BOUNDED_INDEX.set(true);
    dv_case(false, false, false, &default_over_evicted_deleted_rows());
}

#[cfg(feature = "integration")]
#[test]
fn a_default_fills_none_of_the_rows_vectors_deleted_on_iceberg() {
    BOUNDED_INDEX.set(true);
    dv_case(true, false, false, &default_over_evicted_deleted_rows());
}

/// The same, against the catalog's compaction (`MANAGED`), as Java's
/// rewrite does it: it removes the vectors of the files it rewrites, and
/// refuses to commit if one landed since it planned.
fn deleted_under_the_catalogs_pass(mid_commit: bool) -> Vec<Step> {
    let mut steps = dirty_file();
    steps.extend([
        Step::CatalogCompactPlan {
            own_sequence_number: false,
        },
        Step::Update { id: 2, qty: 21 },
        Step::DriveFlush,
    ]);
    if mid_commit {
        steps.extend([Step::CatalogCompactMidCommit, Step::MaterializerCycle]);
    } else {
        steps.extend([Step::MaterializerCycle, Step::CatalogCompactCommit]);
    }
    steps.extend([
        Step::Delete { id: 1 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ]);
    steps.extend(catalog_compaction());
    steps
}

#[test]
fn the_catalogs_pass_keeps_the_deletes_made_meanwhile() {
    dv_case(false, true, false, &deleted_under_the_catalogs_pass(false));
}

#[cfg(feature = "integration")]
#[test]
fn the_catalogs_pass_keeps_the_deletes_made_meanwhile_on_iceberg() {
    dv_case(true, true, false, &deleted_under_the_catalogs_pass(false));
}

#[test]
fn deletes_of_files_the_catalog_removed_mid_commit_find_the_rows_again() {
    dv_case(false, true, false, &deleted_under_the_catalogs_pass(true));
}

#[cfg(feature = "integration")]
#[test]
fn deletes_of_files_the_catalog_removed_mid_commit_find_the_rows_again_on_iceberg() {
    dv_case(true, true, false, &deleted_under_the_catalogs_pass(true));
}

/// A table upgraded from v2 keeps the equality deletes it took then —
/// until compaction retires them — and takes vectors from the upgrade on.
fn upgraded_with_equality_deletes() -> Vec<Step> {
    [
        &dirty_file()[..],
        &[
            Step::UpgradeToV3,
            Step::Update { id: 2, qty: 21 },
            Step::Delete { id: 1 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Compact,
            Step::Update { id: 2, qty: 22 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

#[test]
fn an_upgraded_table_takes_deletion_vectors_from_the_upgrade_on() {
    dv_case(false, false, true, &upgraded_with_equality_deletes());
}

#[cfg(feature = "integration")]
#[test]
fn an_upgraded_table_takes_deletion_vectors_from_the_upgrade_on_iceberg() {
    dv_case(true, false, true, &upgraded_with_equality_deletes());
}

/// Another engine upgrades the table while a commit pg2iceberg prepared
/// for v2 — equality deletes and all — is in flight: it must not land on
/// the v3 table as it is (as one prepared for v3 must not land on v4).
fn upgraded_mid_commit() -> Vec<Step> {
    [
        &dirty_file()[..],
        &[
            Step::Update { id: 2, qty: 21 },
            Step::DriveFlush,
            Step::UpgradeToV3MidCommit,
            Step::MaterializerCycle,
            Step::Delete { id: 1 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

#[test]
fn a_commit_prepared_before_an_upgrade_lands_as_deletion_vectors() {
    dv_case(false, false, true, &upgraded_mid_commit());
}

#[cfg(feature = "integration")]
#[test]
fn a_commit_prepared_before_an_upgrade_lands_as_deletion_vectors_on_iceberg() {
    dv_case(true, false, true, &upgraded_mid_commit());
}

/// Deletion vectors through a materializer restart (its FileIndex rebuilt
/// from the table, positions and vectors too), `maintain` — expiry and
/// orphan cleanup, which must keep every Puffin file a live vector is in —
/// and compaction, which takes the vectors with the files it rewrites.
fn vectors_through_maintenance() -> Vec<Step> {
    [
        &one_file_deleted_from_repeatedly()[..],
        &[
            Step::RestartMaterializer,
            Step::Update { id: 4, qty: 41 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Expire,
            Step::CleanupOrphans,
            Step::Delete { id: 3 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Compact,
            Step::Expire,
            Step::CleanupOrphans,
            Step::RestartMaterializer,
            Step::Update { id: 1, qty: 13 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

#[test]
fn deletion_vectors_survive_restart_maintenance_and_compaction() {
    dv_case(false, false, false, &vectors_through_maintenance());
}

#[cfg(feature = "integration")]
#[test]
fn deletion_vectors_survive_restart_maintenance_and_compaction_on_iceberg() {
    dv_case(true, false, false, &vectors_through_maintenance());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// v3 tables delete through deletion vectors alone under random
    /// workloads that compact after every round — over a bounded index or
    /// not, maintained by the catalog or not.
    #[test]
    fn deletion_vectors_survive_random_workloads_that_compact(
        (managed, steps) in any::<bool>()
            .prop_flat_map(|managed| (Just(managed), compacting_rounds(managed))),
        prod_backend in integration_only(),
        partitioned in any::<bool>(),
        upgraded in any::<bool>(),
        bounded in any::<bool>(),
    ) {
        PARTITIONED.set(partitioned);
        BOUNDED_INDEX.set(bounded);
        FORMAT_V3.set(true);
        V3_UPGRADED.set(upgraded);
        MANAGED.set(managed);
        PROD_BACKEND.set(prod_backend);
        let mut h = DstHarness::boot();
        for (i, step) in steps.iter().enumerate() {
            h.run_step(step);
            if let Err(e) = check_step_invariants(&h) {
                panic!("workload {steps:?}\nfailed after step {i}: {e}");
            }
        }
        if let Err(e) = check_invariants(&mut h) {
            panic!("workload {steps:?}\nfailed: {e}");
        }
    }
}

// ---------- Iceberg v3: the lineage of updated rows ----------

/// Rows updated over several commits — one through a TOASTed column —
/// each keeping its id, and taking each update's sequence number
/// (invariant 26).
fn updated_rows() -> Vec<Step> {
    let mut steps: Vec<Step> = (1..=3)
        .map(|id| Step::Insert { id, qty: id * 10 })
        .collect();
    steps.extend([Step::DriveFlush, Step::MaterializerCycle]);
    for round in [
        &[
            Step::Update { id: 1, qty: 11 },
            Step::ToastUpdate { id: 2, qty: 21 },
        ][..],
        &[Step::Update { id: 1, qty: 12 }][..],
        &[
            Step::Update { id: 1, qty: 13 },
            Step::Update { id: 3, qty: 31 },
        ][..],
    ] {
        steps.extend_from_slice(round);
        steps.extend([Step::DriveFlush, Step::MaterializerCycle]);
    }
    steps
}

#[test]
fn an_update_keeps_the_rows_id() {
    dv_case(false, false, false, &updated_rows());
}

#[cfg(feature = "integration")]
#[test]
fn an_update_keeps_the_rows_id_on_iceberg() {
    dv_case(true, false, false, &updated_rows());
}

/// Updates that change a row's key — with its TOASTed column unchanged or
/// not — move the row and its id; one moves a row back, another frees a
/// key a new row takes in the same commit.
fn moved_rows() -> Vec<Step> {
    vec![
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::ChangePk {
            from: 1,
            to: 5,
            toast: false,
        },
        Step::ChangePk {
            from: 2,
            to: 6,
            toast: true,
        },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::ChangePk {
            from: 5,
            to: 1,
            toast: true,
        },
        Step::ChangePk {
            from: 6,
            to: 7,
            toast: false,
        },
        Step::Insert { id: 6, qty: 60 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ]
}

#[test]
fn a_changed_key_keeps_the_rows_id() {
    dv_case(false, false, false, &moved_rows());
}

#[cfg(feature = "integration")]
#[test]
fn a_changed_key_keeps_the_rows_id_on_iceberg() {
    dv_case(true, false, false, &moved_rows());
}

/// A row deleted and inserted again — in the same commit, or by a
/// TRUNCATE and an INSERT — is another row, with an id of its own.
fn rows_deleted_and_inserted_again() -> Vec<Step> {
    vec![
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Delete { id: 1 },
        Step::Insert { id: 1, qty: 11 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Truncate {
            reinsert: Some((2, 22)),
        },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ]
}

#[test]
fn a_row_inserted_again_takes_a_new_id() {
    dv_case(false, false, false, &rows_deleted_and_inserted_again());
}

#[cfg(feature = "integration")]
#[test]
fn a_row_inserted_again_takes_a_new_id_on_iceberg() {
    dv_case(true, false, false, &rows_deleted_and_inserted_again());
}

/// Rows updated once compaction moved them — into a file that stores
/// their ids — and again after a restart, whose FileIndex learns those
/// ids from the table.
fn compacted_rows_updated() -> Vec<Step> {
    [
        &dirty_file()[..],
        &[
            Step::Compact,
            Step::Update { id: 2, qty: 21 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Compact,
            Step::RestartMaterializer,
            Step::Update { id: 1, qty: 12 },
            Step::Update { id: 2, qty: 22 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

#[test]
fn an_update_of_a_compacted_row_keeps_its_id() {
    dv_case(false, false, false, &compacted_rows_updated());
}

#[cfg(feature = "integration")]
#[test]
fn an_update_of_a_compacted_row_keeps_its_id_on_iceberg() {
    dv_case(true, false, false, &compacted_rows_updated());
}

/// Rows of files a one-key FileIndex evicted, updated: their ids are
/// read with their positions, from the files their keys may be in —
/// one an update stored (row 2's), one inherited. Then compaction moves
/// rows of evicted files and of the one held into files evicted too, a
/// key the map holds among them (row 3's): its file's ids are read.
fn evicted_rows_updated() -> Vec<Step> {
    [
        &evicted_files()[..],
        &[
            Step::Update { id: 1, qty: 11 },
            Step::Update { id: 3, qty: 31 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Update { id: 2, qty: 22 },
            Step::Update { id: 5, qty: 51 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Update { id: 3, qty: 32 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Compact,
            Step::Update { id: 4, qty: 41 },
            Step::Update { id: 3, qty: 33 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

#[test]
fn an_evicted_rows_update_keeps_its_id() {
    BOUNDED_INDEX.set(true);
    dv_case(false, false, false, &evicted_rows_updated());
}

#[cfg(feature = "integration")]
#[test]
fn an_evicted_rows_update_keeps_its_id_on_iceberg() {
    BOUNDED_INDEX.set(true);
    dv_case(true, false, false, &evicted_rows_updated());
}

/// Rows the catalog's compaction moved (`MANAGED`), then updated: the
/// FileIndex learns the ids its outputs store as it catches up.
fn rows_the_catalog_compacted_updated() -> Vec<Step> {
    [
        &dirty_file()[..],
        &catalog_compaction()[..],
        &[
            Step::Update { id: 2, qty: 21 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

#[test]
fn an_update_of_a_row_the_catalog_compacted_keeps_its_id() {
    dv_case(false, true, false, &rows_the_catalog_compacted_updated());
}

#[cfg(feature = "integration")]
#[test]
fn an_update_of_a_row_the_catalog_compacted_keeps_its_id_on_iceberg() {
    dv_case(true, true, false, &rows_the_catalog_compacted_updated());
}

/// A table upgraded from v2 with rows: its next commit gives them ids —
/// one updating a row among them, which had none to keep — and later
/// updates keep them, though the FileIndex learned their files before
/// they had any.
fn upgraded_rows_updated() -> Vec<Step> {
    vec![
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::Insert { id: 3, qty: 30 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::UpgradeToV3,
        Step::Update { id: 3, qty: 31 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Update { id: 1, qty: 11 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Update { id: 1, qty: 12 },
        Step::Update { id: 2, qty: 21 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ]
}

#[test]
fn an_upgraded_tables_updates_keep_the_ids_it_gave_its_rows() {
    dv_case(false, false, true, &upgraded_rows_updated());
}

#[cfg(feature = "integration")]
#[test]
fn an_upgraded_tables_updates_keep_the_ids_it_gave_its_rows_on_iceberg() {
    dv_case(true, false, true, &upgraded_rows_updated());
}

/// A column added with a default, filled into the rows the table holds:
/// they keep their ids.
fn default_filled() -> Vec<Step> {
    [
        &dirty_file()[..],
        &[
            Step::DropNote,
            Step::AddNoteWithDefault,
            Step::Insert { id: 3, qty: 30 },
            Step::DriveFlush,
            Step::MaterializerCycle,
            Step::Update { id: 1, qty: 12 },
            Step::DriveFlush,
            Step::MaterializerCycle,
        ],
    ]
    .concat()
}

#[test]
fn a_default_filled_in_keeps_the_rows_ids() {
    dv_case(false, false, false, &default_filled());
}

#[cfg(feature = "integration")]
#[test]
fn a_default_filled_in_keeps_the_rows_ids_on_iceberg() {
    dv_case(true, false, false, &default_filled());
}

/// A FileIndex budget of seven keys: past it, the oldest files' keys are
/// evicted, and the newest still mapped.
const SMALL_INDEX_BYTES: usize = 600;

/// A seven-key FileIndex evicts the oldest files' keys. An update of a
/// row of one finds the row by reading the files that may hold its key —
/// in part: their footers, then the pages of their key and row id columns
/// that may hold it, never a whole file — and keeps the row's id.
#[test]
fn an_update_of_an_evicted_row_reads_its_file_in_part() {
    FORMAT_V3.set(true);
    BOUNDED_INDEX.set(true);
    let mut h = DstHarness::boot();
    h.materializer.set_pk_index_memory(SMALL_INDEX_BYTES);
    for id in 1..=12 {
        h.run_step(&Step::Insert { id, qty: id });
        h.run_step(&Step::DriveFlush);
        h.run_step(&Step::MaterializerCycle);
    }
    let key = |id: i32| {
        let row = Row::from([(ColumnName("id".into()), PgValue::Int4(id))]);
        pg2iceberg_iceberg::PkKey::from_row(&row, &[ColumnName("id".into())])
    };
    let index = h.materializer.file_index(&ident()).unwrap();
    let files: Vec<String> = index
        .candidates(&key(1))
        .into_iter()
        .map(str::to_string)
        .collect();
    assert!(!files.is_empty(), "row 1's file is evicted: {index:?}");
    h.run_step(&Step::Update { id: 1, qty: 10 });
    h.run_step(&Step::DriveFlush);
    // The materializer's reads alone (see the test below).
    h.audited
        .audit_paused
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let blob = h.storage.sim_blob();
    let read = |f: &String| (blob.gets_of(f), blob.range_bytes_of(f));
    let before: Vec<(u64, u64)> = files.iter().map(read).collect();
    block_on(h.materializer.cycle()).unwrap();
    let after: Vec<(u64, u64)> = files.iter().map(read).collect();
    h.audited
        .audit_paused
        .store(false, std::sync::atomic::Ordering::SeqCst);
    for ((f, (gets, ranged)), (gets_after, ranged_after)) in files.iter().zip(before).zip(after) {
        assert_eq!(gets_after, gets, "{f} read whole");
        assert!(ranged_after > ranged, "{f} not read");
    }
    check_step_invariants(&h).unwrap();
    check_invariants(&mut h).unwrap();
}

/// A step updates rows into one file, storing their ids: a one-key
/// FileIndex takes in its keys until its budget runs out, evicts them —
/// the file among them, its stored ids with it — and maps the last. An
/// update of that row finds it in the index, but not the id it stores: it
/// reads that from the file — in part, the row id column's page holding
/// the row — and keeps it.
#[test]
fn an_update_of_a_row_mapped_into_an_evicted_file_keeps_its_id() {
    FORMAT_V3.set(true);
    BOUNDED_INDEX.set(true);
    let mut h = DstHarness::boot();
    h.materializer.set_pk_index_memory(TINY_INDEX_BYTES);
    for id in 1..=12 {
        h.run_step(&Step::Insert { id, qty: id });
    }
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    for id in 1..=12 {
        h.run_step(&Step::Update { id, qty: id * 10 });
    }
    h.run_step(&Step::DriveFlush);
    h.run_step(&Step::MaterializerCycle);
    let key = |id: i32| {
        let row = Row::from([(ColumnName("id".into()), PgValue::Int4(id))]);
        pg2iceberg_iceberg::PkKey::from_row(&row, &[ColumnName("id".into())])
    };
    let index = h.materializer.file_index(&ident()).unwrap();
    let (file, at) = index.locate(&key(12)).expect("row 12's key is mapped");
    assert!(
        index.row_id(file, at).is_none(),
        "the index doesn't know the ids {file} stores: {index:?}"
    );
    let file = file.to_string();
    let row_id = |h: &DstHarness| {
        let lineage = block_on(h.storage.lineage(&ident())).unwrap().unwrap();
        lineage[&key(12)].1
    };
    let kept = row_id(&h);
    h.run_step(&Step::Update { id: 12, qty: 1200 });
    h.run_step(&Step::DriveFlush);
    h.audited
        .audit_paused
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let blob = h.storage.sim_blob();
    let (gets, ranged) = (blob.gets_of(&file), blob.range_bytes_of(&file));
    block_on(h.materializer.cycle()).unwrap();
    let read = (
        blob.gets_of(&file) - gets,
        blob.range_bytes_of(&file) - ranged,
    );
    h.audited
        .audit_paused
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(read.0, 0, "{file} read whole");
    assert!(read.1 > 0, "{file} not read");
    // (The audit, paused, didn't check it.)
    assert_eq!(row_id(&h), kept, "row 12 kept its id");
    check_step_invariants(&h).unwrap();
    check_invariants(&mut h).unwrap();
}

/// Compaction merges files a seven-key FileIndex evicted with files it
/// holds into one output, which is evicted for the rows it holds that the
/// map doesn't — and maps the keys of the rows that came from the files
/// it held. An update of one of those keeps the row's id, which the index
/// holds: it must not read the output for it, as every update of it would.
#[test]
fn an_update_in_an_evicted_compaction_output_reads_no_data_file() {
    FORMAT_V3.set(true);
    BOUNDED_INDEX.set(true);
    let mut h = DstHarness::boot();
    h.materializer.set_pk_index_memory(SMALL_INDEX_BYTES);
    for id in 1..=12 {
        h.run_step(&Step::Insert { id, qty: id });
        h.run_step(&Step::DriveFlush);
        h.run_step(&Step::MaterializerCycle);
    }
    let cfg = CompactionConfig {
        data_file_threshold: 1,
        delete_file_threshold: 1,
        delete_ratio: 0.0,
        target_size_bytes: 1 << 20,
        max_input_bytes_per_pass: 1 << 30,
    };
    block_on(h.materializer.compact_table(&ident(), &cfg))
        .unwrap()
        .expect("the small files are merged");
    check_step_invariants(&h).unwrap();
    let key = |id: i32| {
        let row = Row::from([(ColumnName("id".into()), PgValue::Int4(id))]);
        pg2iceberg_iceberg::PkKey::from_row(&row, &[ColumnName("id".into())])
    };
    let index = h.materializer.file_index(&ident()).unwrap();
    let (output, _) = index.locate(&key(12)).expect("row 12's key is mapped");
    assert!(
        index.is_evicted(output),
        "the output holds rows of evicted files: {index:?}"
    );
    let output = output.to_string();
    h.run_step(&Step::Update { id: 12, qty: 120 });
    h.run_step(&Step::DriveFlush);
    // The materializer's reads alone: not the audit's, which reads the
    // whole table after a commit, nor the step's FileIndex check.
    h.audited
        .audit_paused
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let before = h.storage.sim_blob().gets_of(&output);
    block_on(h.materializer.cycle()).unwrap();
    let reads = h.storage.sim_blob().gets_of(&output) - before;
    h.audited
        .audit_paused
        .store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(reads, 0, "an update of row 12 read its file {reads} times");
    check_step_invariants(&h).unwrap();
    check_invariants(&mut h).unwrap();
}

// ---------- a table with a format version of its own ----------

/// Run `steps` with `orders` in a format version of its own — v3 when the
/// sink's is v2 (`sink_v3` false), v2 when it's v3 — beside `sales.orders`,
/// in the sink's: the same name in another namespace, so a version keyed
/// by name alone would land on both.
fn own_format_case(prod: bool, sink_v3: bool, steps: &[Step]) {
    FORMAT_V3.set(sink_v3);
    OWN_FORMAT.set(true);
    SECOND_TABLE.set(1);
    PROD_BACKEND.set(prod);
    let mut h = DstHarness::boot();
    for step in steps {
        h.run_step(step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    if let Err(e) = check_invariants(&mut h) {
        panic!("at quiescence: {e}");
    }
}

/// Inserts, updates and deletes on both tables, materialized together,
/// compacted, and again after a restart: each table's deletes as its own
/// version has them — deletion vectors on the v3 one (invariant 24),
/// equality deletes on the v2 one, which the catalogs refuse vectors.
fn own_format_steps() -> Vec<Step> {
    vec![
        Step::Insert { id: 1, qty: 10 },
        Step::Insert { id: 2, qty: 20 },
        Step::OtherInsert { id: 1, qty: 10 },
        Step::OtherInsert { id: 2, qty: 20 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Update { id: 1, qty: 11 },
        Step::Delete { id: 2 },
        Step::OtherUpdate { id: 1, qty: 11 },
        Step::OtherDelete { id: 2 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Compact,
        Step::RestartMaterializer,
        Step::Update { id: 1, qty: 12 },
        Step::OtherUpdate { id: 1, qty: 12 },
        Step::DriveFlush,
        Step::MaterializerCycle,
    ]
}

/// A v3 table beside v2 ones: `tables[].iceberg.format_version: 3` under
/// `sink.format_version: 2`.
#[test]
fn a_table_is_created_in_its_own_format_version() {
    own_format_case(false, false, &own_format_steps());
}

#[cfg(feature = "integration")]
#[test]
fn a_table_is_created_in_its_own_format_version_on_iceberg() {
    own_format_case(true, false, &own_format_steps());
}

/// A v2 table beside v3 ones: `tables[].iceberg.format_version: 2` under
/// `sink.format_version: 3`.
#[test]
fn a_table_is_created_in_its_own_format_version_under_a_v3_sink() {
    own_format_case(false, true, &own_format_steps());
}

#[cfg(feature = "integration")]
#[test]
fn a_table_is_created_in_its_own_format_version_under_a_v3_sink_on_iceberg() {
    own_format_case(true, true, &own_format_steps());
}

// ---------- a transaction staged before a crash ----------

/// Insert row 2, then run `tx`; the pipeline takes in both transactions
/// (`messages` of them, up to `tx`'s commit), and the three rows they
/// hold fill it, so it stages them as `tx` commits. It crashes before the
/// slot is acked, and the stream resumes past what it staged: Postgres
/// doesn't send `tx` again. Staged twice, it would be applied twice
/// (invariant 4), and on a v3 table a row it deleted and inserted again,
/// or moved to another key, would take a new id (26).
fn staged_before_a_crash(prod: bool, v3: bool, tx: Step, messages: usize) {
    FORMAT_V3.set(v3);
    PROD_BACKEND.set(prod);
    // On production's side, over the wire too: its decoder reads each
    // commit's end.
    WIRE.set(prod);
    let mut h = DstHarness::boot();
    for step in [
        Step::Insert { id: 1, qty: 10 },
        Step::DriveFlush,
        Step::MaterializerCycle,
        Step::Insert { id: 2, qty: 20 },
        tx,
        Step::DrivePartial { n: messages },
        Step::MaterializerCycle,
        Step::CrashMidStream,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}

/// Row 1 moved to key 5: 3 + 3 messages.
fn key_change() -> (Step, usize) {
    let change = Step::ChangePk {
        from: 1,
        to: 5,
        toast: false,
    };
    (change, 6)
}

/// The table truncated and row 3 inserted: 3 + 5 messages.
fn truncate_and_insert() -> (Step, usize) {
    let truncate = Step::Truncate {
        reinsert: Some((3, 30)),
    };
    (truncate, 8)
}

#[test]
fn a_transaction_staged_before_a_crash_is_staged_once() {
    let (tx, n) = key_change();
    staged_before_a_crash(false, false, tx, n);
}

#[cfg(feature = "integration")]
#[test]
fn a_transaction_staged_before_a_crash_is_staged_once_on_iceberg() {
    let (tx, n) = key_change();
    staged_before_a_crash(true, false, tx, n);
}

#[test]
fn a_key_change_staged_before_a_crash_keeps_the_rows_id() {
    let (tx, n) = key_change();
    staged_before_a_crash(false, true, tx, n);
}

#[cfg(feature = "integration")]
#[test]
fn a_key_change_staged_before_a_crash_keeps_the_rows_id_on_iceberg() {
    let (tx, n) = key_change();
    staged_before_a_crash(true, true, tx, n);
}

#[test]
fn a_row_inserted_after_a_truncate_staged_before_a_crash_keeps_its_id() {
    let (tx, n) = truncate_and_insert();
    staged_before_a_crash(false, true, tx, n);
}

#[cfg(feature = "integration")]
#[test]
fn a_row_inserted_after_a_truncate_staged_before_a_crash_keeps_its_id_on_iceberg() {
    let (tx, n) = truncate_and_insert();
    staged_before_a_crash(true, true, tx, n);
}

/// Found by the random DST: a key change during a backfill, staged before
/// a crash, the backfill's rows staged after it.
#[test]
fn a_key_change_during_a_backfill_keeps_the_rows_id() {
    FORMAT_V3.set(true);
    BACKFILL.set(true);
    let mut h = DstHarness::boot();
    for step in [
        Step::ChangePk {
            from: 1,
            to: 5,
            toast: false,
        },
        Step::DrivePartial { n: 5 },
        Step::DrivePartial { n: 2 },
        Step::CrashMidStream,
    ] {
        h.run_step(&step);
        if let Err(e) = check_step_invariants(&h) {
            panic!("after {step:?}: {e}");
        }
    }
    check_invariants(&mut h).unwrap();
}
