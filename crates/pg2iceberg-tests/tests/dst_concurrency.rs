//! pg2iceberg against stores a round trip away, as a real object store
//! and catalog are: requests that don't depend on each other overlap,
//! and at most a fixed number run at once.
//!
//! Every store call takes `LATENCY` of tokio's paused time, so a test
//! measures round trips exactly and runs instantly.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use pg2iceberg_coord::schema::CoordSchema;
use pg2iceberg_coord::{
    CommitBatch, CoordCommitReceipt, Coordinator, LogEntry, MarkerInfo, Result as CoordResult,
    StagedLogSize, TableSnapshotState,
};
use pg2iceberg_core::partition::{PartitionField, Transform};
use pg2iceberg_core::{
    ColumnName, ColumnSchema, IcebergType, Lsn, Namespace, PgValue, Row, TableIdent, TableSchema,
    Timestamp, WorkerId,
};
use pg2iceberg_iceberg::compact::READ_AHEAD as PASS_READ_AHEAD;
use pg2iceberg_iceberg::{read_materialized_state, Catalog, CompactionConfig, CompactionOutcome};
use pg2iceberg_logical::materializer::{
    CounterMaterializerNamer, Materializer, MaterializerNamer, STEPS_PER_COMMIT,
};
use pg2iceberg_logical::pipeline::{CounterBlobNamer, Pipeline};
use pg2iceberg_logical::staged_log::READ_AHEAD;
use pg2iceberg_sim::blob::MemoryBlobStore;
use pg2iceberg_sim::catalog::MemoryCatalog;
use pg2iceberg_sim::clock::TestClock;
use pg2iceberg_sim::coord::MemoryCoordinator;
use pg2iceberg_sim::postgres::{SimPostgres, SimReplicationStream};
use pg2iceberg_snapshot::{Concurrency, SnapshotSource, Snapshotter};
use pg2iceberg_stream::{BlobInfo, BlobStore, Result as BlobResult};
use tokio::sync::{Mutex, RwLock};
use tokio::time::Instant;

const SLOT: &str = "slot-concurrency";
const PUB: &str = "pub-concurrency";
const LATENCY: Duration = Duration::from_millis(100);
/// Longer than any cycle here takes: one that hasn't finished by then
/// never will.
const STALLED: Duration = Duration::from_secs(3600);

fn ident() -> TableIdent {
    ident_n(0)
}

/// The `n`th table: `orders`, then `orders_1`, `orders_2`, ...
fn ident_n(n: usize) -> TableIdent {
    TableIdent {
        namespace: Namespace(vec!["public".into()]),
        name: match n {
            0 => "orders".into(),
            n => format!("orders_{n}"),
        },
    }
}

fn column(name: &str, field_id: i32, ty: IcebergType, pk: bool) -> ColumnSchema {
    ColumnSchema {
        name: name.into(),
        field_id,
        ty,
        nullable: !pk,
        is_primary_key: pk,
    }
}

/// The `n`th table's schema; `partitioned` by `qty`.
fn schema_n(n: usize, partitioned: bool) -> TableSchema {
    TableSchema {
        ident: ident_n(n),
        columns: vec![
            column("id", 1, IcebergType::Int, true),
            column("qty", 2, IcebergType::Int, false),
            column("note", 3, IcebergType::String, false),
        ],
        partition_spec: if partitioned {
            vec![PartitionField {
                source_column: "qty".into(),
                name: "qty".into(),
                transform: Transform::Identity,
            }]
        } else {
            vec![]
        },
        pg_schema: None,
    }
}

fn row(id: i32, qty: i32) -> Row {
    Row::from([
        (ColumnName("id".into()), PgValue::Int4(id)),
        (ColumnName("qty".into()), PgValue::Int4(qty)),
        (
            ColumnName("note".into()),
            PgValue::Text(format!("note {id}")),
        ),
    ])
}

/// Requests of a kind in flight now, and the most there have been at once.
#[derive(Default)]
struct InFlight {
    now: AtomicUsize,
    peak: AtomicUsize,
}

impl InFlight {
    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    fn reset_peak(&self) {
        self.peak.store(0, Ordering::SeqCst);
    }
}

/// Counts a request in flight until dropped: completed or abandoned.
struct Reading<'a>(&'a InFlight);

impl<'a> Reading<'a> {
    fn start(reads: &'a InFlight) -> Self {
        let now = reads.now.fetch_add(1, Ordering::SeqCst) + 1;
        reads.peak.fetch_max(now, Ordering::SeqCst);
        Self(reads)
    }
}

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        self.0.now.fetch_sub(1, Ordering::SeqCst);
    }
}

/// The stores a test's materializer works against.
#[derive(Clone, Copy)]
struct Stores {
    batch_rows: usize,
    /// The most events a cycle reads before it stops.
    cycle_rows: usize,
    /// How long the `n`th read takes.
    read_latency: fn(usize) -> Duration,
    /// The pieces a read's bytes arrive in, each only once the last is
    /// taken — a large file streams in over many round trips, and only
    /// while its reader reads it.
    read_pieces: u32,
    /// The object store request, by number, that finds the credentials
    /// expired, and refreshes them.
    expire_at: Option<usize>,
    /// Whether the coordinator takes one request at a time, a round trip
    /// each, as `PostgresCoordinator` on its one connection does.
    one_connection: bool,
    /// How long naming a compaction output takes: stands in for the work
    /// a pass does between outputs — encoding the next.
    compact_namer_latency: Duration,
    /// Whether the table is partitioned (by `qty`).
    partitioned: bool,
    /// How many tables (`ident_n`).
    tables: usize,
}

impl Stores {
    fn new(batch_rows: usize) -> Self {
        Self {
            batch_rows,
            cycle_rows: usize::MAX,
            read_latency: |_| LATENCY,
            read_pieces: 1,
            expire_at: None,
            one_connection: false,
            compact_namer_latency: Duration::ZERO,
            partitioned: false,
            tables: 1,
        }
    }
}

/// `MemoryBlobStore` a round trip away: every call takes `LATENCY`, but
/// the `n`th read `read_latency(n)`.
///
/// Every request first checks its credentials, under a lock that the
/// request finding them expired holds while it refreshes them from the
/// catalog — `VendedBlobStoreRouter`'s.
struct SlowBlobStore {
    inner: Arc<MemoryBlobStore>,
    stores: Stores,
    reads: InFlight,
    writes: InFlight,
    gets: AtomicUsize,
    requests: AtomicUsize,
    /// `Stores::expire_at`, or a later one ([`Self::expire_in`]).
    expire_at: AtomicUsize,
    credentials: RwLock<()>,
    /// Uploads to paths with this in them fail.
    failing_puts: std::sync::Mutex<Option<String>>,
}

impl SlowBlobStore {
    /// The credentials expire as the `n`th request from now goes out.
    fn expire_in(&self, n: usize) {
        let now = self.requests.load(Ordering::SeqCst);
        self.expire_at.store(now + n, Ordering::SeqCst);
    }

    async fn authorize(&self) {
        let n = self.requests.fetch_add(1, Ordering::SeqCst);
        if self.expire_at.load(Ordering::SeqCst) == n {
            let _refreshing = self.credentials.write().await;
            tokio::time::sleep(10 * LATENCY).await;
        } else {
            let _checking = self.credentials.read().await;
        }
    }
}

#[async_trait]
impl BlobStore for SlowBlobStore {
    async fn put(&self, path: &str, bytes: Bytes) -> BlobResult<()> {
        let _writing = Reading::start(&self.writes);
        self.authorize().await;
        let failing = self.failing_puts.lock().unwrap().clone();
        if failing.is_some_and(|f| path.contains(&f)) {
            tokio::time::sleep(LATENCY).await;
            return Err(pg2iceberg_stream::StreamError::Io(format!(
                "injected: {path}"
            )));
        }
        tokio::time::sleep(LATENCY).await;
        self.inner.put(path, bytes).await
    }

    async fn get(&self, path: &str) -> BlobResult<Bytes> {
        let _reading = Reading::start(&self.reads);
        self.authorize().await;
        let n = self.gets.fetch_add(1, Ordering::SeqCst);
        let pieces = self.stores.read_pieces;
        for _ in 0..pieces {
            tokio::time::sleep((self.stores.read_latency)(n) / pieces).await;
        }
        self.inner.get(path).await
    }

    async fn get_range(&self, path: &str, range: std::ops::Range<u64>) -> BlobResult<Bytes> {
        let _reading = Reading::start(&self.reads);
        self.authorize().await;
        let n = self.gets.fetch_add(1, Ordering::SeqCst);
        let pieces = self.stores.read_pieces;
        for _ in 0..pieces {
            tokio::time::sleep((self.stores.read_latency)(n) / pieces).await;
        }
        self.inner.get_range(path, range).await
    }

    async fn list(&self, prefix: &str) -> BlobResult<Vec<BlobInfo>> {
        self.authorize().await;
        tokio::time::sleep(LATENCY).await;
        self.inner.list(prefix).await
    }

    async fn delete(&self, path: &str) -> BlobResult<()> {
        self.authorize().await;
        tokio::time::sleep(LATENCY).await;
        self.inner.delete(path).await
    }
}

/// `CounterMaterializerNamer`, but naming a compaction output takes
/// `latency`.
struct SlowNamer {
    inner: CounterMaterializerNamer,
    latency: Duration,
}

#[async_trait]
impl MaterializerNamer for SlowNamer {
    async fn next_path(&self, table: &TableIdent, kind: &str, partition_segment: &str) -> String {
        if kind == "compact" {
            tokio::time::sleep(self.latency).await;
        }
        self.inner.next_path(table, kind, partition_segment).await
    }

    async fn table_dir(&self, table: &TableIdent) -> String {
        self.inner.table_dir(table).await
    }
}

/// `MemoryCoordinator` on one connection a round trip away: a request
/// holds it until answered, and the others wait their turn.
struct OneConnection {
    inner: Arc<MemoryCoordinator>,
    connection: Mutex<()>,
}

impl OneConnection {
    async fn request<T>(&self, call: impl std::future::Future<Output = T>) -> T {
        let _connection = self.connection.lock().await;
        tokio::time::sleep(LATENCY).await;
        call.await
    }
}

#[async_trait]
impl Coordinator for OneConnection {
    async fn claim_offsets(&self, batch: &CommitBatch) -> CoordResult<CoordCommitReceipt> {
        self.request(self.inner.claim_offsets(batch)).await
    }
    async fn read_log(
        &self,
        table: &TableIdent,
        after_offset: u64,
        limit: usize,
    ) -> CoordResult<Vec<LogEntry>> {
        self.request(self.inner.read_log(table, after_offset, limit))
            .await
    }
    async fn truncate_log(
        &self,
        table: &TableIdent,
        before_offset: u64,
        limit: usize,
    ) -> CoordResult<Vec<String>> {
        self.request(self.inner.truncate_log(table, before_offset, limit))
            .await
    }
    async fn staged_log_size(&self, table: &TableIdent) -> CoordResult<StagedLogSize> {
        self.request(self.inner.staged_log_size(table)).await
    }
    async fn ensure_cursor(&self, group: &str, table: &TableIdent) -> CoordResult<()> {
        self.request(self.inner.ensure_cursor(group, table)).await
    }
    async fn get_cursor(&self, group: &str, table: &TableIdent) -> CoordResult<Option<i64>> {
        self.request(self.inner.get_cursor(group, table)).await
    }
    async fn set_cursor(&self, group: &str, table: &TableIdent, to_offset: i64) -> CoordResult<()> {
        self.request(self.inner.set_cursor(group, table, to_offset))
            .await
    }
    async fn set_committed_cursor(
        &self,
        group: &str,
        table: &TableIdent,
        to_offset: i64,
    ) -> CoordResult<()> {
        self.request(self.inner.set_committed_cursor(group, table, to_offset))
            .await
    }
    async fn committed_offset(&self, group: &str, table: &TableIdent) -> CoordResult<Option<u64>> {
        self.request(self.inner.committed_offset(group, table))
            .await
    }
    async fn table_cursors(&self, table: &TableIdent) -> CoordResult<Vec<(String, i64)>> {
        self.request(self.inner.table_cursors(table)).await
    }
    async fn register_consumer(
        &self,
        group: &str,
        worker: &WorkerId,
        ttl: Duration,
    ) -> CoordResult<()> {
        self.request(self.inner.register_consumer(group, worker, ttl))
            .await
    }
    async fn unregister_consumer(&self, group: &str, worker: &WorkerId) -> CoordResult<()> {
        self.request(self.inner.unregister_consumer(group, worker))
            .await
    }
    async fn active_consumers(&self, group: &str) -> CoordResult<Vec<WorkerId>> {
        self.request(self.inner.active_consumers(group)).await
    }
    async fn pipeline_system_identifier(&self) -> CoordResult<u64> {
        self.request(self.inner.pipeline_system_identifier()).await
    }
    async fn set_pipeline_system_identifier(&self, sysid: u64) -> CoordResult<()> {
        self.request(self.inner.set_pipeline_system_identifier(sysid))
            .await
    }
    async fn claim_group(&self, group: &str) -> CoordResult<()> {
        self.request(self.inner.claim_group(group)).await
    }
    async fn flushed_lsn(&self) -> CoordResult<Lsn> {
        self.request(self.inner.flushed_lsn()).await
    }
    async fn set_flushed_lsn(&self, lsn: Lsn) -> CoordResult<()> {
        self.request(self.inner.set_flushed_lsn(lsn)).await
    }
    async fn replicated_lsn(&self) -> CoordResult<Lsn> {
        self.request(self.inner.replicated_lsn()).await
    }
    async fn table_state(&self, ident: &TableIdent) -> CoordResult<Option<TableSnapshotState>> {
        self.request(self.inner.table_state(ident)).await
    }
    async fn mark_table_snapshot_complete(
        &self,
        ident: &TableIdent,
        pg_oid: u32,
        snapshot_lsn: Lsn,
    ) -> CoordResult<()> {
        self.request(
            self.inner
                .mark_table_snapshot_complete(ident, pg_oid, snapshot_lsn),
        )
        .await
    }
    async fn bump_table_epoch(&self, table: &TableIdent) -> CoordResult<i64> {
        self.request(self.inner.bump_table_epoch(table)).await
    }
    async fn table_epochs(&self, tables: &[TableIdent]) -> CoordResult<BTreeMap<TableIdent, i64>> {
        self.request(self.inner.table_epochs(tables)).await
    }
    async fn begin_write(
        &self,
        table: &TableIdent,
        writer: &str,
        since_ms: i64,
    ) -> CoordResult<()> {
        self.request(self.inner.begin_write(table, writer, since_ms))
            .await
    }
    async fn end_write(&self, table: &TableIdent, writer: &str) -> CoordResult<()> {
        self.request(self.inner.end_write(table, writer)).await
    }
    async fn writes_in_flight(
        &self,
        table: &TableIdent,
    ) -> CoordResult<Vec<pg2iceberg_coord::WriteInFlight>> {
        self.request(self.inner.writes_in_flight(table)).await
    }
    async fn snapshot_progress(&self, ident: &TableIdent) -> CoordResult<Option<String>> {
        self.request(self.inner.snapshot_progress(ident)).await
    }
    async fn set_snapshot_progress(
        &self,
        ident: &TableIdent,
        last_pk_key: &str,
    ) -> CoordResult<()> {
        self.request(self.inner.set_snapshot_progress(ident, last_pk_key))
            .await
    }
    async fn clear_snapshot_progress(&self, ident: &TableIdent) -> CoordResult<()> {
        self.request(self.inner.clear_snapshot_progress(ident))
            .await
    }
    async fn pending_markers_for_table(
        &self,
        table: &TableIdent,
        cursor: i64,
    ) -> CoordResult<Vec<MarkerInfo>> {
        self.request(self.inner.pending_markers_for_table(table, cursor))
            .await
    }
    async fn record_marker_emitted(&self, uuid: &str, table: &TableIdent) -> CoordResult<()> {
        self.request(self.inner.record_marker_emitted(uuid, table))
            .await
    }
}

/// A pipeline staging into memory, and a materializer reading what it
/// staged from slow stores.
struct Harness {
    db: SimPostgres,
    stream: SimReplicationStream,
    pipeline: Pipeline<MemoryCoordinator>,
    materializer: Materializer<MemoryCatalog>,
    blob: Arc<SlowBlobStore>,
    catalog: Arc<MemoryCatalog>,
    schema: TableSchema,
}

impl Harness {
    async fn boot(stores: Stores) -> Self {
        let schemas: Vec<TableSchema> = (0..stores.tables)
            .map(|n| schema_n(n, stores.partitioned))
            .collect();
        let schema = schemas[0].clone();
        let db = SimPostgres::new();
        for s in &schemas {
            db.create_table(s.clone()).unwrap();
        }
        let idents: Vec<TableIdent> = schemas.iter().map(|s| s.ident.clone()).collect();
        db.create_publication(PUB, &idents).unwrap();
        db.create_slot(SLOT, PUB).unwrap();
        let stream = db.start_replication(SLOT).unwrap();

        let memory_coord = Arc::new(MemoryCoordinator::new(
            CoordSchema::default_name(),
            Arc::new(TestClock::at(0)),
        ));
        let coord: Arc<dyn Coordinator> = if stores.one_connection {
            Arc::new(OneConnection {
                inner: memory_coord.clone(),
                connection: Mutex::new(()),
            })
        } else {
            memory_coord.clone()
        };
        let memory = Arc::new(MemoryBlobStore::new());
        let blob = Arc::new(SlowBlobStore {
            inner: memory.clone(),
            stores,
            reads: InFlight::default(),
            writes: InFlight::default(),
            gets: AtomicUsize::new(0),
            requests: AtomicUsize::new(0),
            expire_at: AtomicUsize::new(stores.expire_at.unwrap_or(usize::MAX)),
            credentials: RwLock::new(()),
            failing_puts: std::sync::Mutex::new(None),
        });
        let catalog = Arc::new(MemoryCatalog::new());
        let mut pipeline = Pipeline::new(
            memory_coord,
            memory,
            Arc::new(CounterBlobNamer::new("s3://stage")),
            64,
        );
        for ident in &idents {
            pipeline.register_primary_keys(ident.clone(), vec![ColumnName("id".into())]);
        }
        let mut materializer = Materializer::new(
            coord,
            blob.clone(),
            catalog.clone(),
            Arc::new(SlowNamer {
                inner: CounterMaterializerNamer::new("s3://table"),
                latency: stores.compact_namer_latency,
            }),
            "default",
            stores.batch_rows,
        )
        .with_cycle_rows(stores.cycle_rows);
        for s in &schemas {
            materializer.register_table(s.clone()).await.unwrap();
        }
        Self {
            db,
            stream,
            pipeline,
            materializer,
            blob,
            catalog,
            schema,
        }
    }

    /// Commit `tx` in the source and stage it on its own: one log entry.
    async fn stage(&mut self, tx: impl FnOnce(&mut pg2iceberg_sim::postgres::TxHandle)) {
        let mut handle = self.db.begin_tx();
        tx(&mut handle);
        handle.commit(Timestamp(0)).unwrap();
        while let Some(msg) = self.stream.recv() {
            self.pipeline.process(msg).await.unwrap();
        }
        self.pipeline.flush().await.unwrap();
    }

    /// `rows` transactions inserting a row each: a log entry each.
    async fn stage_inserts(&mut self, rows: usize) {
        for i in 0..rows as i32 {
            self.stage(|tx| {
                tx.insert(&ident(), row(i, i));
            })
            .await;
        }
    }

    /// A materializer cycle; it fails the test if it stalls.
    async fn cycle(&mut self) -> usize {
        tokio::time::timeout(STALLED, self.materializer.cycle())
            .await
            .expect("the cycle stalled")
            .unwrap()
    }

    /// A compaction pass over the table; it fails the test if it stalls,
    /// or if there was nothing to do.
    async fn compact(&mut self, config: &CompactionConfig) -> CompactionOutcome {
        tokio::time::timeout(STALLED, self.materializer.compact_table(&ident(), config))
            .await
            .expect("the pass stalled")
            .unwrap()
            .expect("nothing to compact")
    }

    /// A compaction pass, and how long it took.
    async fn timed_compact(&mut self, config: &CompactionConfig) -> (CompactionOutcome, Duration) {
        let start = Instant::now();
        let outcome = self.compact(config).await;
        (outcome, start.elapsed())
    }

    /// `files` data files of `rows` rows each, inserted a cycle apiece:
    /// ids `i * rows ..`.
    async fn data_files(&mut self, files: usize, rows: usize) {
        for i in 0..files {
            self.stage(|tx| {
                for id in i * rows..(i + 1) * rows {
                    tx.insert(&ident(), row(id as i32, 0));
                }
            })
            .await;
            self.cycle().await;
        }
    }

    /// A materializer cycle, and how long it took.
    async fn timed_cycle(&mut self) -> Duration {
        let start = Instant::now();
        self.cycle().await;
        start.elapsed()
    }

    /// The materializer's FileIndex is the one the catalog's files make.
    async fn assert_index_matches_catalog(&self) {
        let rebuilt = pg2iceberg_iceberg::rebuild_from_catalog(
            self.catalog.as_ref(),
            self.blob.inner.as_ref(),
            &ident(),
            &self.schema,
            &[ColumnName("id".into())],
        )
        .await
        .unwrap();
        assert!(
            self.materializer.file_index(&ident()) == Some(&rebuilt),
            "the FileIndex differs from the catalog's"
        );
    }

    async fn assert_iceberg_matches_pg(&self) {
        self.assert_table_matches_pg(0).await;
    }

    /// The `n`th table in Iceberg holds what it does in Postgres.
    async fn assert_table_matches_pg(&self, n: usize) {
        let id = |r: &Row| match r.get(&ColumnName("id".into())) {
            Some(PgValue::Int4(v)) => *v,
            _ => 0,
        };
        let ident = ident_n(n);
        let schema = TableSchema {
            ident: ident.clone(),
            ..self.schema.clone()
        };
        let mut iceberg = read_materialized_state(
            self.catalog.as_ref(),
            self.blob.inner.as_ref(),
            &ident,
            &schema,
            &[ColumnName("id".into())],
        )
        .await
        .unwrap();
        let mut pg = self.db.read_table(&ident).unwrap();
        iceberg.sort_by_key(id);
        pg.sort_by_key(id);
        assert_eq!(iceberg, pg);
    }
}

/// A cycle reads the staged chunks ahead of the one it's applying, so a
/// table's backlog costs a round trip per `READ_AHEAD` chunks, not one per
/// chunk — and no more than `READ_AHEAD` reads are in flight.
#[tokio::test(start_paused = true)]
async fn a_cycle_reads_staged_chunks_ahead() {
    // More than a page of the log.
    const STAGED: usize = 100;
    let mut h = Harness::boot(Stores::new(1024)).await;
    h.stage_inserts(STAGED).await;

    let took = h.timed_cycle().await;

    assert_eq!(h.blob.reads.peak(), READ_AHEAD, "reads in flight at once");
    // Then one more, to upload the step's data file.
    let round_trips = STAGED.div_ceil(READ_AHEAD) as u32 + 1;
    assert!(
        took <= LATENCY * round_trips,
        "{STAGED} staged chunks took {took:?}, {} round trips",
        took.as_millis() / LATENCY.as_millis(),
    );
    h.assert_iceberg_matches_pg().await;
}

/// Chunks read ahead are applied in log order, however their reads
/// finish: here every read finishes before every read issued before it.
/// Every chunk inserts a row and updates one they all share, and commits
/// on its own: a chunk applied out of order, or skipped, shows.
#[tokio::test(start_paused = true)]
async fn chunks_read_ahead_apply_in_order() {
    const CHUNKS: i32 = 32;
    // Two round trips sooner than the read before: sooner than any read
    // issued in the commits since, too.
    let sooner = |n: usize| 2 * LATENCY * (64 - n as u32);
    let mut h = Harness::boot(Stores {
        read_latency: sooner,
        ..Stores::new(2)
    })
    .await;
    h.stage(|tx| {
        tx.insert(&ident(), row(0, 0));
    })
    .await;
    for id in 1..CHUNKS {
        h.stage(|tx| {
            tx.insert(&ident(), row(id, id));
            tx.update(&ident(), row(0, id));
        })
        .await;
    }

    h.cycle().await;

    h.assert_iceberg_matches_pg().await;
}

/// The reads ahead go on while the cycle commits what it has read: here
/// each staged chunk takes four round trips to stream in, and each is its
/// own transaction, committed with an upload of one. Read only between
/// commits, the chunks would fall behind them; read during them, they
/// keep up, and the cycle takes a round trip per commit.
#[tokio::test(start_paused = true)]
async fn reads_ahead_go_on_while_the_cycle_commits() {
    const STAGED: usize = 64;
    let mut h = Harness::boot(Stores {
        read_latency: |_| 4 * LATENCY,
        read_pieces: 64,
        ..Stores::new(1)
    })
    .await;
    h.stage_inserts(STAGED).await;

    let took = h.timed_cycle().await;

    // The first chunks' reads, then the commits.
    let round_trips = 4 + STAGED as u32 + 1;
    assert!(
        took <= LATENCY * round_trips,
        "{STAGED} commits took {took:?}, {} round trips",
        took.as_millis() / LATENCY.as_millis(),
    );
    h.assert_iceberg_matches_pg().await;
}

/// What's read ahead is bounded, not just what's in flight: a cycle
/// committing one transaction at a time, its reads ahead each done in a
/// round trip, has read at most `READ_AHEAD` chunks past where it stops.
#[tokio::test(start_paused = true)]
async fn a_cycle_reads_at_most_read_ahead_past_where_it_stops() {
    let mut h = Harness::boot(Stores {
        cycle_rows: 4,
        ..Stores::new(1)
    })
    .await;
    h.stage_inserts(64).await;

    let applied = h.cycle().await;

    // And the entry it stopped at, read but left for the next cycle.
    let read = h.blob.gets.load(Ordering::SeqCst);
    assert!(
        read <= applied + 1 + READ_AHEAD,
        "read {read} chunks, applied {applied}"
    );
}

/// A read ahead that refreshes the object store's credentials holds the
/// lock every other request waits on until it's done: the cycle's own
/// uploads wait for it, so it has to go on meanwhile.
#[tokio::test(start_paused = true)]
async fn a_read_ahead_refreshing_credentials_doesnt_stall_the_cycle() {
    let mut h = Harness::boot(Stores {
        // The cycle's first reads all go out before it uploads anything:
        // the fourth is read ahead.
        expire_at: Some(3),
        ..Stores::new(1)
    })
    .await;
    h.stage_inserts(32).await;

    h.cycle().await;

    h.assert_iceberg_matches_pg().await;
}

/// On `PostgresCoordinator`'s one connection, listing the next page of
/// the log ahead holds the connection the cycle's own coordinator
/// requests wait for: it has to go on meanwhile.
#[tokio::test(start_paused = true)]
async fn listing_the_log_ahead_doesnt_stall_the_cycle() {
    let mut h = Harness::boot(Stores {
        one_connection: true,
        ..Stores::new(1)
    })
    .await;
    // Several pages of the log.
    h.stage_inserts(200).await;

    h.cycle().await;

    h.assert_iceberg_matches_pg().await;
}

/// A step whose updates leave TOASTed columns out reads the data files
/// holding their prior values together, not one after another.
#[tokio::test(start_paused = true)]
async fn a_step_reads_prior_rows_together() {
    const FILES: usize = 16;
    let mut h = Harness::boot(Stores::new(1024)).await;
    // One data file per row.
    for i in 0..FILES as i32 {
        h.stage(|tx| {
            tx.insert(&ident(), row(i, i));
        })
        .await;
        h.cycle().await;
    }
    // Each row updated, its note TOASTed: unchanged, so not sent.
    h.stage(|tx| {
        for i in 0..FILES as i32 {
            tx.update_with_unchanged(&ident(), row(i, i + 100), vec![ColumnName("note".into())]);
        }
    })
    .await;
    h.blob.reads.reset_peak();

    h.cycle().await;

    assert_eq!(h.blob.reads.peak(), READ_AHEAD, "reads in flight at once");
    h.assert_iceberg_matches_pg().await;
}

/// Compaction that merges the table's small files in one pass, rolling
/// outputs over at `target` bytes.
fn merge(target: u64) -> CompactionConfig {
    CompactionConfig {
        data_file_threshold: 2,
        delete_file_threshold: usize::MAX,
        delete_ratio: f64::INFINITY,
        target_size_bytes: target,
        max_input_bytes_per_pass: u64::MAX,
    }
}

/// Compaction that rewrites the files deletes killed rows in, in one
/// pass, rolling outputs over at `target` bytes.
fn purge(target: u64) -> CompactionConfig {
    CompactionConfig {
        data_file_threshold: usize::MAX,
        delete_file_threshold: 1,
        delete_ratio: f64::INFINITY,
        target_size_bytes: target,
        max_input_bytes_per_pass: u64::MAX,
    }
}

/// A compaction pass reads its input files ahead of the one it's
/// rewriting: a round trip per `PASS_READ_AHEAD` files, not per file.
#[tokio::test(start_paused = true)]
async fn a_pass_reads_its_inputs_ahead() {
    const FILES: usize = 32;
    let mut h = Harness::boot(Stores::new(1024)).await;
    h.data_files(FILES, 1).await;
    h.blob.reads.reset_peak();

    let (outcome, took) = h.timed_compact(&merge(1 << 30)).await;

    assert_eq!(outcome.input_data_files, FILES);
    assert_eq!(
        h.blob.reads.peak(),
        PASS_READ_AHEAD,
        "reads in flight at once"
    );
    // Then one more, to upload the output.
    let round_trips = FILES.div_ceil(PASS_READ_AHEAD) as u32 + 1;
    assert!(
        took <= LATENCY * round_trips,
        "{FILES} inputs took {took:?}, {} round trips",
        took.as_millis() / LATENCY.as_millis(),
    );
    h.assert_iceberg_matches_pg().await;
}

/// What a pass reads ahead is bounded in bytes too, by a target file's
/// size: here three inputs' worth.
#[tokio::test(start_paused = true)]
async fn a_pass_reads_ahead_at_most_a_target_files_bytes() {
    let mut h = Harness::boot(Stores::new(1024)).await;
    h.data_files(16, 1).await;
    let largest = h
        .catalog
        .snapshots(&ident())
        .await
        .unwrap()
        .iter()
        .flat_map(|s| &s.data_files)
        .map(|f| f.byte_size)
        .max()
        .unwrap();
    h.blob.reads.reset_peak();

    h.compact(&merge(3 * largest)).await;

    assert_eq!(h.blob.reads.peak(), 3, "reads in flight at once");
    h.assert_iceberg_matches_pg().await;
}

/// A pass reads the delete files it applies together, not one after
/// another.
#[tokio::test(start_paused = true)]
async fn a_pass_reads_its_delete_files_together() {
    const DELETES: usize = 16;
    let mut h = Harness::boot(Stores::new(1024)).await;
    h.data_files(1, DELETES).await;
    // A delete file per row: the data file's every row is dead.
    for id in 0..DELETES as i32 {
        h.stage(|tx| {
            tx.update(&ident(), row(id, 1));
        })
        .await;
        h.cycle().await;
    }

    let (outcome, took) = h.timed_compact(&purge(1 << 30)).await;

    assert_eq!(outcome.input_delete_files, DELETES);
    // The inputs, `PASS_READ_AHEAD` at once too — the first while the
    // delete files load — and the output's upload.
    let inputs_after = outcome.input_data_files - PASS_READ_AHEAD;
    let round_trips =
        (DELETES.div_ceil(PASS_READ_AHEAD) + inputs_after.div_ceil(PASS_READ_AHEAD)) as u32 + 1;
    assert!(
        took <= LATENCY * round_trips,
        "{DELETES} delete files took {took:?}, {} round trips",
        took.as_millis() / LATENCY.as_millis(),
    );
    h.assert_iceberg_matches_pg().await;
}

/// A table of `files` data files of two rows each, every one of which a
/// single delete file kills a row of: a purge rewrites them all.
async fn half_deleted(h: &mut Harness, files: usize) {
    h.data_files(files, 2).await;
    h.stage(|tx| {
        for i in 0..files {
            tx.delete(&ident(), row(2 * i as i32, 0));
        }
    })
    .await;
    h.cycle().await;
}

/// A pass goes on while an output uploads: here each input makes its own
/// output (outputs roll over at a byte), and the work between outputs
/// (naming the next) takes a round trip, as long as an upload. Uploading
/// each before going on would take two round trips an output.
#[tokio::test(start_paused = true)]
async fn a_pass_goes_on_while_an_output_uploads() {
    const FILES: usize = 16;
    let mut h = Harness::boot(Stores {
        compact_namer_latency: LATENCY,
        ..Stores::new(1024)
    })
    .await;
    half_deleted(&mut h, FILES).await;

    let (outcome, took) = h.timed_compact(&purge(1)).await;

    assert_eq!(outcome.output_data_files, FILES);
    // Reading the delete file and the first input, then an output a
    // round trip, then the last upload.
    let round_trips = 1 + FILES as u32 + 2;
    assert!(
        took <= LATENCY * round_trips,
        "{FILES} outputs took {took:?}, {} round trips",
        took.as_millis() / LATENCY.as_millis(),
    );
    h.assert_iceberg_matches_pg().await;
}

/// What's uploading is bounded too, by a target file's size: outputs that
/// each reach it upload one at a time, however fast they're made.
#[tokio::test(start_paused = true)]
async fn a_pass_uploads_at_most_a_target_files_bytes() {
    // Reads take no time: nothing but the bound paces the uploads.
    let mut h = Harness::boot(Stores {
        read_latency: |_| Duration::ZERO,
        ..Stores::new(1024)
    })
    .await;
    half_deleted(&mut h, 16).await;
    h.blob.writes.reset_peak();

    h.compact(&purge(1)).await;

    assert_eq!(h.blob.writes.peak(), 1, "uploads in flight at once");
    h.assert_iceberg_matches_pg().await;
}

/// A read ahead that refreshes the object store's credentials holds the
/// lock every request takes, uploads included: while the pass waits for
/// an upload stuck behind it to make room for the next, the read has to
/// go on. Here the first input makes several outputs (a decode batch
/// each), and reading the second refreshes.
#[tokio::test(start_paused = true)]
async fn a_pass_reading_ahead_while_refreshing_credentials_doesnt_stall() {
    let mut h = Harness::boot(Stores::new(8192)).await;
    h.data_files(1, 4096).await;
    h.stage(|tx| {
        tx.insert(&ident(), row(4096, 0));
        tx.insert(&ident(), row(4097, 0));
    })
    .await;
    h.cycle().await;
    h.stage(|tx| {
        for id in (0..4098).step_by(2) {
            tx.delete(&ident(), row(id, 0));
        }
    })
    .await;
    h.cycle().await;
    // After reading the delete file and the first input.
    h.blob.expire_in(2);

    let outcome = h.compact(&purge(1)).await;

    assert_eq!(outcome.input_data_files, 2);
    assert!(outcome.output_data_files > 2, "{outcome:?}");
    h.assert_iceberg_matches_pg().await;
}

/// A pass rewrites its inputs in order, however their reads finish: they
/// come grouped by partition, and an output holds one, so out of order
/// they'd make more, smaller outputs. Here every other read finishes
/// sooner, interleaving four partitions' two files each.
#[tokio::test(start_paused = true)]
async fn a_pass_rewrites_its_inputs_in_order() {
    const PARTITIONS: usize = 4;
    let mut h = Harness::boot(Stores {
        read_latency: |n| LATENCY * (1 + n as u32 % 2),
        partitioned: true,
        ..Stores::new(1024)
    })
    .await;
    for f in 0..2 * PARTITIONS {
        h.stage(|tx| {
            tx.insert(&ident(), row(f as i32, (f / 2) as i32));
        })
        .await;
        h.cycle().await;
    }

    let outcome = h.compact(&merge(1 << 30)).await;

    assert_eq!(outcome.input_data_files, 2 * PARTITIONS);
    assert_eq!(outcome.output_data_files, PARTITIONS);
    h.assert_iceberg_matches_pg().await;
}

/// A pass prepared beside the materializer — on a task of its own, while
/// cycles go on — commits after them: rows they updated or deleted since
/// it planned stay where they put them, in Iceberg and in the FileIndex,
/// though the pass rewrote their old versions.
#[tokio::test(start_paused = true)]
async fn a_pass_prepared_beside_cycles_keeps_their_changes() {
    let mut h = Harness::boot(Stores::new(1024)).await;
    half_deleted(&mut h, 8).await;
    let job = h
        .materializer
        .compaction_job(&ident(), &purge(1 << 30))
        .expect("a job");
    // Meanwhile: rows it rewrites, updated and deleted.
    h.stage(|tx| {
        tx.update(&ident(), row(1, 100));
        tx.delete(&ident(), row(3, 0));
    })
    .await;
    h.cycle().await;

    let pass = job.run().await;
    let outcome = h
        .materializer
        .commit_compaction_pass(pass)
        .await
        .unwrap()
        .expect("a pass");

    assert_eq!(outcome.input_data_files, 8);
    h.assert_iceberg_matches_pg().await;
    h.assert_index_matches_catalog().await;
    // And what comes next applies on top.
    h.stage(|tx| {
        tx.update(&ident(), row(1, 200));
        tx.insert(&ident(), row(3, 300));
        tx.update(&ident(), row(5, 500));
    })
    .await;
    h.cycle().await;
    h.assert_iceberg_matches_pg().await;
    h.assert_index_matches_catalog().await;
}

/// A pass reads the table as of the FileIndex it planned from, though it
/// runs later: a delete committed meanwhile waits for the next pass. The
/// index's counts don't know the file it hides a row in is dirty — one
/// too large to merge, so the pass leaves it — and retiring the delete
/// would bring the row back.
#[tokio::test(start_paused = true)]
async fn a_pass_reads_the_table_as_of_its_plan() {
    let mut h = Harness::boot(Stores::new(1024)).await;
    // Two files, ids 0–1 and 2–3, and a delete file: the first is dirty.
    h.data_files(2, 2).await;
    h.stage(|tx| {
        tx.delete(&ident(), row(0, 0));
    })
    .await;
    h.cycle().await;
    // Files of the target size aren't small: only the dirty one is
    // rewritten.
    let target = h
        .catalog
        .snapshots(&ident())
        .await
        .unwrap()
        .iter()
        .flat_map(|s| &s.data_files)
        .map(|f| f.byte_size)
        .max()
        .unwrap();
    let job = h
        .materializer
        .compaction_job(&ident(), &purge(target))
        .expect("a job");
    // Meanwhile, the second file loses a row.
    h.stage(|tx| {
        tx.delete(&ident(), row(2, 0));
    })
    .await;
    h.cycle().await;

    let pass = job.run().await;
    let outcome = h
        .materializer
        .commit_compaction_pass(pass)
        .await
        .unwrap()
        .expect("a pass");

    assert_eq!(outcome.input_data_files, 1);
    h.assert_iceberg_matches_pg().await;
    h.assert_index_matches_catalog().await;
}

/// The catalog commits that made the table: each marks its last snapshot
/// with the log it applied.
async fn commits(h: &Harness) -> usize {
    h.catalog
        .snapshots(&ident())
        .await
        .unwrap()
        .iter()
        .filter(|s| s.log_range.is_some())
        .count()
}

/// A cycle with more than a step to apply — catching up — commits its
/// steps several at a time: a round of catalog requests for each commit,
/// not each step. Each step is still a snapshot of its own.
#[tokio::test(start_paused = true)]
async fn a_backlog_commits_several_steps_at_once() {
    const STEPS: usize = 16;
    // A step a transaction.
    let mut h = Harness::boot(Stores::new(10)).await;
    for t in 0..STEPS {
        h.stage(|tx| {
            for i in 0..10 {
                tx.insert(&ident(), row((t * 10 + i) as i32, 0));
            }
        })
        .await;
    }

    h.cycle().await;

    assert_eq!(commits(&h).await, STEPS / STEPS_PER_COMMIT);
    h.assert_iceberg_matches_pg().await;
    h.assert_index_matches_catalog().await;
}

/// A step uploads its files together: here an update's data file and its
/// equality-delete file.
#[tokio::test(start_paused = true)]
async fn a_step_uploads_its_files_together() {
    let mut h = Harness::boot(Stores::new(1024)).await;
    h.data_files(1, 4).await;
    h.stage(|tx| {
        tx.update(&ident(), row(0, 1));
        tx.update(&ident(), row(1, 1));
    })
    .await;
    h.blob.writes.reset_peak();

    h.cycle().await;

    assert_eq!(h.blob.writes.peak(), 2, "uploads in flight at once");
    h.assert_iceberg_matches_pg().await;
}

/// A cycle still stops at its budget: it commits there, though that
/// leaves its commit short of `STEPS_PER_COMMIT` steps.
#[tokio::test(start_paused = true)]
async fn a_cycle_commits_at_its_budget() {
    // Three steps' worth.
    let mut h = Harness::boot(Stores {
        cycle_rows: 30,
        ..Stores::new(10)
    })
    .await;
    for t in 0..8 {
        h.stage(|tx| {
            for i in 0..10 {
                tx.insert(&ident(), row(t * 10 + i, 0));
            }
        })
        .await;
    }

    let applied = h.cycle().await;

    assert_eq!(applied, 30);
    assert!(h.materializer.backlogged());
    assert_eq!(commits(&h).await, 1);
}

/// A cycle applies its tables together, not one after another: four
/// tables' reads and uploads cost one table's round trips.
#[tokio::test(start_paused = true)]
async fn a_cycle_applies_its_tables_together() {
    const TABLES: usize = 4;
    let mut h = Harness::boot(Stores {
        tables: TABLES,
        ..Stores::new(1024)
    })
    .await;
    h.stage(|tx| {
        for t in 0..TABLES {
            tx.insert(&ident_n(t), row(t as i32, 0));
        }
    })
    .await;

    let took = h.timed_cycle().await;

    // Each table reads its staged chunk and uploads its data file.
    assert!(
        took <= 3 * LATENCY,
        "{TABLES} tables took {took:?}, {} round trips",
        took.as_millis() / LATENCY.as_millis(),
    );
    for t in 0..TABLES {
        h.assert_table_matches_pg(t).await;
    }
}

/// A table that fails doesn't stop the others: they commit, the cycle
/// reports the failure, and the next cycle applies the failed table —
/// none lost its state.
#[tokio::test(start_paused = true)]
async fn a_failing_table_keeps_the_others_going() {
    const TABLES: usize = 3;
    let mut h = Harness::boot(Stores {
        tables: TABLES,
        ..Stores::new(1024)
    })
    .await;
    h.stage(|tx| {
        for t in 0..TABLES {
            tx.insert(&ident_n(t), row(t as i32, 0));
        }
    })
    .await;
    *h.blob.failing_puts.lock().unwrap() = Some("orders_1".into());

    let failed = tokio::time::timeout(STALLED, h.materializer.cycle())
        .await
        .expect("the cycle stalled");

    assert!(failed.is_err(), "the failing table's cycle succeeded");
    h.assert_table_matches_pg(0).await;
    h.assert_table_matches_pg(2).await;

    *h.blob.failing_puts.lock().unwrap() = None;
    h.cycle().await;
    for t in 0..TABLES {
        h.assert_table_matches_pg(t).await;
    }
}

/// `SimPostgres`'s snapshot a round trip away: each chunk read takes
/// `LATENCY`.
struct SlowSource(SimPostgres);

#[async_trait]
impl SnapshotSource for SlowSource {
    async fn snapshot_lsn(&self) -> pg2iceberg_snapshot::Result<Lsn> {
        self.0.snapshot_lsn().await
    }

    async fn read_chunk(
        &self,
        ident: &TableIdent,
        chunk_size: usize,
        after_pk_key: Option<&str>,
    ) -> pg2iceberg_snapshot::Result<Vec<Row>> {
        tokio::time::sleep(LATENCY).await;
        self.0.read_chunk(ident, chunk_size, after_pk_key).await
    }
}

/// A snapshot reads its next chunk from Postgres while the one before it
/// stages: a chunk costs the slower of the two, not both.
#[tokio::test(start_paused = true)]
async fn a_snapshot_reads_its_next_chunk_while_one_stages() {
    const CHUNKS: usize = 10;
    const CHUNK: usize = 10;
    let h = Harness::boot(Stores::new(1024)).await;
    let mut tx = h.db.begin_tx();
    for id in 0..(CHUNKS * CHUNK) as i32 {
        tx.insert(&ident(), row(id, 0));
    }
    tx.commit(Timestamp(0)).unwrap();
    let coord = snapshot_coord();
    let mut pipeline = snapshot_pipeline(&h, &coord, 1);
    let source = SlowSource(h.db.clone());

    let start = Instant::now();
    Snapshotter::new(coord.clone())
        .with_chunk_size(CHUNK)
        .run(&source, &[schema_n(0, false)], &mut pipeline)
        .await
        .unwrap();
    let took = start.elapsed();

    // The first read, then a chunk's upload with the next read beside
    // it, and the read that finds the table done.
    assert!(
        took <= LATENCY * (CHUNKS as u32 + 3),
        "{CHUNKS} chunks took {took:?}, {} round trips",
        took.as_millis() / LATENCY.as_millis(),
    );
    let staged = coord.read_log(&ident(), 0, 1000).await.unwrap();
    assert_eq!(staged.len(), CHUNKS);
}

/// A coordinator for a snapshot to stage into, of its own.
fn snapshot_coord() -> Arc<dyn Coordinator> {
    Arc::new(MemoryCoordinator::new(
        CoordSchema::default_name(),
        Arc::new(TestClock::at(0)),
    ))
}

/// A pipeline staging the first `tables` tables' snapshot into the slow
/// store: an upload a chunk.
fn snapshot_pipeline(
    h: &Harness,
    coord: &Arc<dyn Coordinator>,
    tables: usize,
) -> Pipeline<dyn Coordinator> {
    let mut pipeline = Pipeline::new(
        coord.clone(),
        h.blob.clone() as Arc<dyn BlobStore>,
        Arc::new(CounterBlobNamer::new("s3://snapshot")),
        1000,
    );
    for t in 0..tables {
        pipeline.register_primary_keys(ident_n(t), vec![ColumnName("id".into())]);
    }
    pipeline
}

/// Up to `tables` tables at once, on tokio tasks.
fn on_tasks(tables: usize) -> Concurrency {
    Concurrency {
        tables,
        spawn: Arc::new(|table| {
            tokio::spawn(table);
        }),
    }
}

/// `rows` rows in each of the first `tables` tables.
fn fill_tables(h: &Harness, tables: usize, rows: usize) {
    let mut tx = h.db.begin_tx();
    for t in 0..tables {
        for id in 0..rows as i32 {
            tx.insert(&ident_n(t), row(id, 0));
        }
    }
    tx.commit(Timestamp(0)).unwrap();
}

async fn snapshot_complete(coord: &Arc<dyn Coordinator>, table: usize) -> bool {
    coord
        .table_state(&ident_n(table))
        .await
        .unwrap()
        .is_some_and(|s| s.snapshot_complete)
}

/// A snapshot reads its tables together, each on a task of its own:
/// four tables cost one table's round trips. Staged through pipelines of
/// their own, they leave the snapshot's flushed as far as theirs.
#[tokio::test(start_paused = true)]
async fn a_snapshot_reads_its_tables_together() {
    const TABLES: usize = 4;
    const CHUNKS: usize = 5;
    const CHUNK: usize = 10;
    let h = Harness::boot(Stores {
        tables: TABLES,
        ..Stores::new(1024)
    })
    .await;
    fill_tables(&h, TABLES, CHUNKS * CHUNK);
    let coord = snapshot_coord();
    let mut pipeline = snapshot_pipeline(&h, &coord, TABLES);
    let schemas: Vec<TableSchema> = (0..TABLES).map(|t| schema_n(t, false)).collect();

    let start = Instant::now();
    let snap_lsn = Snapshotter::new(coord.clone())
        .with_chunk_size(CHUNK)
        .with_concurrency(on_tasks(TABLES))
        .run_concurrently(Arc::new(SlowSource(h.db.clone())), &schemas, &mut pipeline)
        .await
        .unwrap();
    let took = start.elapsed();

    // A table's round trips: its first read, then a chunk's upload with
    // the next read beside it.
    assert!(
        took <= LATENCY * (CHUNKS as u32 + 3),
        "{TABLES} tables of {CHUNKS} chunks took {took:?}, {} round trips",
        took.as_millis() / LATENCY.as_millis(),
    );
    for t in 0..TABLES {
        let staged = coord.read_log(&ident_n(t), 0, 1000).await.unwrap();
        assert_eq!(staged.len(), CHUNKS, "table {t}");
        assert!(snapshot_complete(&coord, t).await, "table {t}");
    }
    assert!(snap_lsn > Lsn::ZERO);
    assert_eq!(pipeline.flushed_lsn(), snap_lsn);
}

/// A table whose snapshot fails ends the snapshot once the tables beside
/// it finish, and no other table starts after it; the next run picks up
/// the rest, staging nothing twice.
#[tokio::test(start_paused = true)]
async fn a_failing_snapshot_table_ends_the_snapshot_once_the_others_finish() {
    const TABLES: usize = 3;
    const CHUNKS: usize = 3;
    const CHUNK: usize = 10;
    let h = Harness::boot(Stores {
        tables: TABLES,
        ..Stores::new(1024)
    })
    .await;
    fill_tables(&h, TABLES, CHUNKS * CHUNK);
    let coord = snapshot_coord();
    let schemas: Vec<TableSchema> = (0..TABLES).map(|t| schema_n(t, false)).collect();
    let source = Arc::new(SlowSource(h.db.clone()));
    let snapshotter = Snapshotter::new(coord.clone())
        .with_chunk_size(CHUNK)
        .with_concurrency(on_tasks(2));
    *h.blob.failing_puts.lock().unwrap() = Some("orders_1".into());

    let mut pipeline = snapshot_pipeline(&h, &coord, TABLES);
    let failed = snapshotter
        .run_concurrently(source.clone(), &schemas, &mut pipeline)
        .await;

    assert!(failed.is_err(), "the failing table's snapshot succeeded");
    assert!(snapshot_complete(&coord, 0).await, "the table beside it");
    assert!(!snapshot_complete(&coord, 1).await, "the failing table");
    let after = coord.read_log(&ident_n(2), 0, 1000).await.unwrap();
    assert!(after.is_empty(), "the table after it started");

    *h.blob.failing_puts.lock().unwrap() = None;
    let mut pipeline = snapshot_pipeline(&h, &coord, TABLES);
    snapshotter
        .run_concurrently(source, &schemas, &mut pipeline)
        .await
        .unwrap();
    for t in 0..TABLES {
        let staged = coord.read_log(&ident_n(t), 0, 1000).await.unwrap();
        assert_eq!(staged.len(), CHUNKS, "table {t}");
        assert!(snapshot_complete(&coord, t).await, "table {t}");
    }
}
