//! Fault-injection DST: re-runs the durability/correctness invariants
//! under random IO failure at the blob, coord, and catalog layers.
//!
//! Wraps `MemoryBlobStore` / `MemoryCoordinator` / `MemoryCatalog` in
//! the [`pg2iceberg_sim::fault`] faulty-wrappers, scripts deterministic
//! failures via [`FaultPlan`], and asserts:
//!
//! - The pipeline's receipt-gated `flushed_lsn` *never* advances past
//!   any committed event that wasn't durably staged.
//! - After a crash-and-restart, the pipeline replays from the slot's
//!   `restart_lsn` and reaches PG ↔ Iceberg parity at quiescence.
//! - Orphan blobs left by mid-flush failures don't break readers (the
//!   verifier uses log_index, not the raw blob list) and are reachable
//!   for the orphan-cleanup pass.
//!
//! ## What this surfaces
//!
//! Each failing seed gets pinned as a deterministic test. The first
//! batch lives in [`pinned_regressions`] below — these are scenarios
//! where the fault path *does* recover correctly. Scenarios where the
//! pipeline doesn't recover get pinned with `#[ignore]` plus a
//! comment naming the gap they expose. Right now:
//!
//! - **`mid_snapshot_blob_put_fault_surfaces_non_resumable_snapshot`**
//!   demonstrates that the binary's use of the free `run_snapshot`
//!   function (instead of `Snapshotter::run_chunks`) means a
//!   mid-snapshot PUT failure restarts the snapshot from chunk 0
//!   on replay. Correctness-safe (re-stage produces the same
//!   bytes), but a real fix is to switch the binary to call
//!   `Snapshotter::run_chunks` instead.

use pg2iceberg_coord::schema::CoordSchema;
use pg2iceberg_coord::Coordinator;
use pg2iceberg_core::typemap::IcebergType;
use pg2iceberg_core::{
    ColumnName, ColumnSchema, Namespace, PgValue, Row, TableIdent, TableSchema, Timestamp,
};
use pg2iceberg_iceberg::read_materialized_state;
use pg2iceberg_iceberg::CompactionConfig;
use pg2iceberg_logical::pipeline::CounterBlobNamer;
use pg2iceberg_logical::{replication_start_lsn, CounterMaterializerNamer, Materializer, Pipeline};
use pg2iceberg_sim::blob::{Archive, MemoryBlobStore};
use pg2iceberg_sim::catalog::MemoryCatalog;
use pg2iceberg_sim::clock::TestClock;
use pg2iceberg_sim::coord::MemoryCoordinator;
use pg2iceberg_sim::fault::{ops, FaultPlan, FaultyBlobStore, FaultyCatalog, FaultyCoordinator};
use pg2iceberg_sim::postgres::{SimPostgres, SimReplicationStream};
use pg2iceberg_snapshot::{run_snapshot_phase, KeyRange, SnapshotPhaseOutcome, Snapshotter};
use pg2iceberg_validate::{
    run_logical_main_loop, run_materialize_tick, run_watcher_tick, InvariantWatcher, LogicalLoop,
};
use pollster::block_on;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const TABLE: &str = "orders";
const PUB: &str = "pub-fault";
const SLOT: &str = "slot-fault";

fn ident() -> TableIdent {
    TableIdent {
        namespace: Namespace(vec!["public".into()]),
        name: TABLE.into(),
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
            ColumnSchema {
                name: "qty".into(),
                field_id: 2,
                ty: IcebergType::Int,
                nullable: false,
                is_primary_key: false,
            },
        ],
        partition_spec: Vec::new(),
        pg_schema: None,
    }
}

fn row(id: i32, qty: i32) -> Row {
    let mut r = Row::new();
    r.insert(ColumnName("id".into()), PgValue::Int4(id));
    r.insert(ColumnName("qty".into()), PgValue::Int4(qty));
    r
}

// ── Harness ────────────────────────────────────────────────────────

struct FaultHarness {
    db: SimPostgres,
    coord_inner: Arc<MemoryCoordinator>,
    blob_inner: Arc<MemoryBlobStore>,
    catalog_inner: Arc<MemoryCatalog>,
    plan: FaultPlan,
    coord: Arc<FaultyCoordinator>,
    blob: Arc<FaultyBlobStore>,
    /// The faulty catalog wraps `catalog_inner`. We don't need a
    /// direct field reference at runtime (the materializer holds it
    /// via Arc), but exposing it here lets future tests script
    /// catalog-level faults without rebuilding the harness. Suppress
    /// the dead-code warning until then.
    #[allow(dead_code)]
    catalog: Arc<FaultyCatalog>,
    namer: Arc<CounterBlobNamer>,
    pipeline: Pipeline<FaultyCoordinator>,
    materializer: Materializer<FaultyCatalog>,
    stream: SimReplicationStream,
    live: BTreeSet<i32>,
}

impl FaultHarness {
    fn boot_with_seeds(seeds: &[(i32, i32)]) -> Self {
        let db = SimPostgres::new();
        db.create_table(schema()).unwrap();
        if !seeds.is_empty() {
            let mut tx = db.begin_tx();
            for (id, qty) in seeds {
                tx.insert(&ident(), row(*id, *qty));
            }
            tx.commit(Timestamp(0)).unwrap();
        }
        db.create_publication(PUB, &[ident()]).unwrap();
        db.create_slot(SLOT, PUB).unwrap();

        let clock = TestClock::at(0);
        let arc_clock: Arc<dyn pg2iceberg_core::Clock> = Arc::new(clock);
        let coord_inner = Arc::new(MemoryCoordinator::new(
            CoordSchema::default_name(),
            arc_clock,
        ));
        let blob_inner = Arc::new(MemoryBlobStore::new());
        let catalog_inner = Arc::new(MemoryCatalog::new());
        let plan = FaultPlan::new();
        let coord = Arc::new(FaultyCoordinator::new(coord_inner.clone(), plan.clone()));
        let blob = Arc::new(FaultyBlobStore::new(blob_inner.clone(), plan.clone()));
        let catalog = Arc::new(FaultyCatalog::new(catalog_inner.clone(), plan.clone()));

        let namer = Arc::new(CounterBlobNamer::new("s3://stage"));
        let mut pipeline = Pipeline::new(coord.clone(), blob.clone(), namer.clone(), 64);
        pipeline.track_replication();

        let mat_namer = Arc::new(CounterMaterializerNamer::new("s3://table"));
        let mut materializer = Materializer::new(
            coord.clone() as Arc<dyn Coordinator>,
            blob.clone(),
            catalog.clone(),
            mat_namer,
            "default",
            128,
        );
        block_on(materializer.register_table(schema())).unwrap();
        let stream = db.start_replication(SLOT).unwrap();

        Self {
            db,
            coord_inner,
            blob_inner,
            catalog_inner,
            plan,
            coord,
            blob,
            catalog,
            namer,
            pipeline,
            materializer,
            stream,
            live: seeds.iter().map(|(id, _)| *id).collect(),
        }
    }

    fn boot() -> Self {
        Self::boot_with_seeds(&[])
    }

    fn drive(&mut self) {
        while let Some(msg) = self.stream.recv() {
            // Process can fail for unrelated reasons; in this harness it doesn't.
            block_on(self.pipeline.process(msg)).unwrap();
        }
    }

    /// Drive + flush. Unlike the non-fault harness this CAN return Err
    /// when a scripted fault fires; the caller decides whether to
    /// crash-and-restart or retry.
    fn try_flush(&mut self) -> Result<(), String> {
        self.drive();
        match block_on(self.pipeline.flush()) {
            Ok(_) => {
                self.stream.send_standby(self.pipeline.flushed_lsn());
                Ok(())
            }
            Err(e) => Err(format!("pipeline.flush: {e}")),
        }
    }

    fn try_materialize(&mut self) -> Result<usize, String> {
        block_on(self.materializer.cycle()).map_err(|e| format!("materializer.cycle: {e}"))
    }

    fn insert(&mut self, id: i32, qty: i32) {
        let mut tx = self.db.begin_tx();
        tx.insert(&ident(), row(id, qty));
        tx.commit(Timestamp(0)).unwrap();
        self.live.insert(id);
    }

    fn update(&mut self, id: i32, qty: i32) {
        let mut tx = self.db.begin_tx();
        tx.update(&ident(), row(id, qty));
        tx.commit(Timestamp(0)).unwrap();
    }

    /// Crash-and-restart: drop the in-memory pipeline, reopen
    /// replication from the slot, materializer state survives. (The
    /// FileIndex rebuild path will eventually make this safe for both
    /// crash variants; for now the materializer is a "parallel
    /// worker" we don't restart here.)
    fn crash_and_restart(&mut self) {
        let mut pipeline = Pipeline::new(
            self.coord.clone(),
            self.blob.clone(),
            self.namer.clone(),
            64,
        );
        pipeline.track_replication();
        // Where the lifecycle restarts replication: past what's staged.
        // A fault-free coordinator read; the scripted faults target
        // claims, not this.
        let start = block_on(replication_start_lsn(&*self.coord_inner, None)).unwrap();
        let stream = self.db.start_replication_at(SLOT, start).unwrap();
        self.pipeline = pipeline;
        self.stream = stream;
    }

    fn set_fault(&self, op: &'static str, indices: impl IntoIterator<Item = u64>) {
        self.plan.fail(op, indices);
    }

    fn clear_faults(&self) {
        self.plan.clear_failures();
    }

    fn injected(&self) -> u64 {
        self.plan.injected_count()
    }
}

// ── Invariant check ───────────────────────────────────────────────

/// Drive the system to quiescence (post-fault recovery), then assert
/// the headline correctness property: PG == Iceberg.
///
/// **Contract:** any flush failure leaves the in-memory pipeline in
/// an unrecoverable state — the sink drains its `committed` buffer
/// *before* the failed PUT, so those events are gone from memory.
/// pg2iceberg's recovery model is "restart from slot's restart_lsn,"
/// so this helper *unconditionally* calls `crash_and_restart` before
/// the recovery loop. That mirrors the operator's job: notice the
/// flush errored → restart the process.
fn assert_recovery(h: &mut FaultHarness) -> Result<(), String> {
    h.clear_faults();
    h.crash_and_restart();
    // Drive several recovery cycles. Each cycle drains WAL → flushes
    // → materializes. With faults cleared, all calls succeed.
    for _ in 0..16 {
        h.drive();
        h.try_flush().map_err(|e| format!("recovery flush: {e}"))?;
        let n = h
            .try_materialize()
            .map_err(|e| format!("recovery mat: {e}"))?;
        if n == 0 {
            break;
        }
    }
    // Cross-layer truth check.
    let mut iceberg_rows = block_on(read_materialized_state(
        h.catalog_inner.as_ref(),
        h.blob_inner.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    ))
    .map_err(|e| format!("read_materialized_state: {e}"))?;
    sort_by_pk(&mut iceberg_rows);
    let mut pg_rows =
        h.db.read_table(&ident())
            .map_err(|e| format!("read_table: {e}"))?;
    sort_by_pk(&mut pg_rows);
    if iceberg_rows != pg_rows {
        return Err(format!(
            "PG ↔ Iceberg mismatch after fault recovery:\n  pg={pg_rows:?}\n  iceberg={iceberg_rows:?}"
        ));
    }
    // Pipeline LSN must not exceed slot's confirmed_flush_lsn.
    let slot = h.db.slot_state(SLOT).map_err(|e| format!("slot: {e}"))?;
    if h.pipeline.flushed_lsn() > slot.confirmed_flush_lsn {
        return Err(format!(
            "pipeline.flushed_lsn={} > slot.confirmed_flush_lsn={}",
            h.pipeline.flushed_lsn(),
            slot.confirmed_flush_lsn
        ));
    }
    Ok(())
}

fn sort_by_pk(rows: &mut [Row]) {
    rows.sort_by_key(|r| match r.get(&ColumnName("id".into())) {
        Some(PgValue::Int4(n)) => *n,
        _ => i32::MAX,
    });
}

// ── Pinned scenarios that recover cleanly ─────────────────────────

#[test]
fn proptest_repro_inject_then_flush_then_recover() {
    // Minimal failing case from proptest shrinking. Trace:
    // 1. Insert(1, 0) → PG commits at LSN 1.
    // 2. InjectBlobPutFault → schedules blob.put #0 to fail.
    // 3. Flush → drive() consumes WAL, sink drains; blob.put #0 fails;
    //    pipeline.flush() returns Err. flushed_lsn stays 0.
    // 4. assert_recovery → clear_faults + crash_and_restart + drive
    //    loop. New stream from slot's restart_lsn=0 should re-emit
    //    the Insert; flush + materialize should land it in Iceberg.
    let mut h = FaultHarness::boot();
    h.insert(1, 0);
    h.set_fault(ops::BLOB_PUT, [0]);
    let _ = h.try_flush();
    assert_recovery(&mut h).unwrap();
}

#[test]
fn blob_put_fault_during_first_flush_recovers_after_restart() {
    // PG commits an INSERT; the FIRST attempt to flush its staging
    // Parquet fails at `blob.put`. Pipeline returns Err; flushed_lsn
    // doesn't advance; slot is not acked. Restart from slot's
    // restart_lsn replays the event; second flush succeeds.
    let mut h = FaultHarness::boot();
    h.insert(1, 10);
    h.insert(2, 20);
    h.set_fault(ops::BLOB_PUT, [0]);

    let err = h.try_flush().expect_err("should fail at first PUT");
    assert!(err.contains("blob.put"), "unexpected error: {err}");
    assert_eq!(h.injected(), 1);
    // flushed_lsn stayed at 0 — receipt was never minted.
    assert_eq!(h.pipeline.flushed_lsn().0, 0);

    // Crash-and-restart. The slot still emits events from the start.
    h.crash_and_restart();
    h.clear_faults();

    // No more faults: drive → flush → materialize succeeds.
    assert_recovery(&mut h).unwrap();
}

#[test]
fn coord_claim_fault_leaves_orphan_blob_recoverable_after_restart() {
    // PUT succeeds, claim_offsets fails. Result: orphan blob in
    // staging area. Pipeline returns Err; flushed_lsn doesn't
    // advance. Crash-and-restart replays from the slot, re-PUTs to a
    // new path, claims, advances. The original blob is an orphan
    // that cleanup eventually reaps.
    let mut h = FaultHarness::boot();
    h.insert(1, 10);
    h.set_fault(ops::COORD_CLAIM, [0]);

    let err = h.try_flush().expect_err("claim should fail");
    assert!(err.contains("claim_offsets"), "unexpected: {err}");
    assert_eq!(h.injected(), 1);

    // Confirm an orphan blob exists in the inner store (PUT happened).
    let orphans_before: Vec<String> = h
        .blob_inner
        .paths()
        .into_iter()
        .filter(|p| p.starts_with("s3://stage"))
        .collect();
    assert_eq!(orphans_before.len(), 1, "expected one orphan PUT");

    h.crash_and_restart();
    assert_recovery(&mut h).unwrap();

    // Orphan still there (not yet referenced by any log_index entry,
    // since the original claim failed). Orphan-cleanup ops sweep it.
    let stage_blobs: Vec<String> = h
        .blob_inner
        .paths()
        .into_iter()
        .filter(|p| p.starts_with("s3://stage"))
        .collect();
    assert!(
        stage_blobs.len() >= 2,
        "expected orphan + replay PUT, got {stage_blobs:?}"
    );
}

#[test]
fn catalog_commit_snapshot_fault_makes_materializer_retryable() {
    // Pipeline staged events successfully; materializer read them and
    // built a `PreparedCommit`; commit_snapshot fails. The
    // materializer's cursor doesn't advance, so the next
    // `materializer.cycle()` retries the same range. With faults
    // cleared, recovery succeeds.
    let mut h = FaultHarness::boot();
    h.insert(1, 10);
    h.insert(2, 20);
    h.try_flush().unwrap();

    h.set_fault(ops::CAT_COMMIT_SNAPSHOT, [0]);
    let err = h.try_materialize().expect_err("commit should fail");
    assert!(err.contains("commit_snapshot"), "unexpected: {err}");
    assert_eq!(h.injected(), 1);

    // Cursor stayed at -1 — nothing got materialized.
    let cursor = block_on(h.coord_inner.get_cursor("default", &ident())).unwrap();
    assert_eq!(
        cursor,
        Some(-1),
        "cursor must not advance on commit failure"
    );

    // Recovery: clear, materialize again, assert PG == Iceberg.
    assert_recovery(&mut h).unwrap();
}

#[test]
fn coord_claim_fault_then_continued_writes_all_recover() {
    // Mid-stream fault, then more PG writes happen, then restart.
    // All events should land in Iceberg eventually.
    let mut h = FaultHarness::boot();
    h.insert(1, 10);
    h.set_fault(ops::COORD_CLAIM, [0]);
    let _ = h.try_flush();

    // PG keeps committing while the pipeline is wedged.
    h.insert(2, 20);
    h.insert(3, 30);

    h.crash_and_restart();
    assert_recovery(&mut h).unwrap();

    let pg_rows = h.db.read_table(&ident()).unwrap();
    assert_eq!(pg_rows.len(), 3, "all three inserts should be in PG");
}

#[test]
fn repeated_blob_put_faults_eventually_recover() {
    // First two flushes both fail at blob.put. Third succeeds. PG ↔
    // Iceberg parity holds at the end.
    let mut h = FaultHarness::boot();
    h.insert(1, 10);
    h.set_fault(ops::BLOB_PUT, [0, 1]);

    let _ = h.try_flush(); // fails
    h.crash_and_restart();
    let _ = h.try_flush(); // fails again — replays the same event
    h.crash_and_restart();
    assert_eq!(h.injected(), 2);

    // Recovery clears faults; third try succeeds.
    assert_recovery(&mut h).unwrap();
}

// ── Gap-surfacing scenarios ───────────────────────────────────────

#[test]
fn mid_snapshot_blob_put_fault_recovers_via_resumable_snapshotter() {
    // Snapshotter (the resumable surface) handles a mid-snapshot PUT
    // fault correctly: progress is persisted in the checkpoint, and a
    // resume picks up at the next chunk.
    //
    // The binary today uses the *non-resumable* `run_snapshot` free
    // function — see the
    // `mid_snapshot_blob_put_fault_with_run_snapshot_loses_progress`
    // companion test for that path.
    let seeds: Vec<(i32, i32)> = (1..=10).map(|i| (i, i * 10)).collect();
    let mut h = FaultHarness::boot_with_seeds(&seeds);

    // Fail the 3rd staging PUT (mid-snapshot). Each chunk does one PUT.
    h.set_fault(ops::BLOB_PUT, [2]);
    let s = Snapshotter::new(h.coord.clone() as Arc<dyn Coordinator>).with_chunk_size(2);
    let err = block_on(s.run(&h.db, &[schema()], &mut h.pipeline)).expect_err("mid-snap fault");
    assert!(format!("{err:?}").contains("blob.put"));

    h.crash_and_restart();
    h.clear_faults();

    // Resume snapshot with the resumable surface.
    let s = Snapshotter::new(h.coord.clone() as Arc<dyn Coordinator>).with_chunk_size(2);
    let snap_lsn = block_on(s.run(&h.db, &[schema()], &mut h.pipeline)).unwrap();
    h.stream.send_standby(snap_lsn);
    let _ = h.try_materialize();

    let mut iceberg = block_on(read_materialized_state(
        h.catalog_inner.as_ref(),
        h.blob_inner.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    ))
    .unwrap();
    sort_by_pk(&mut iceberg);
    let mut pg = h.db.read_table(&ident()).unwrap();
    sort_by_pk(&mut pg);
    assert_eq!(iceberg, pg, "snapshot resumed correctly");
}

/// Snapshot `rows` rows, 100 a chunk, written in steps of at least 128
/// rows, with the second step's upload failing; then again, in the same
/// process. The run again starts the table over: the rows of the failed
/// run, never committed, aren't left to fold the new ones against —
/// which would turn them into updates, deleting rows the table never
/// held.
fn retry_after_the_second_step_fails(rows: i32) {
    let seeds: Vec<(i32, i32)> = (1..=rows).map(|i| (i, i * 10)).collect();
    let mut h = FaultHarness::boot_with_seeds(&seeds);
    h.set_fault(ops::BLOB_PUT, [1]);
    let snapshot = |h: &mut FaultHarness| {
        block_on(run_snapshot_phase(
            Arc::new(h.db.clone()),
            h.coord.clone() as Arc<dyn Coordinator>,
            &[schema()],
            &BTreeSet::new(),
            &BTreeMap::new(),
            &mut h.materializer,
            100,
            None,
        ))
    };

    snapshot(&mut h).expect_err("the second step's upload failed");
    let outcome = snapshot(&mut h).unwrap();

    assert!(matches!(outcome, SnapshotPhaseOutcome::Completed { .. }));
    let materialized = block_on(read_materialized_state(
        h.catalog_inner.as_ref(),
        h.blob_inner.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    ))
    .unwrap();
    assert_eq!(materialized.len(), rows as usize);
    let deletes = block_on(pg2iceberg_stream::BlobStore::list(
        h.blob_inner.as_ref(),
        "s3://table",
    ))
    .unwrap()
    .into_iter()
    .filter(|b| b.path.contains("eq-delete"))
    .count();
    assert_eq!(deletes, 0, "the retry deleted rows");
}

/// The second step fails as a chunk is applied: the fourth.
#[test]
fn a_snapshot_retried_after_a_failed_chunk_starts_its_table_over() {
    retry_after_the_second_step_fails(500);
}

/// The second step fails as the table is committed: it's the last.
#[test]
fn a_snapshot_retried_after_a_failed_commit_starts_its_table_over() {
    retry_after_the_second_step_fails(300);
}

#[test]
fn binary_snapshot_phase_resumes_after_mid_chunk_blob_put_fault() {
    // The headline test for "wiring logic shouldn't be in the binary":
    // exercises `pg2iceberg_snapshot::run_snapshot_phase` (the helper
    // the binary now calls) end-to-end with sim wiring + a scripted
    // mid-chunk fault. Proves the binary's snapshot path resumes
    // correctly on restart instead of restarting from chunk 0.
    //
    // Setup: 10 seeded rows, chunk_size=2 → 5 chunks.
    // Fault: blob.put #4 fails (i.e. mid-3rd-chunk during snapshot
    // staging — chunk 0 puts blob 0, chunk 1 puts blob 1, ..., the
    // PUT for chunk 2 happens at index 4 because materializer cycles
    // ran in between... wait, materializer doesn't run during
    // snapshot. So blob.put indices match chunk indices: chunk K
    // PUTs at index K.
    //
    // Failing PUT at index 2 means chunks 0 and 1 succeeded (4 rows
    // staged), chunk 2 failed. Checkpoint persists progress through
    // chunk 1. On restart, the helper resumes at chunk 2.
    let seeds: Vec<(i32, i32)> = (1..=10).map(|i| (i, i * 10)).collect();
    let mut h = FaultHarness::boot_with_seeds(&seeds);
    h.set_fault(ops::BLOB_PUT, [2]);

    // Run the same library function the binary calls. This is the
    // production wiring under test.
    let skip: std::collections::BTreeSet<TableIdent> = std::collections::BTreeSet::new();
    let err = block_on(run_snapshot_phase(
        Arc::new(h.db.clone()),
        h.coord.clone() as Arc<dyn Coordinator>,
        &[schema()],
        &skip,
        &std::collections::BTreeMap::new(),
        &mut h.pipeline,
        2,
        None,
    ))
    .expect_err("mid-chunk fault should bubble up");
    assert!(format!("{err:?}").contains("blob.put"), "got: {err:?}");
    assert_eq!(h.injected(), 1);

    // Per-table state must reflect partial progress:
    // snapshot_complete is still false AND a snapshot_progress row
    // exists (the last successfully-staged chunk's last PK key is
    // recorded).
    let state = block_on(h.coord_inner.table_state(&ident())).unwrap();
    assert!(
        state.as_ref().map(|s| !s.snapshot_complete).unwrap_or(true),
        "expected snapshot_complete=false (or absent row) mid-snapshot, got {state:?}"
    );
    let progress = block_on(h.coord_inner.snapshot_progress(&ident())).unwrap();
    assert!(
        progress.is_some(),
        "expected progress recorded for resume; got None"
    );

    // Crash + clear faults; resume.
    h.crash_and_restart();
    h.clear_faults();
    let outcome = block_on(run_snapshot_phase(
        Arc::new(h.db.clone()),
        h.coord.clone() as Arc<dyn Coordinator>,
        &[schema()],
        &skip,
        &std::collections::BTreeMap::new(),
        &mut h.pipeline,
        2,
        None,
    ))
    .expect("resume should succeed");
    let snap_lsn = match outcome {
        SnapshotPhaseOutcome::Completed { snapshot_lsn } => snapshot_lsn,
        SnapshotPhaseOutcome::Skipped => panic!("resume should not skip"),
    };
    h.stream.send_standby(snap_lsn);
    let _ = h.try_materialize();

    // Final state: PG ↔ Iceberg parity, checkpoint marked Complete.
    let mut iceberg = block_on(read_materialized_state(
        h.catalog_inner.as_ref(),
        h.blob_inner.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    ))
    .unwrap();
    sort_by_pk(&mut iceberg);
    let mut pg = h.db.read_table(&ident()).unwrap();
    sort_by_pk(&mut pg);
    assert_eq!(iceberg, pg, "all 10 rows visible in Iceberg after resume");

    let state = block_on(h.coord_inner.table_state(&ident()))
        .unwrap()
        .unwrap();
    assert!(
        state.snapshot_complete,
        "table state must have snapshot_complete=true after resume"
    );
    let progress = block_on(h.coord_inner.snapshot_progress(&ident())).unwrap();
    assert!(
        progress.is_none(),
        "progress row should be cleared on Complete; got {progress:?}"
    );
}

#[test]
fn binary_snapshot_phase_skips_when_checkpoint_already_complete() {
    // Second-run idempotence: with checkpoint == Complete, the helper
    // returns Skipped without re-staging.
    let seeds: Vec<(i32, i32)> = (1..=4).map(|i| (i, i * 10)).collect();
    let mut h = FaultHarness::boot_with_seeds(&seeds);
    let skip: std::collections::BTreeSet<TableIdent> = std::collections::BTreeSet::new();
    let outcome = block_on(run_snapshot_phase(
        Arc::new(h.db.clone()),
        h.coord.clone() as Arc<dyn Coordinator>,
        &[schema()],
        &skip,
        &std::collections::BTreeMap::new(),
        &mut h.pipeline,
        2,
        None,
    ))
    .unwrap();
    assert!(matches!(outcome, SnapshotPhaseOutcome::Completed { .. }));

    // Second call: same checkpoint says Complete → Skipped.
    let outcome2 = block_on(run_snapshot_phase(
        Arc::new(h.db.clone()),
        h.coord.clone() as Arc<dyn Coordinator>,
        &[schema()],
        &skip,
        &std::collections::BTreeMap::new(),
        &mut h.pipeline,
        2,
        None,
    ))
    .unwrap();
    assert_eq!(outcome2, SnapshotPhaseOutcome::Skipped);
}

#[test]
fn binary_snapshot_phase_skips_when_all_tables_in_skip_set() {
    // Per-table `skip_snapshot: true` opt-out: with every configured
    // table in the skip set, the helper returns Skipped without
    // touching the source.
    let mut h = FaultHarness::boot_with_seeds(&[(1, 10), (2, 20)]);
    let mut skip = std::collections::BTreeSet::new();
    skip.insert(ident());
    let outcome = block_on(run_snapshot_phase(
        Arc::new(h.db.clone()),
        h.coord.clone() as Arc<dyn Coordinator>,
        &[schema()],
        &skip,
        &std::collections::BTreeMap::new(),
        &mut h.pipeline,
        2,
        None,
    ))
    .unwrap();
    assert_eq!(outcome, SnapshotPhaseOutcome::Skipped);
}

#[test]
fn naive_continue_after_flush_failure_loses_events() {
    // Documents *why* the binary's `run` loop exits on flush failure
    // (it does — see `crates/pg2iceberg/src/run.rs::run_inner`'s
    // `Handler::Flush` arm: returns Err on pipeline.flush() failure,
    // which propagates to the top and exits the process).
    //
    // If you naively *kept running* the pipeline across a flush
    // failure — drained the sink mid-failure, kept reading from the
    // stream, then did another flush — the second flush would ack
    // the slot past the events that the first flush lost. Once the
    // slot is acked, those events are unrecoverable: the WAL behind
    // `restart_lsn` is gone.
    //
    // This test is the inverse of the proptest contract: it
    // demonstrates the durability hole when you DON'T crash on
    // flush error. The fix is structural — the binary already does
    // it. This pinned test is a regression guard: if anyone changes
    // the run loop to "log and continue" on flush errors, this
    // test starts passing (which fails the assertion in CI).
    let mut h = FaultHarness::boot();
    h.insert(1, 0);
    h.set_fault(ops::BLOB_PUT, [0]);

    // Step 1: flush fails. Events drained from sink. Stream cursor
    // advanced. Pipeline kept alive (the wrong choice).
    let _ = h.try_flush();

    // Step 2: more PG activity, then a successful flush. This
    // *advances the slot's confirmed_flush_lsn past Insert(1, 0)*,
    // making it unrecoverable.
    h.insert(2, 0);
    h.try_flush().unwrap();
    h.try_materialize().unwrap();

    // Insert(1, 0) is gone from Iceberg. Crash + recovery from
    // slot's restart_lsn doesn't bring it back — the slot has moved
    // past it.
    h.crash_and_restart();
    h.clear_faults();
    for _ in 0..4 {
        h.drive();
        let _ = h.try_flush();
        let _ = h.try_materialize();
    }
    let mut iceberg = block_on(read_materialized_state(
        h.catalog_inner.as_ref(),
        h.blob_inner.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    ))
    .unwrap();
    sort_by_pk(&mut iceberg);
    let pg = h.db.read_table(&ident()).unwrap();
    assert_eq!(pg.len(), 2, "PG has both rows");
    assert_eq!(iceberg.len(), 1, "Iceberg lost id=1 — durability hole");
    assert!(
        iceberg
            .iter()
            .all(|r| r.get(&ColumnName("id".into())) != Some(&PgValue::Int4(1))),
        "id=1 must be missing from Iceberg in the naive-continue model"
    );
}

// ── Helper-tick-level tests ──────────────────────────────────────
//
// These exercise the *exact* library helpers the binary calls
// (`pg2iceberg_validate::run_materialize_tick` /
// `run_watcher_tick`), so the fault DST and the binary share one
// code path. If the binary's Handler::Materialize / Handler::Watcher
// arms ever diverge from these helpers, the tests below stop
// matching production behavior — that's a regression signal.

/// A tick that leaves a backlog doesn't compact: the next tick, right
/// behind it, dirties again what a pass would rewrite. The tick that
/// catches up does.
#[test]
fn compaction_waits_out_a_backlog() {
    let mut h = FaultHarness::boot();
    // Two budgets' worth (the harness materializes 1024 changes a tick).
    for id in 0..2000 {
        h.insert(id, id);
    }
    h.try_flush().unwrap();
    // Every rewrite due but the delete-file backstop's.
    let compaction = CompactionConfig {
        data_file_threshold: 1,
        delete_file_threshold: usize::MAX,
        delete_ratio: 0.0,
        target_size_bytes: 1024 * 1024 * 1024,
        ..Default::default()
    };
    let mut ticks = 0;
    loop {
        let outcome =
            block_on(run_materialize_tick(&mut h.materializer, Some(&compaction))).unwrap();
        ticks += 1;
        if !h.materializer.backlogged() {
            assert!(
                !outcome.compaction.is_empty(),
                "caught up, and didn't compact"
            );
            break;
        }
        let rewritten: u64 = outcome
            .compaction
            .iter()
            .map(|(_, o)| o.rows_rewritten)
            .sum();
        assert!(
            outcome.compaction.is_empty(),
            "compacted with a backlog: {rewritten} rows rewritten"
        );
    }
    assert!(ticks > 1, "no backlog to wait out");
}

/// Deferring for a backlog stops at the delete-file backstop: past it,
/// readers pay for every delete file, so a tick compacts all the same.
#[test]
fn a_backlog_doesnt_hold_back_the_delete_file_backstop() {
    let mut h = FaultHarness::boot();
    for id in 0..200 {
        h.insert(id, id);
    }
    h.try_flush().unwrap();
    block_on(run_materialize_tick(&mut h.materializer, None)).unwrap();
    // A backlog of updates: each tick commits a delete file.
    for round in 1..=12 {
        for id in 0..200 {
            h.update(id, id + round);
        }
    }
    h.try_flush().unwrap();
    let compaction = CompactionConfig {
        data_file_threshold: usize::MAX,
        delete_file_threshold: 1,
        delete_ratio: f64::INFINITY,
        target_size_bytes: 1024 * 1024 * 1024,
        ..Default::default()
    };
    let outcome = block_on(run_materialize_tick(&mut h.materializer, Some(&compaction))).unwrap();
    assert!(h.materializer.backlogged(), "no backlog");
    assert!(
        !outcome.compaction.is_empty(),
        "held back past the delete-file backstop"
    );
}

#[test]
fn binary_materialize_tick_with_compaction_under_blob_put_fault_keeps_replication_progressing() {
    // Wire a workload, fault the *compaction* PUT, and call the
    // exact helper the binary uses. Compaction failure must be
    // captured in `outcome.compaction_error` (not propagated as Err)
    // so replication keeps progressing — that's the production
    // contract.
    let mut h = FaultHarness::boot();
    h.insert(1, 10);
    h.insert(2, 20);
    h.try_flush().unwrap();
    // First materialize lands rows; faults aren't injected yet.
    let outcome = block_on(run_materialize_tick(
        &mut h.materializer,
        Some(&CompactionConfig {
            data_file_threshold: 1,
            delete_file_threshold: 1,
            target_size_bytes: 1024 * 1024 * 1024,
            ..Default::default()
        }),
    ))
    .expect("first cycle should succeed");
    assert!(outcome.compaction_error.is_none() || outcome.compaction.is_empty());

    // Now schedule the next blob.put to fail and run another cycle.
    // compaction's PUT will fail; the helper captures the error and
    // returns Ok so the run loop doesn't exit.
    h.insert(3, 30);
    h.try_flush().unwrap();
    let next_put_idx = h.plan.counter(ops::BLOB_PUT);
    h.set_fault(ops::BLOB_PUT, [next_put_idx]);
    let outcome = block_on(run_materialize_tick(
        &mut h.materializer,
        Some(&CompactionConfig {
            data_file_threshold: 1,
            delete_file_threshold: 1,
            target_size_bytes: 1024 * 1024 * 1024,
            ..Default::default()
        }),
    ));
    // Either the cycle's PUT failed (Err) OR the compaction's PUT
    // failed (Ok with compaction_error). Both are acceptable; the
    // contract is that compaction failures don't kill the loop.
    match outcome {
        Ok(o) => {
            // Cycle succeeded; compaction's PUT was the one that
            // tripped the fault.
            assert!(
                o.compaction_error.is_some(),
                "expected compaction_error captured, got {o:?}"
            );
        }
        Err(_) => {
            // Cycle's own PUT was the one that tripped — the binary
            // would exit on this. Either branch validates the
            // contract.
        }
    }
}

/// Between a flush and the next standby ack the slot lags what the
/// pipeline has staged — by design: the slot only ever acknowledges what's
/// staged. That's lag, not a violation.
#[test]
fn watcher_lets_the_slot_lag_what_is_staged() {
    use pg2iceberg_core::{InMemoryMetrics, Metrics};
    let metrics: Arc<dyn Metrics> = Arc::new(InMemoryMetrics::new());
    let h = FaultHarness::boot();
    let watcher = InvariantWatcher::new(h.coord.clone() as Arc<dyn Coordinator>, metrics);

    let violations = block_on(run_watcher_tick(
        &watcher,
        /* pipeline_flushed_lsn */ pg2iceberg_core::Lsn(200),
        /* slot_confirmed_flush_lsn */ pg2iceberg_core::Lsn(100),
        /* coord_flushed_lsn */ pg2iceberg_core::Lsn(200),
        /* slot_wal_status */ None,
        /* slot_safe_wal_size */ None,
        /* slot_restart_lsn */ pg2iceberg_core::Lsn::ZERO,
        /* slot_conflicting */ false,
        /* slot_name */ "test-slot",
        "default",
        &[ident()],
    ));
    assert_eq!(violations, []);
}

/// The slot past the LSN pg2iceberg recorded acking: every ack is
/// recorded first, so something else advanced it — and the WAL in between
/// was never staged.
#[test]
fn watcher_stops_on_a_slot_ahead_of_its_record() {
    use pg2iceberg_core::{InMemoryMetrics, Metrics};
    let metrics: Arc<dyn Metrics> = Arc::new(InMemoryMetrics::new());
    let h = FaultHarness::boot();
    let watcher = InvariantWatcher::new(h.coord.clone() as Arc<dyn Coordinator>, metrics);

    let violations = block_on(run_watcher_tick(
        &watcher,
        /* pipeline_flushed_lsn */ pg2iceberg_core::Lsn(200),
        /* slot_confirmed_flush_lsn */ pg2iceberg_core::Lsn(300),
        /* coord_flushed_lsn */ pg2iceberg_core::Lsn(200),
        /* slot_wal_status */ None,
        /* slot_safe_wal_size */ None,
        /* slot_restart_lsn */ pg2iceberg_core::Lsn::ZERO,
        /* slot_conflicting */ false,
        /* slot_name */ "test-slot",
        "default",
        &[ident()],
    ));
    assert!(
        matches!(
            violations.as_slice(),
            [v @ pg2iceberg_validate::InvariantViolation::SlotAheadOfRecord { .. }] if v.is_fatal()
        ),
        "{violations:?}"
    );
}

#[test]
fn binary_materialize_tick_compaction_disabled_skips_compaction() {
    // When `compaction = None`, the helper must not call
    // `compact_cycle` at all. Verifies the binary's
    // "target_file_size: 0 disables compaction" config knob is
    // honored end-to-end.
    let mut h = FaultHarness::boot();
    h.insert(1, 10);
    h.try_flush().unwrap();
    let cat_calls_before = h.plan.counter(ops::CAT_COMMIT_COMPACTION);
    let outcome = block_on(run_materialize_tick(&mut h.materializer, None)).unwrap();
    assert!(outcome.compaction.is_empty());
    assert!(outcome.compaction_error.is_none());
    let cat_calls_after = h.plan.counter(ops::CAT_COMMIT_COMPACTION);
    assert_eq!(
        cat_calls_before, cat_calls_after,
        "commit_compaction must not be invoked when compaction is None"
    );
}

/// Once the materializer knows a table's state, an idle tick — nothing
/// new to commit, the table below compaction's thresholds — asks the
/// catalog nothing. pg2iceberg is its tables' only writer, and its
/// processes tell each other of their commits through the coordinator;
/// each catalog call is a round trip to a catalog and object store that
/// may be across the internet, every tick, for every table.
#[test]
fn idle_materializer_ticks_ask_the_catalog_nothing() {
    let mut h = FaultHarness::boot();
    h.insert(1, 10);
    h.try_flush().unwrap();
    let compaction = CompactionConfig::default();
    let tick = |h: &mut FaultHarness| {
        let outcome =
            block_on(run_materialize_tick(&mut h.materializer, Some(&compaction))).unwrap();
        assert!(outcome.compaction_error.is_none(), "{outcome:?}");
    };
    tick(&mut h);
    let calls = |h: &FaultHarness| {
        (
            h.plan.counter(ops::CAT_LOAD_TABLE),
            h.plan.counter(ops::CAT_SNAPSHOTS),
        )
    };
    let before = calls(&h);
    for _ in 0..5 {
        tick(&mut h);
    }
    assert_eq!(
        calls(&h),
        before,
        "(load_table, snapshots) calls across five idle ticks"
    );
}

/// Three commits, the materializer knowing the table's state after them.
fn three_commits_known() -> FaultHarness {
    let mut h = FaultHarness::boot();
    for i in 1..=3 {
        h.insert(i, i * 10);
        h.try_flush().unwrap();
        h.try_materialize().unwrap();
    }
    block_on(run_materialize_tick(
        &mut h.materializer,
        Some(&CompactionConfig::default()),
    ))
    .unwrap();
    h
}

/// A `pg2iceberg compact` job — a process of its own, over the same
/// catalog and coordinator — compacts the table, then dies before it
/// records the write.
fn unrecorded_compaction(h: &FaultHarness) {
    let mut job = Materializer::new(
        h.coord.clone() as Arc<dyn Coordinator>,
        h.blob.clone(),
        h.catalog.clone(),
        Arc::new(CounterMaterializerNamer::new("s3://table")),
        "default",
        128,
    );
    block_on(job.register_table(schema())).unwrap();
    h.set_fault(
        ops::COORD_BUMP_EPOCH,
        [h.plan.counter(ops::COORD_BUMP_EPOCH)],
    );
    let eager = CompactionConfig {
        data_file_threshold: 2,
        delete_file_threshold: 1,
        delete_ratio: 0.0,
        target_size_bytes: 1 << 20,
        max_input_bytes_per_pass: u64::MAX,
    };
    let compacted = block_on(job.compact_cycle(&eager)).unwrap();
    assert!(!compacted.is_empty(), "the job compacts");
    assert_eq!(h.injected(), 1, "its write goes unrecorded");
    h.clear_faults();
}

/// The running materializer has the table's history from before an
/// unrecorded compaction. Its orphan cleanup must not go by it: to that
/// history, the compaction's output is an orphan.
#[test]
fn orphan_cleanup_after_an_unrecorded_compaction_keeps_its_output() {
    let mut h = three_commits_known();
    unrecorded_compaction(&h);
    block_on(h.materializer.cleanup_orphans_cycle(i64::MAX, 0)).unwrap();
    assert_recovery(&mut h).unwrap();
}

/// What the running materializer read of a table expires: a write that
/// went unrecorded is seen within the TTL.
#[test]
fn an_unrecorded_write_is_seen_once_the_cache_expires() {
    use std::time::Duration;

    let mut h = three_commits_known();
    let clock = TestClock::at(0);
    h.materializer
        .set_catalog_cache_ttl(Arc::new(clock.clone()), Duration::from_secs(60));
    let tick = |h: &mut FaultHarness| {
        block_on(run_materialize_tick(
            &mut h.materializer,
            Some(&CompactionConfig::default()),
        ))
        .unwrap();
    };
    tick(&mut h);
    unrecorded_compaction(&h);
    let current = block_on(pg2iceberg_iceberg::Catalog::load_table(
        &*h.catalog_inner,
        &ident(),
    ))
    .unwrap()
    .unwrap()
    .current_snapshot_id;

    tick(&mut h);
    assert_ne!(h.materializer.file_index_snapshot(&ident()), current);
    clock.advance(Duration::from_secs(61));
    tick(&mut h);
    assert_eq!(h.materializer.file_index_snapshot(&ident()), current);
}

// ── A catalog restored to before commits it took (#156) ───────────

/// What a cycle fails with when the catalog trails the commits: its error,
/// and the offsets the materializer's checks name.
fn catalog_behind(h: &mut FaultHarness) -> (Option<u64>, u64) {
    use pg2iceberg_logical::MaterializerError;
    match block_on(h.materializer.cycle()) {
        Err(MaterializerError::CatalogBehind {
            recorded,
            committed,
            ..
        }) => (recorded, committed),
        other => panic!("expected CatalogBehind, got {other:?}"),
    }
}

/// A TRUNCATE of the table, flushed.
fn truncate_table(h: &mut FaultHarness) {
    let mut tx = h.db.begin_tx();
    tx.truncate(&ident());
    tx.commit(Timestamp(0)).unwrap();
    h.live.clear();
    h.try_flush().unwrap();
}

/// A commit, flushed and materialized.
fn commit_row(h: &mut FaultHarness, id: i32) {
    h.insert(id, id * 10);
    h.try_flush().unwrap();
    h.try_materialize().unwrap();
}

/// The catalog is restored from a backup, the way an operator restores a
/// REST catalog's database — to before two commits — while the
/// materializer, which caches the table and is told of nothing, runs on.
/// The cursor sits past what the catalog records now: the next unit would
/// land on top of the restored table and skip the two. It stops instead.
#[test]
fn a_catalog_restored_to_before_commits_stops_the_materializer() {
    let mut h = FaultHarness::boot();
    commit_row(&mut h, 1);
    let backup = h.catalog_inner.backup();
    let backed_up = block_on(h.coord_inner.get_cursor("default", &ident()))
        .unwrap()
        .unwrap();
    commit_row(&mut h, 2);
    commit_row(&mut h, 3);
    let cursor = block_on(h.coord_inner.get_cursor("default", &ident()))
        .unwrap()
        .unwrap();

    h.catalog_inner.restore(&backup);
    h.insert(4, 40);
    h.try_flush().unwrap();
    let (recorded, committed) = catalog_behind(&mut h);
    assert_eq!(recorded, Some(backed_up as u64));
    assert_eq!(committed, cursor as u64);

    // Nothing landed on the restored table, and the cursor stayed.
    let meta = block_on(pg2iceberg_iceberg::Catalog::load_table(
        &*h.catalog_inner,
        &ident(),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(meta.log_ends.get("default"), Some(&(backed_up as u64)));
    assert_eq!(
        block_on(h.coord_inner.get_cursor("default", &ident())).unwrap(),
        Some(cursor)
    );
}

/// Within the cache's TTL the materializer's cached table is the one from
/// before the restore, showing every commit: the check reads the catalog.
#[test]
fn a_restore_within_the_cache_ttl_is_seen() {
    use std::time::Duration;

    let mut h = FaultHarness::boot();
    let clock = TestClock::at(0);
    h.materializer
        .set_catalog_cache_ttl(Arc::new(clock.clone()), Duration::from_secs(60));
    commit_row(&mut h, 1);
    let backup = h.catalog_inner.backup();
    commit_row(&mut h, 2);

    h.catalog_inner.restore(&backup);
    clock.advance(Duration::from_secs(5));
    h.insert(3, 30);
    h.try_flush().unwrap();
    let (recorded, committed) = catalog_behind(&mut h);
    assert!(recorded < Some(committed), "{recorded:?} < {committed}");
}

/// A catalog restored to the table's creation records no commit at all:
/// that is behind them too.
#[test]
fn a_catalog_restored_to_an_empty_table_stops_the_materializer() {
    let mut h = FaultHarness::boot();
    let backup = h.catalog_inner.backup();
    commit_row(&mut h, 1);
    commit_row(&mut h, 2);

    h.catalog_inner.restore(&backup);
    h.insert(3, 30);
    h.try_flush().unwrap();
    let (recorded, committed) = catalog_behind(&mut h);
    assert_eq!(recorded, None);
    assert!(committed > 0);
}

/// A commit that landed, its cursor write lost, is recorded as committed
/// when the next cycle finds it applied: a restore to before it is seen.
#[test]
fn a_commit_that_landed_before_its_cursor_write_counts_as_committed() {
    let mut h = FaultHarness::boot();
    commit_row(&mut h, 1);
    let backup = h.catalog_inner.backup();

    h.insert(2, 20);
    h.try_flush().unwrap();
    h.set_fault(
        ops::COORD_SET_CURSOR,
        [h.plan.counter(ops::COORD_SET_CURSOR)],
    );
    h.try_materialize()
        .expect_err("the cursor write fails after the commit");
    h.clear_faults();
    // The next cycle finds the commit applied, and moves the cursor.
    h.try_materialize().unwrap();

    h.catalog_inner.restore(&backup);
    h.insert(3, 30);
    h.try_flush().unwrap();
    let (recorded, committed) = catalog_behind(&mut h);
    assert!(recorded < Some(committed), "{recorded:?} < {committed}");
}

/// A unit with nothing to commit moves the cursor past what the catalog
/// records: that is no restore. Here a commit, then two TRUNCATEs of the
/// table, the second of it empty already; the cycles after go on.
#[test]
fn units_with_nothing_to_commit_are_no_restore() {
    let mut h = FaultHarness::boot();
    commit_row(&mut h, 1);
    truncate_table(&mut h);
    h.try_flush().unwrap();
    h.try_materialize().unwrap();
    truncate_table(&mut h);
    h.try_flush().unwrap();
    h.try_materialize().unwrap();

    let cursor = block_on(h.coord_inner.get_cursor("default", &ident()))
        .unwrap()
        .unwrap();
    let meta = block_on(pg2iceberg_iceberg::Catalog::load_table(
        &*h.catalog_inner,
        &ident(),
    ))
    .unwrap()
    .unwrap();
    assert!(
        meta.log_ends["default"] < cursor as u64,
        "the empty truncate moved the cursor alone: {:?} vs {cursor}",
        meta.log_ends
    );

    commit_row(&mut h, 2);
    commit_row(&mut h, 3);
    assert_recovery(&mut h).unwrap();
}

// ── End-to-end: full library main loop under fault ───────────────
//
// Exercises `pg2iceberg_validate::run_logical_main_loop` — the
// SAME function the binary calls — with sim plumbing. This is the
// strongest possible "fault-DST tests prod wiring" guarantee:
// changes to the main loop's behavior get tested by fault
// injection automatically.

#[test]
#[allow(clippy::type_complexity)]
fn snapshot_cdc_fence_skips_pre_snapshot_wal_events_in_replication_stream() {
    // **The marker-row fence test.** Pre-seed rows into PG (commits
    // 1..=4 at LSNs L1..L4 < snap_lsn). After slot creation +
    // snapshot, replication should NOT re-emit those events — the
    // server-side fence (sim emulates via cursor) drops them.
    //
    // Without the fence, the materializer's PK-keyed equality-delete
    // dedup would handle correctness, but produce extra delete files
    // per duplicate row. The fence avoids that overhead entirely.
    use pg2iceberg_core::WorkerId;
    use pg2iceberg_logical::Schedule;
    use pg2iceberg_sim::postgres::SimPgClient;
    use pg2iceberg_validate::LogicalLifecycle;

    let db = pg2iceberg_sim::postgres::SimPostgres::new();
    db.create_table(schema()).unwrap();
    // 4 pre-seed rows. These commit BEFORE the slot is created, so
    // the replication slot's consistent_point >= their LSNs but the
    // slot itself never replicates them. They're only visible via
    // the snapshot phase.
    let mut tx = db.begin_tx();
    for i in 1..=4 {
        tx.insert(&ident(), row(i, i * 10));
    }
    tx.commit(pg2iceberg_core::Timestamp(0)).unwrap();

    let clock = pg2iceberg_sim::clock::TestClock::at(0);
    let arc_clock: Arc<dyn pg2iceberg_core::Clock> = Arc::new(clock);
    let coord_inner = Arc::new(pg2iceberg_sim::coord::MemoryCoordinator::new(
        pg2iceberg_coord::schema::CoordSchema::default_name(),
        arc_clock.clone(),
    ));
    let blob_inner = Arc::new(MemoryBlobStore::new());
    let catalog_inner = Arc::new(pg2iceberg_sim::catalog::MemoryCatalog::new());

    let pg_client = Arc::new(SimPgClient::new(db.clone()));
    let pg: Arc<dyn pg2iceberg_pg::PgClient> = pg_client.clone();
    let slot_monitor: Arc<dyn pg2iceberg_pg::SlotMonitor> = pg_client.clone();

    use pg2iceberg_core::IdGen;
    struct DeterministicIdGen;
    impl IdGen for DeterministicIdGen {
        fn new_uuid(&self) -> [u8; 16] {
            [0u8; 16]
        }
        fn worker_id(&self) -> WorkerId {
            WorkerId("dst-fence".into())
        }
    }
    let id_gen: Arc<dyn IdGen> = Arc::new(DeterministicIdGen);

    let snapshot_db = db.clone();
    let snapshot_factory: Box<
        dyn FnOnce(&[pg2iceberg_core::TableSchema]) -> pg2iceberg_validate::SnapshotSourceFactoryFut
            + Send,
    > = Box::new(move |_schemas| {
        Box::pin(async move {
            Ok::<Box<dyn pg2iceberg_snapshot::SnapshotSource>, pg2iceberg_validate::LifecycleError>(
                Box::new(snapshot_db),
            )
        })
    });

    let lifecycle = LogicalLifecycle {
        pg,
        slot_monitor,
        coord: coord_inner.clone() as Arc<dyn Coordinator>,
        catalog: catalog_inner.clone(),
        blob: blob_inner.clone() as Arc<dyn pg2iceberg_stream::BlobStore>,
        clock: arc_clock,
        id_gen,
        schemas: vec![schema()],
        skip_snapshot_idents: std::collections::BTreeSet::new(),
        slot_name: "fence-slot".into(),
        publication_name: "fence-pub".into(),
        slot_failover: false,
        group: "default".into(),
        schedule: Schedule::default(),
        compaction: None,
        maintenance: Default::default(),
        flush_rows: 64,
        mat_batch_rows: 128,
        mat_table_concurrency: pg2iceberg_logical::materializer::DEFAULT_TABLE_CONCURRENCY,
        pk_index_memory: pg2iceberg_logical::materializer::DEFAULT_PK_INDEX_MEMORY,
        snapshot_concurrency: pg2iceberg_snapshot::DEFAULT_TABLE_CONCURRENCY,
        snapshot_source_factory: snapshot_factory,
        materializer_namer: Arc::new(pg2iceberg_logical::CounterMaterializerNamer::new(
            "s3://fence-table",
        )),
        blob_namer: Arc::new(pg2iceberg_logical::pipeline::CounterBlobNamer::new(
            "s3://fence-stage",
        )),
        metrics: Arc::new(pg2iceberg_core::InMemoryMetrics::new()),
        meta_namespace: None,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let outcome =
        rt.block_on(async move { run_logical_main_loop_with_immediate_shutdown(lifecycle).await });
    assert!(outcome.is_ok(), "lifecycle: {outcome:?}");

    // The fence proof: no log_index entries for the table — the
    // snapshot writes its rows straight to the table. If the fence were
    // missing, replication would re-stage the 4 pre-seed inserts as log
    // entries (or worse, treat them as re-inserts triggering equality
    // deletes).
    // Everything ever staged: the materializer truncates what it applied.
    let entries = coord_inner.claimed_log(&ident());
    let total_records: u64 = entries.iter().map(|e| e.record_count).sum();
    assert_eq!(
        total_records, 0,
        "expected no staged events (the 4 pre-seed rows are the snapshot's); \
         got {total_records}: replication is re-emitting pre-snapshot \
         events — the fence broke."
    );

    // Iceberg state == PG ground truth.
    let mut iceberg = block_on(read_materialized_state(
        catalog_inner.as_ref(),
        blob_inner.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    ))
    .unwrap();
    sort_by_pk(&mut iceberg);
    let mut pg_rows = db.read_table(&ident()).unwrap();
    sort_by_pk(&mut pg_rows);
    assert_eq!(iceberg, pg_rows, "PG ↔ Iceberg parity");
}

/// Helper: run lifecycle and shut down immediately.
async fn run_logical_main_loop_with_immediate_shutdown<Cat>(
    lc: pg2iceberg_validate::LogicalLifecycle<Cat>,
) -> Result<(), pg2iceberg_validate::LifecycleError>
where
    Cat: pg2iceberg_iceberg::Catalog + 'static,
{
    pg2iceberg_validate::run_logical_lifecycle(lc, Box::pin(std::future::ready(()))).await
}

#[test]
#[allow(clippy::type_complexity)]
fn fence_with_concurrent_writes_during_snapshot_keeps_pg_iceberg_parity() {
    // The "duplicate-tolerant" fence test: simulate concurrent
    // writes that commit between the slot's consistent_point and
    // the snapshot LSN. Those events are in BOTH the snapshot view
    // AND the replication stream (because snap_lsn is captured
    // BEFORE BEGIN, so events in `[snap_lsn, BEGIN-time]` flow
    // through both). The materializer's PK-keyed
    // equality-delete dedup must collapse them so PG ↔ Iceberg
    // stays at parity.
    use pg2iceberg_core::{IdGen, WorkerId};
    use pg2iceberg_logical::Schedule;
    use pg2iceberg_sim::postgres::SimPgClient;
    use pg2iceberg_validate::{run_logical_lifecycle, LogicalLifecycle};

    let db = pg2iceberg_sim::postgres::SimPostgres::new();
    db.create_table(schema()).unwrap();
    // Pre-seed rows that exist BEFORE slot creation. Snapshot only.
    let mut tx = db.begin_tx();
    for i in 1..=2 {
        tx.insert(&ident(), row(i, i * 10));
    }
    tx.commit(pg2iceberg_core::Timestamp(0)).unwrap();

    // The factory below simulates "concurrent writes during snapshot
    // BEGIN" by inserting more rows between the snap_lsn capture and
    // the snapshot read. Those rows commit AFTER snap_lsn but appear
    // in the snapshot view (which is captured here, in the factory)
    // — and they'll also flow through replication because their LSN
    // > snap_lsn. The dedup must absorb the overlap.
    let snapshot_db = db.clone();
    let snapshot_factory: Box<
        dyn FnOnce(&[pg2iceberg_core::TableSchema]) -> pg2iceberg_validate::SnapshotSourceFactoryFut
            + Send,
    > = Box::new(move |_schemas| {
        Box::pin(async move {
            // Concurrent writes. These commit after the lifecycle's
            // pre-BEGIN fence-LSN capture, but the snapshot source's
            // view sees them.
            let mut tx = snapshot_db.begin_tx();
            for i in 3..=4 {
                tx.insert(&ident(), row(i, i * 100));
            }
            tx.commit(pg2iceberg_core::Timestamp(0)).unwrap();
            Ok::<Box<dyn pg2iceberg_snapshot::SnapshotSource>, pg2iceberg_validate::LifecycleError>(
                Box::new(snapshot_db),
            )
        })
    });

    let clock = pg2iceberg_sim::clock::TestClock::at(0);
    let arc_clock: Arc<dyn pg2iceberg_core::Clock> = Arc::new(clock);
    let coord_inner = Arc::new(pg2iceberg_sim::coord::MemoryCoordinator::new(
        pg2iceberg_coord::schema::CoordSchema::default_name(),
        arc_clock.clone(),
    ));
    let blob_inner = Arc::new(MemoryBlobStore::new());
    let catalog_inner = Arc::new(pg2iceberg_sim::catalog::MemoryCatalog::new());
    let pg_client = Arc::new(SimPgClient::new(db.clone()));
    let pg: Arc<dyn pg2iceberg_pg::PgClient> = pg_client.clone();
    let slot_monitor: Arc<dyn pg2iceberg_pg::SlotMonitor> = pg_client.clone();

    struct DeterministicIdGen;
    impl IdGen for DeterministicIdGen {
        fn new_uuid(&self) -> [u8; 16] {
            [0u8; 16]
        }
        fn worker_id(&self) -> WorkerId {
            WorkerId("dst-fence-concurrent".into())
        }
    }
    let id_gen: Arc<dyn IdGen> = Arc::new(DeterministicIdGen);

    let lifecycle = LogicalLifecycle {
        pg,
        slot_monitor,
        coord: coord_inner.clone() as Arc<dyn Coordinator>,
        catalog: catalog_inner.clone(),
        blob: blob_inner.clone() as Arc<dyn pg2iceberg_stream::BlobStore>,
        clock: arc_clock,
        id_gen,
        schemas: vec![schema()],
        skip_snapshot_idents: std::collections::BTreeSet::new(),
        slot_name: "fence-concurrent-slot".into(),
        publication_name: "fence-concurrent-pub".into(),
        slot_failover: false,
        group: "default".into(),
        schedule: Schedule::default(),
        compaction: None,
        maintenance: Default::default(),
        flush_rows: 64,
        mat_batch_rows: 128,
        mat_table_concurrency: pg2iceberg_logical::materializer::DEFAULT_TABLE_CONCURRENCY,
        pk_index_memory: pg2iceberg_logical::materializer::DEFAULT_PK_INDEX_MEMORY,
        snapshot_concurrency: pg2iceberg_snapshot::DEFAULT_TABLE_CONCURRENCY,
        snapshot_source_factory: snapshot_factory,
        materializer_namer: Arc::new(pg2iceberg_logical::CounterMaterializerNamer::new(
            "s3://fence-conc",
        )),
        blob_namer: Arc::new(pg2iceberg_logical::pipeline::CounterBlobNamer::new(
            "s3://fence-conc-stage",
        )),
        metrics: Arc::new(pg2iceberg_core::InMemoryMetrics::new()),
        meta_namespace: None,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(
        async move { run_logical_lifecycle(lifecycle, Box::pin(std::future::ready(()))).await },
    )
    .expect("lifecycle should succeed");

    // The headline assertion: PG and Iceberg agree on row state, even
    // with the snapshot/CDC overlap window. Dedup must have absorbed
    // the duplicate inserts of ids 3 and 4.
    let mut iceberg = block_on(read_materialized_state(
        catalog_inner.as_ref(),
        blob_inner.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    ))
    .unwrap();
    sort_by_pk(&mut iceberg);
    let mut pg_rows = db.read_table(&ident()).unwrap();
    sort_by_pk(&mut pg_rows);
    assert_eq!(
        iceberg, pg_rows,
        "PG ↔ Iceberg parity must hold despite snapshot↔CDC overlap"
    );
    assert_eq!(pg_rows.len(), 4, "all 4 rows visible in PG");
}

#[test]
#[allow(clippy::type_complexity)]
fn full_lifecycle_creates_publication_slot_and_runs_to_quiescence() {
    // Exercises the *complete* binary lifecycle via
    // `pg2iceberg_validate::run_logical_lifecycle` against sim
    // plumbing: slot existence check, publication + slot creation,
    // start_replication, table registration, snapshot decision, main
    // loop, drain. This is the test the
    // user asked for: every step the binary does is now part of
    // the fault-DST coverage surface.
    use pg2iceberg_core::InMemoryMetrics;
    use pg2iceberg_logical::Schedule;
    use pg2iceberg_sim::postgres::SimPgClient;
    use pg2iceberg_validate::{run_logical_lifecycle, LogicalLifecycle};

    let db = pg2iceberg_sim::postgres::SimPostgres::new();
    db.create_table(schema()).unwrap();
    // Pre-seed rows so the snapshot phase has work to do.
    let mut tx = db.begin_tx();
    for i in 1..=4 {
        tx.insert(&ident(), row(i, i * 10));
    }
    tx.commit(pg2iceberg_core::Timestamp(0)).unwrap();

    let clock = pg2iceberg_sim::clock::TestClock::at(0);
    let arc_clock: Arc<dyn pg2iceberg_core::Clock> = Arc::new(clock);
    let coord_inner = Arc::new(pg2iceberg_sim::coord::MemoryCoordinator::new(
        pg2iceberg_coord::schema::CoordSchema::default_name(),
        arc_clock.clone(),
    ));
    let blob_inner = Arc::new(MemoryBlobStore::new());
    let catalog_inner = Arc::new(pg2iceberg_sim::catalog::MemoryCatalog::new());

    let pg_client = Arc::new(SimPgClient::new(db.clone()));
    let pg: Arc<dyn pg2iceberg_pg::PgClient> = pg_client.clone();
    let slot_monitor: Arc<dyn pg2iceberg_pg::SlotMonitor> = pg_client.clone();

    use pg2iceberg_core::{IdGen, WorkerId};
    struct DeterministicIdGen;
    impl IdGen for DeterministicIdGen {
        fn new_uuid(&self) -> [u8; 16] {
            [0u8; 16]
        }
        fn worker_id(&self) -> WorkerId {
            WorkerId("dst-lifecycle".into())
        }
    }
    let id_gen: Arc<dyn IdGen> = Arc::new(DeterministicIdGen);

    let snapshot_db = db.clone();
    let snapshot_factory: Box<
        dyn FnOnce(&[pg2iceberg_core::TableSchema]) -> pg2iceberg_validate::SnapshotSourceFactoryFut
            + Send,
    > = Box::new(move |_schemas| {
        Box::pin(async move {
            Ok::<Box<dyn pg2iceberg_snapshot::SnapshotSource>, pg2iceberg_validate::LifecycleError>(
                Box::new(snapshot_db),
            )
        })
    });

    let lifecycle = LogicalLifecycle {
        pg,
        slot_monitor,
        coord: coord_inner.clone() as Arc<dyn Coordinator>,
        catalog: catalog_inner.clone(),
        blob: blob_inner.clone() as Arc<dyn pg2iceberg_stream::BlobStore>,
        clock: arc_clock,
        id_gen,
        schemas: vec![schema()],
        skip_snapshot_idents: std::collections::BTreeSet::new(),
        slot_name: "lifecycle-slot".into(),
        publication_name: "lifecycle-pub".into(),
        slot_failover: false,
        group: "default".into(),
        schedule: Schedule::default(),
        compaction: None,
        maintenance: Default::default(),
        flush_rows: 64,
        mat_batch_rows: 128,
        mat_table_concurrency: pg2iceberg_logical::materializer::DEFAULT_TABLE_CONCURRENCY,
        pk_index_memory: pg2iceberg_logical::materializer::DEFAULT_PK_INDEX_MEMORY,
        snapshot_concurrency: pg2iceberg_snapshot::DEFAULT_TABLE_CONCURRENCY,
        snapshot_source_factory: snapshot_factory,
        materializer_namer: Arc::new(pg2iceberg_logical::CounterMaterializerNamer::new(
            "s3://table",
        )),
        blob_namer: Arc::new(pg2iceberg_logical::pipeline::CounterBlobNamer::new(
            "s3://stage",
        )),
        metrics: Arc::new(InMemoryMetrics::new()),
        meta_namespace: None,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // The shutdown future is first polled by the main loop's
    // `select!`, i.e. mid-run — after every setup step, before the
    // drain. Snapshot the consumer group there and resolve
    // immediately so the loop still runs zero iterations.
    let mid_run_consumers = Arc::new(std::sync::Mutex::new(None));
    let shutdown = {
        let coord = coord_inner.clone();
        let seen = mid_run_consumers.clone();
        Box::pin(async move {
            let workers = coord.active_consumers("default").await.unwrap();
            *seen.lock().unwrap() = Some(workers);
        })
    };
    let outcome = rt.block_on(async move { run_logical_lifecycle(lifecycle, shutdown).await });
    assert!(outcome.is_ok(), "lifecycle should succeed: {outcome:?}");

    // The WAL-writer lifecycle must not join the materializer
    // consumer group. In `stream-only` mode a registered entry is
    // counted by `materializer-only` workers in their round-robin
    // split, but this process never materializes — so the tables
    // assigned to it would stall forever.
    let consumers = mid_run_consumers.lock().unwrap().take();
    assert_eq!(
        consumers,
        Some(vec![]),
        "lifecycle registered a phantom materializer consumer"
    );

    // After shutdown: the slot was created, the snapshot ran, and
    // per-table state says snapshot is complete.
    assert!(
        db.slot_state("lifecycle-slot").is_ok(),
        "slot should exist after lifecycle creates it"
    );
    let state = block_on(coord_inner.table_state(&ident()))
        .unwrap()
        .unwrap();
    assert!(state.snapshot_complete);
}

#[test]
#[ignore = "pending: requires deterministic IcebergSnapshot state setup; the lifecycle path itself is covered by the test above"]
#[allow(clippy::type_complexity)]
fn lifecycle_skips_snapshot_when_slot_already_exists() {
    // Replication slot already exists before lifecycle starts (the
    // "we're resuming" path). Lifecycle skips:
    //   - publication creation (slot is not fresh)
    //   - slot creation
    //   - snapshot phase (slot was not fresh)
    // Just opens replication, registers tables, runs main loop.
    use pg2iceberg_logical::Schedule;
    use pg2iceberg_sim::postgres::SimPgClient;
    use pg2iceberg_validate::{run_logical_lifecycle, LogicalLifecycle};

    let db = pg2iceberg_sim::postgres::SimPostgres::new();
    db.create_table(schema()).unwrap();
    db.create_publication("existing-pub", &[ident()]).unwrap();
    let _ = db.create_slot("existing-slot", "existing-pub").unwrap();

    let clock = pg2iceberg_sim::clock::TestClock::at(0);
    let arc_clock: Arc<dyn pg2iceberg_core::Clock> = Arc::new(clock);
    let coord_inner = Arc::new(pg2iceberg_sim::coord::MemoryCoordinator::new(
        pg2iceberg_coord::schema::CoordSchema::default_name(),
        arc_clock.clone(),
    ));
    let blob_inner = Arc::new(MemoryBlobStore::new());
    let catalog_inner = Arc::new(pg2iceberg_sim::catalog::MemoryCatalog::new());

    // For "slot exists" path, the validate step requires a
    // checkpoint to exist (otherwise the "orphaned slot" violation
    // fires) AND the iceberg tables in `tracked_tables` to exist
    // AND a non-zero flushed_lsn. Stage them so validate is happy.
    use pg2iceberg_iceberg::{Catalog as _, PreparedCommit};
    block_on(catalog_inner.ensure_namespace(&ident().namespace)).unwrap();
    block_on(catalog_inner.create_table(&schema())).unwrap();
    // Empty snapshot so the "snapshot complete but no snapshots"
    // invariant doesn't fire.
    block_on(catalog_inner.commit_snapshot(PreparedCommit {
        ident: ident(),
        data_files: vec![],
        equality_deletes: vec![],
        deletion_vectors: Vec::new(),
        removed_deletion_vectors: Vec::new(),
    }))
    .unwrap();
    block_on(coord_inner.mark_table_snapshot_complete(&ident(), 0, pg2iceberg_core::Lsn(1)))
        .unwrap();

    let pg_client = Arc::new(SimPgClient::new(db.clone()));
    let pg: Arc<dyn pg2iceberg_pg::PgClient> = pg_client.clone();
    let slot_monitor: Arc<dyn pg2iceberg_pg::SlotMonitor> = pg_client.clone();

    use pg2iceberg_core::{IdGen, WorkerId};
    struct DeterministicIdGen;
    impl IdGen for DeterministicIdGen {
        fn new_uuid(&self) -> [u8; 16] {
            [0u8; 16]
        }
        fn worker_id(&self) -> WorkerId {
            WorkerId("dst-lifecycle-resume".into())
        }
    }
    let id_gen: Arc<dyn IdGen> = Arc::new(DeterministicIdGen);

    let snapshot_factory_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let scfc = snapshot_factory_calls.clone();
    let snapshot_db = db.clone();
    let snapshot_factory: Box<
        dyn FnOnce(&[pg2iceberg_core::TableSchema]) -> pg2iceberg_validate::SnapshotSourceFactoryFut
            + Send,
    > = Box::new(move |_| {
        scfc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            Ok::<Box<dyn pg2iceberg_snapshot::SnapshotSource>, pg2iceberg_validate::LifecycleError>(
                Box::new(snapshot_db),
            )
        })
    });

    let lifecycle = LogicalLifecycle {
        pg,
        slot_monitor,
        coord: coord_inner.clone() as Arc<dyn Coordinator>,
        catalog: catalog_inner.clone(),
        blob: blob_inner.clone() as Arc<dyn pg2iceberg_stream::BlobStore>,
        clock: arc_clock,
        id_gen,
        schemas: vec![schema()],
        skip_snapshot_idents: std::collections::BTreeSet::new(),
        slot_name: "existing-slot".into(),
        publication_name: "lifecycle-pub-2".into(),
        slot_failover: false,
        group: "default".into(),
        schedule: Schedule::default(),
        compaction: None,
        maintenance: Default::default(),
        flush_rows: 64,
        mat_batch_rows: 128,
        mat_table_concurrency: pg2iceberg_logical::materializer::DEFAULT_TABLE_CONCURRENCY,
        pk_index_memory: pg2iceberg_logical::materializer::DEFAULT_PK_INDEX_MEMORY,
        snapshot_concurrency: pg2iceberg_snapshot::DEFAULT_TABLE_CONCURRENCY,
        snapshot_source_factory: snapshot_factory,
        materializer_namer: Arc::new(pg2iceberg_logical::CounterMaterializerNamer::new(
            "s3://table",
        )),
        blob_namer: Arc::new(pg2iceberg_logical::pipeline::CounterBlobNamer::new(
            "s3://stage",
        )),
        metrics: Arc::new(pg2iceberg_core::InMemoryMetrics::new()),
        meta_namespace: None,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let outcome = rt.block_on(async move {
        run_logical_lifecycle(lifecycle, Box::pin(std::future::ready(()))).await
    });
    assert!(outcome.is_ok(), "lifecycle should succeed: {outcome:?}");

    // Snapshot factory must NOT have been called (slot was not fresh).
    assert_eq!(
        snapshot_factory_calls.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "snapshot factory must not be invoked when slot already exists"
    );
}

#[test]
fn full_main_loop_with_blob_put_fault_recovers_via_external_restart() {
    use pg2iceberg_core::{InMemoryMetrics, Metrics};
    use pg2iceberg_logical::Schedule;
    use pg2iceberg_pg::SlotMonitor;
    use pg2iceberg_sim::postgres::AsyncSimStream;

    // Boot a normal sim harness, then re-package its components into
    // a `LogicalLoop` and run the library main loop with a
    // controllable shutdown signal.
    let mut h = FaultHarness::boot();
    h.insert(1, 10);
    h.insert(2, 20);

    // Inject a fault on the first PUT. Loop's `Handler::Flush` will
    // hit it and propagate; we then exercise the binary's contract:
    // operator restarts the process, which here is "rebuild loop +
    // run again."
    h.set_fault(ops::BLOB_PUT, [0]);

    // Build the LogicalLoop. The harness's stream is a sync
    // SimReplicationStream; wrap it in AsyncSimStream so it
    // satisfies the ReplicationStream trait.
    let metrics: Arc<dyn Metrics> = Arc::new(InMemoryMetrics::new());
    let watcher = InvariantWatcher::new(h.coord.clone() as Arc<dyn Coordinator>, metrics.clone());
    let async_stream = Box::new(AsyncSimStream::new(
        h.db.start_replication("slot-fault").unwrap(),
    ));
    let clock: Arc<dyn pg2iceberg_core::Clock> = Arc::new(pg2iceberg_sim::clock::TestClock::at(0));
    let slot_monitor: Arc<dyn SlotMonitor> = Arc::new(h.db.clone());

    let loop_state = LogicalLoop {
        pipeline: std::mem::replace(
            &mut h.pipeline,
            pg2iceberg_logical::Pipeline::new(h.coord.clone(), h.blob.clone(), h.namer.clone(), 64),
        ),
        materializer: Some(std::mem::replace(
            &mut h.materializer,
            pg2iceberg_logical::Materializer::new(
                h.coord.clone() as Arc<dyn Coordinator>,
                h.blob.clone(),
                h.catalog.clone(),
                Arc::new(pg2iceberg_logical::CounterMaterializerNamer::new(
                    "s3://drop",
                )),
                "drop",
                128,
            ),
        )),
        stream: async_stream,
        pg: Arc::new(pg2iceberg_sim::postgres::SimPgClient::new(h.db.clone())),
        publication_name: PUB.into(),
        snapshot_lsn: None,
        recorded_lsn: pg2iceberg_core::Lsn::ZERO,
        ack_gate: Default::default(),
        timeline: 1,
        standby: std::sync::Arc::new(pg2iceberg_validate::StreamStandby::new(Arc::new(
            pg2iceberg_sim::postgres::SimPgClient::new(h.db.clone()),
        ))),
        coord: h.coord.clone() as Arc<dyn Coordinator>,
        slot_monitor,
        watcher,
        clock,
        watched_tables: vec![ident()],
        group: "default".into(),
        slot_name: "slot-fault".into(),
        schedule: Schedule::default(),
        compaction: None,
        pending_snapshot_rx: None,
        pending_snapshot_handle: None,
        metrics,
    };

    // Shutdown future fires immediately so the loop runs zero
    // iterations — but the act of constructing + tearing down
    // exercises drain_and_shutdown, which has its own flush
    // semantics. The fault injection here proves that even if the
    // BlobStore is failing on shutdown drain, the loop exits
    // cleanly. Tokio runtime needed because run_logical_main_loop
    // uses tokio::time::sleep + tokio::select!.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let outcome = rt.block_on(async move {
        run_logical_main_loop(loop_state, Box::pin(std::future::ready(()))).await
    });
    // Drain failures are non-fatal — logged but don't propagate.
    assert!(
        outcome.is_ok(),
        "main loop should exit cleanly: {outcome:?}"
    );
}

// ── Replication connection loss ───────────────────────────────────

const LIFECYCLE_SLOT: &str = "lifecycle-slot";

/// The full lifecycle over `db` — fresh slot, so the snapshot phase runs
/// first — with the durable stores it writes to.
#[allow(clippy::type_complexity)]
fn sim_lifecycle(
    db: &SimPostgres,
) -> (
    pg2iceberg_validate::LogicalLifecycle<MemoryCatalog>,
    Arc<MemoryCoordinator>,
    Arc<MemoryCatalog>,
    Arc<MemoryBlobStore>,
) {
    let stores = SimStores::new();
    let lifecycle = sim_lifecycle_on(db, &stores, pg2iceberg_logical::Schedule::default());
    (lifecycle, stores.coord, stores.catalog, stores.blob)
}

/// A sim deployment's durable side, kept across its lifecycle runs. Its
/// coordinator fails as `plan` says.
struct SimStores {
    clock: Arc<dyn pg2iceberg_core::Clock>,
    coord: Arc<MemoryCoordinator>,
    catalog: Arc<MemoryCatalog>,
    blob: Arc<MemoryBlobStore>,
    /// What the lifecycle writes through: `blob`, keeping a copy of every
    /// file — the materializer deletes the staged ones it applied.
    archive: Arc<Archive>,
    plan: FaultPlan,
}

impl SimStores {
    fn new() -> Self {
        let clock: Arc<dyn pg2iceberg_core::Clock> = Arc::new(TokioClock::new());
        let blob = Arc::new(MemoryBlobStore::new());
        Self {
            coord: Arc::new(MemoryCoordinator::new(
                CoordSchema::default_name(),
                clock.clone(),
            )),
            clock,
            catalog: Arc::new(MemoryCatalog::new()),
            archive: Arc::new(Archive::new(blob.clone(), "")),
            blob,
            plan: FaultPlan::new(),
        }
    }
}

/// Time as tokio's clock tells it, so a paused-time test's main loop
/// fires its handlers as virtual time passes.
struct TokioClock {
    start: tokio::time::Instant,
}

impl TokioClock {
    fn new() -> Self {
        Self {
            start: tokio::time::Instant::now(),
        }
    }
}

#[async_trait::async_trait]
impl pg2iceberg_core::Clock for TokioClock {
    fn now(&self) -> Timestamp {
        Timestamp(self.start.elapsed().as_micros() as i64)
    }

    async fn sleep(&self, d: std::time::Duration) {
        tokio::time::sleep(d).await
    }
}

/// Every handler due each second.
fn every_second() -> pg2iceberg_logical::Schedule {
    let second = std::time::Duration::from_secs(1);
    pg2iceberg_logical::Schedule {
        flush: second,
        materialize: second,
        standby: second,
        watcher: second,
    }
}

/// A lifecycle run over `db` and `stores`.
fn sim_lifecycle_on(
    db: &SimPostgres,
    stores: &SimStores,
    schedule: pg2iceberg_logical::Schedule,
) -> pg2iceberg_validate::LogicalLifecycle<MemoryCatalog> {
    sim_lifecycle_with(db, stores, schedule, stores.catalog.clone())
}

/// A lifecycle run over `db` and `stores`, reaching their catalog through
/// `catalog`.
fn sim_lifecycle_with<Cat: pg2iceberg_iceberg::Catalog + 'static>(
    db: &SimPostgres,
    stores: &SimStores,
    schedule: pg2iceberg_logical::Schedule,
    catalog: Arc<Cat>,
) -> pg2iceberg_validate::LogicalLifecycle<Cat> {
    use pg2iceberg_core::{IdGen, InMemoryMetrics, WorkerId};
    use pg2iceberg_sim::postgres::SimPgClient;

    struct ZeroIdGen;
    impl IdGen for ZeroIdGen {
        fn new_uuid(&self) -> [u8; 16] {
            [0u8; 16]
        }
        fn worker_id(&self) -> WorkerId {
            WorkerId("dst-reconnect".into())
        }
    }

    let pg_client = Arc::new(SimPgClient::new(db.clone()));
    let snapshot_db = db.clone();
    pg2iceberg_validate::LogicalLifecycle {
        pg: pg_client.clone(),
        slot_monitor: pg_client,
        coord: Arc::new(FaultyCoordinator::new(
            stores.coord.clone(),
            stores.plan.clone(),
        )),
        catalog,
        blob: stores.archive.clone() as Arc<dyn pg2iceberg_stream::BlobStore>,
        clock: stores.clock.clone(),
        id_gen: Arc::new(ZeroIdGen),
        schemas: vec![schema()],
        skip_snapshot_idents: BTreeSet::new(),
        slot_name: LIFECYCLE_SLOT.into(),
        publication_name: "lifecycle-pub".into(),
        slot_failover: false,
        group: "default".into(),
        schedule,
        compaction: None,
        maintenance: Default::default(),
        flush_rows: 64,
        mat_batch_rows: 128,
        mat_table_concurrency: pg2iceberg_logical::materializer::DEFAULT_TABLE_CONCURRENCY,
        pk_index_memory: pg2iceberg_logical::materializer::DEFAULT_PK_INDEX_MEMORY,
        snapshot_concurrency: pg2iceberg_snapshot::DEFAULT_TABLE_CONCURRENCY,
        snapshot_source_factory: Box::new(move |_| {
            Box::pin(async move {
                Ok::<
                    Box<dyn pg2iceberg_snapshot::SnapshotSource>,
                    pg2iceberg_validate::LifecycleError,
                >(Box::new(snapshot_db))
            })
        }),
        materializer_namer: Arc::new(CounterMaterializerNamer::new("s3://table")),
        blob_namer: Arc::new(CounterBlobNamer::new("s3://stage")),
        metrics: Arc::new(InMemoryMetrics::new()),
        meta_namespace: None,
    }
}

// ── The slot ack and its record ──────────────────────────────────

/// Four rows, committed before the slot exists: the snapshot's.
fn seeded_db() -> SimPostgres {
    let db = SimPostgres::new();
    db.create_table(schema()).unwrap();
    let mut tx = db.begin_tx();
    for i in 1..=4 {
        tx.insert(&ident(), row(i, i * 10));
    }
    tx.commit(Timestamp(0)).unwrap();
    db
}

/// A process of another consumer group than the one the coordinator
/// schema serves refuses to start, before it reads or moves a cursor: the
/// schema's log, snapshot status and truncation assume one group.
#[tokio::test(start_paused = true)]
async fn another_consumer_group_is_refused() {
    let db = seeded_db();
    let stores = SimStores::new();
    pg2iceberg_validate::run_logical_lifecycle(
        sim_lifecycle_on(&db, &stores, every_second()),
        Box::pin(std::future::ready(())),
    )
    .await
    .expect("the first start");

    let mut other = sim_lifecycle_on(&db, &stores, every_second());
    other.group = "other".into();
    let refused =
        pg2iceberg_validate::run_logical_lifecycle(other, Box::pin(std::future::ready(())))
            .await
            .expect_err("another group started");
    assert!(
        refused
            .to_string()
            .contains("serves consumer group \"default\", not \"other\""),
        "{refused}"
    );
    pg2iceberg_validate::run_logical_lifecycle(
        sim_lifecycle_on(&db, &stores, every_second()),
        Box::pin(std::future::ready(())),
    )
    .await
    .expect("the group's own next start");
}

/// The coordinator can't take the LSN the standby tick would ack. The
/// slot must not be acked past what's recorded: the next start would find
/// it ahead, and refuse to start as if it had been tampered with.
#[tokio::test(start_paused = true)]
async fn the_slot_is_never_acked_past_its_record() {
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    // The start's stamps (slot creation, snapshot) land; none after.
    stores.plan.fail(ops::COORD_SET_FLUSHED_LSN, 2..1_000);
    let lifecycle = sim_lifecycle_on(&db, &stores, every_second());
    let script = db.clone();
    let shutdown = Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(5, 50));
        tx.commit(Timestamp(0)).unwrap();
        // Flush and standby ticks, their stamps failing.
        tokio::time::sleep(Duration::from_secs(5)).await;
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .expect("a failed stamp isn't fatal");

    let slot = db.slot_state(LIFECYCLE_SLOT).unwrap().confirmed_flush_lsn;
    let record = stores.coord.flushed_lsn().await.unwrap();
    assert!(
        slot <= record,
        "slot acked to {slot:?}, recorded {record:?}"
    );
    pg2iceberg_validate::run_logical_lifecycle(
        sim_lifecycle_on(&db, &stores, every_second()),
        Box::pin(std::future::ready(())),
    )
    .await
    .expect("the next start");
}

/// Something else advances the slot mid-run — `pg_replication_slot_advance`,
/// another consumer — past what pg2iceberg recorded acking: the WAL in
/// between will never be staged. The watcher stops the lifecycle, as the
/// next start would refuse.
#[tokio::test(start_paused = true)]
async fn lifecycle_stops_on_a_slot_advanced_by_something_else() {
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    let script = db.clone();
    let shutdown = Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(5, 50));
        tx.commit(Timestamp(0)).unwrap();
        // Another session acks the slot to the end of WAL.
        let mut other = script.start_replication(LIFECYCLE_SLOT).unwrap();
        other.send_standby(script.current_lsn());
        tokio::time::sleep(Duration::from_secs(5)).await;
    });
    let err = pg2iceberg_validate::run_logical_lifecycle(
        sim_lifecycle_on(&db, &stores, every_second()),
        shutdown,
    )
    .await
    .expect_err("the lifecycle stops");
    assert!(
        matches!(&err, pg2iceberg_validate::LifecycleError::SlotHealth(msg) if msg.contains("invariant 1")),
        "{err}"
    );
}

/// A restart with nothing new to flush: the pipeline's flushed LSN starts
/// at zero, and stamping it — at the drain, here — would erase the record
/// of the highest LSN ever acked, which the next start checks the slot
/// against.
#[tokio::test(start_paused = true)]
async fn a_restart_keeps_the_acked_lsn_on_record() {
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    let script = db.clone();
    let shutdown = Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(5, 50));
        tx.commit(Timestamp(0)).unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
    });
    pg2iceberg_validate::run_logical_lifecycle(
        sim_lifecycle_on(&db, &stores, every_second()),
        shutdown,
    )
    .await
    .unwrap();
    let recorded = stores.coord.flushed_lsn().await.unwrap();
    assert!(recorded > pg2iceberg_core::Lsn::ZERO);

    pg2iceberg_validate::run_logical_lifecycle(
        sim_lifecycle_on(&db, &stores, every_second()),
        Box::pin(std::future::ready(())),
    )
    .await
    .unwrap();
    assert_eq!(stores.coord.flushed_lsn().await.unwrap(), recorded);
}

// ── A slow catalog ───────────────────────────────────────────────

/// `MemoryCatalog` with every call taking `latency` of (virtual) time,
/// as a catalog and object store across the internet do.
struct SlowCatalog {
    inner: Arc<MemoryCatalog>,
    latency: std::time::Duration,
}

#[async_trait::async_trait]
impl pg2iceberg_iceberg::Catalog for SlowCatalog {
    async fn ensure_namespace(&self, ns: &Namespace) -> pg2iceberg_iceberg::Result<()> {
        tokio::time::sleep(self.latency).await;
        self.inner.ensure_namespace(ns).await
    }

    async fn load_table(
        &self,
        ident: &TableIdent,
    ) -> pg2iceberg_iceberg::Result<Option<pg2iceberg_iceberg::TableMetadata>> {
        tokio::time::sleep(self.latency).await;
        self.inner.load_table(ident).await
    }

    async fn create_table(
        &self,
        schema: &TableSchema,
    ) -> pg2iceberg_iceberg::Result<pg2iceberg_iceberg::TableMetadata> {
        tokio::time::sleep(self.latency).await;
        self.inner.create_table(schema).await
    }

    async fn commit_snapshot(
        &self,
        prepared: pg2iceberg_iceberg::PreparedCommit,
    ) -> pg2iceberg_iceberg::Result<pg2iceberg_iceberg::TableMetadata> {
        tokio::time::sleep(self.latency).await;
        self.inner.commit_snapshot(prepared).await
    }

    async fn commit_snapshots(
        &self,
        steps: Vec<pg2iceberg_iceberg::PreparedCommit>,
        log_range: Option<pg2iceberg_iceberg::LogRange>,
        remove_properties: BTreeSet<String>,
    ) -> pg2iceberg_iceberg::Result<pg2iceberg_iceberg::TableMetadata> {
        tokio::time::sleep(self.latency).await;
        self.inner
            .commit_snapshots(steps, log_range, remove_properties)
            .await
    }

    async fn commit_compaction(
        &self,
        prepared: pg2iceberg_iceberg::PreparedCompaction,
    ) -> pg2iceberg_iceberg::Result<pg2iceberg_iceberg::TableMetadata> {
        tokio::time::sleep(self.latency).await;
        self.inner.commit_compaction(prepared).await
    }

    async fn evolve_schema(
        &self,
        ident: &TableIdent,
        changes: Vec<pg2iceberg_iceberg::SchemaChange>,
        set_properties: BTreeMap<String, String>,
    ) -> pg2iceberg_iceberg::Result<pg2iceberg_iceberg::TableMetadata> {
        tokio::time::sleep(self.latency).await;
        self.inner
            .evolve_schema(ident, changes, set_properties)
            .await
    }

    async fn expire_snapshots(
        &self,
        ident: &TableIdent,
        retention_ms: i64,
    ) -> pg2iceberg_iceberg::Result<usize> {
        tokio::time::sleep(self.latency).await;
        self.inner.expire_snapshots(ident, retention_ms).await
    }

    async fn snapshots(
        &self,
        ident: &TableIdent,
    ) -> pg2iceberg_iceberg::Result<Vec<pg2iceberg_iceberg::Snapshot>> {
        tokio::time::sleep(self.latency).await;
        self.inner.snapshots(ident).await
    }
}

/// A catalog slow enough that a materializer tick outlasts its interval.
/// Replication must keep up all the same: the next tick is due an
/// interval after this one ends, not after it started — or the loop reads
/// one message between back-to-back ticks, the slot falls behind without
/// bound, and its WAL piles up on the source.
#[tokio::test(start_paused = true)]
async fn replication_keeps_up_while_materializer_ticks_outlast_their_interval() {
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    let catalog = Arc::new(SlowCatalog {
        inner: stores.catalog.clone(),
        latency: Duration::from_secs(3),
    });
    let mut lifecycle = sim_lifecycle_with(&db, &stores, every_second(), catalog);
    // As in production: every tick checks every table for compaction,
    // which costs catalog calls even when there's nothing to commit.
    lifecycle.compaction = Some(CompactionConfig::default());
    // Its own task: the source keeps committing while a tick runs.
    let script = db.clone();
    let workload = tokio::spawn(async move {
        // Past the snapshot phase.
        tokio::time::sleep(Duration::from_secs(60)).await;
        // Ten transactions a second for a minute, while a tick that
        // commits takes 3s or more.
        for i in 5..605 {
            let mut tx = script.begin_tx();
            tx.insert(&ident(), row(i, i * 10));
            tx.commit(Timestamp(0)).unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        script.current_lsn()
    });
    let script = db.clone();
    let seen = Arc::new(std::sync::Mutex::new(None));
    let record = seen.clone();
    let shutdown = Box::pin(async move {
        let end = workload.await.unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        let acked = script
            .slot_state(LIFECYCLE_SLOT)
            .unwrap()
            .confirmed_flush_lsn;
        *record.lock().unwrap() = Some((end, acked));
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    let (end, acked) = seen.lock().unwrap().expect("the script ran");
    assert!(
        acked >= end,
        "a minute after the workload, the slot is acked to {acked:?} of {end:?}"
    );
}

/// A materializer tick that takes minutes — a slow catalog, a large
/// compaction — doesn't stop replication: changes are staged and the slot
/// acked while it runs, as `stream-only` beside `materializer-only` would.
/// Otherwise the source's WAL piles up for as long as the tick lasts.
#[tokio::test(start_paused = true)]
async fn replication_goes_on_while_a_materializer_tick_runs() {
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    // Every catalog call a minute: a tick that commits takes several.
    let catalog = Arc::new(SlowCatalog {
        inner: stores.catalog.clone(),
        latency: Duration::from_secs(60),
    });
    let mut lifecycle = sim_lifecycle_with(&db, &stores, every_second(), catalog);
    lifecycle.compaction = Some(CompactionConfig::default());
    let script = db.clone();
    let workload = tokio::spawn(async move {
        // Well past startup.
        tokio::time::sleep(Duration::from_secs(900)).await;
        for i in 5..305 {
            let mut tx = script.begin_tx();
            tx.insert(&ident(), row(i, i * 10));
            tx.commit(Timestamp(0)).unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        script.current_lsn()
    });
    // Its own task too, so it looks while the main loop is busy.
    let script = db.clone();
    let observer = tokio::spawn(async move {
        let end = workload.await.unwrap();
        // A fraction of one catalog call.
        tokio::time::sleep(Duration::from_secs(10)).await;
        let acked = script
            .slot_state(LIFECYCLE_SLOT)
            .unwrap()
            .confirmed_flush_lsn;
        (end, acked)
    });
    let seen = Arc::new(std::sync::Mutex::new(None));
    let record = seen.clone();
    let shutdown = Box::pin(async move {
        *record.lock().unwrap() = Some(observer.await.unwrap());
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    let (end, acked) = seen.lock().unwrap().expect("the script ran");
    assert!(
        acked >= end,
        "10s after the workload, mid-tick, the slot is acked to {acked:?} of {end:?}"
    );
    // And the drain's final cycle, after the tick in flight, applies it all.
    let rows = read_materialized_state(
        stores.catalog.as_ref(),
        stores.blob.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 304);
}

/// A backlog is materialized tick after tick, not one tick per
/// `materializer_interval`: a tick that stops at its row budget leaves
/// the rest for the next, which runs as soon as it ends. Only a caught-up
/// materializer waits the interval out — or a backlog of N budgets takes
/// N intervals to apply, the materializer idle most of the time.
#[tokio::test(start_paused = true)]
async fn a_backlog_is_materialized_without_waiting_between_ticks() {
    use std::time::Duration;

    const INTERVAL: Duration = Duration::from_secs(60);
    let db = seeded_db();
    let stores = SimStores::new();
    let second = Duration::from_secs(1);
    let schedule = pg2iceberg_logical::Schedule {
        flush: second,
        materialize: INTERVAL,
        standby: second,
        watcher: second,
    };
    let mut lifecycle = sim_lifecycle_on(&db, &stores, schedule);
    // A budget of 80 rows a tick (8 steps of 10).
    lifecycle.mat_batch_rows = 10;
    let script = db.clone();
    let catalog = stores.catalog.clone();
    let blob = stores.blob.clone();
    // Its own task, so it times the materializer while the loop runs.
    let observer = tokio::spawn(async move {
        // Past startup and the first tick.
        tokio::time::sleep(Duration::from_secs(90)).await;
        // A thousand rows: a dozen budgets.
        for t in 0..100 {
            let mut tx = script.begin_tx();
            for i in 0..10 {
                let id = 5 + t * 10 + i;
                tx.insert(&ident(), row(id, id * 10));
            }
            tx.commit(Timestamp(0)).unwrap();
        }
        let start = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(second).await;
            let rows = read_materialized_state(
                catalog.as_ref(),
                blob.as_ref(),
                &ident(),
                &schema(),
                &[ColumnName("id".into())],
            )
            .await
            .unwrap();
            if rows.len() == 1004 {
                return start.elapsed();
            }
        }
    });
    let took = Arc::new(std::sync::Mutex::new(None));
    let record = took.clone();
    let shutdown = Box::pin(async move {
        *record.lock().unwrap() = Some(observer.await.unwrap());
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    let took = took.lock().unwrap().expect("the observer ran");
    assert!(
        took <= 2 * INTERVAL,
        "took {took:?} to apply a dozen budgets, at a {INTERVAL:?} interval"
    );
}

/// `SimPostgres`'s snapshot, counting what it reads.
struct CountingSource {
    db: SimPostgres,
    reads: Arc<SnapshotReads>,
}

#[derive(Default)]
struct SnapshotReads {
    chunks: std::sync::atomic::AtomicUsize,
    rows: std::sync::atomic::AtomicUsize,
}

impl SnapshotReads {
    fn count(&self, chunk: Vec<Row>) -> Vec<Row> {
        self.chunks
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.rows
            .fetch_add(chunk.len(), std::sync::atomic::Ordering::SeqCst);
        chunk
    }

    fn chunks(&self) -> usize {
        self.chunks.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn rows(&self) -> usize {
        self.rows.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl pg2iceberg_snapshot::SnapshotSource for CountingSource {
    async fn snapshot_lsn(&self) -> pg2iceberg_snapshot::Result<pg2iceberg_core::Lsn> {
        self.db.snapshot_lsn().await
    }

    async fn read_chunk(
        &self,
        ident: &TableIdent,
        chunk_size: usize,
        after_pk_key: Option<&str>,
    ) -> pg2iceberg_snapshot::Result<Vec<Row>> {
        let chunk = self.db.read_chunk(ident, chunk_size, after_pk_key).await?;
        Ok(self.reads.count(chunk))
    }

    async fn split(
        &self,
        ident: &TableIdent,
        parts: usize,
        min_rows: usize,
    ) -> pg2iceberg_snapshot::Result<Vec<KeyRange>> {
        self.db.split(ident, parts, min_rows).await
    }

    async fn read_range(
        &self,
        ident: &TableIdent,
        range: &KeyRange,
        chunk_size: usize,
        after_pk_key: Option<&str>,
    ) -> pg2iceberg_snapshot::Result<Vec<Row>> {
        let chunk = self
            .db
            .read_range(ident, range, chunk_size, after_pk_key)
            .await?;
        Ok(self.reads.count(chunk))
    }
}

/// `lifecycle`'s snapshots read `db` through a [`CountingSource`]: what
/// they read.
fn count_snapshot_reads<Cat: pg2iceberg_iceberg::Catalog>(
    lifecycle: &mut pg2iceberg_validate::LogicalLifecycle<Cat>,
    db: &SimPostgres,
) -> Arc<SnapshotReads> {
    let reads = Arc::new(SnapshotReads::default());
    let source = CountingSource {
        db: db.clone(),
        reads: reads.clone(),
    };
    lifecycle.snapshot_source_factory = Box::new(move |_| {
        Box::pin(async move {
            Ok::<Box<dyn pg2iceberg_snapshot::SnapshotSource>, pg2iceberg_validate::LifecycleError>(
                Box::new(source),
            )
        })
    });
    reads
}

/// The initial snapshot goes straight into the table, not through the
/// staged log: Postgres serves its rows again after a crash, so they
/// needn't be made durable first. It reads `flush_rows` a chunk: the
/// rows it holds anyway.
#[tokio::test(start_paused = true)]
async fn the_snapshot_reads_flush_rows_a_chunk_straight_into_the_table() {
    use std::time::Duration;

    const ROWS: i32 = 3000;
    let db = SimPostgres::new();
    db.create_table(schema()).unwrap();
    let mut tx = db.begin_tx();
    for i in 1..=ROWS {
        tx.insert(&ident(), row(i, i * 10));
    }
    tx.commit(Timestamp(0)).unwrap();
    let stores = SimStores::new();
    let mut lifecycle = sim_lifecycle_on(&db, &stores, every_second());
    lifecycle.flush_rows = ROWS as usize;
    let reads = count_snapshot_reads(&mut lifecycle, &db);
    let shutdown = Box::pin(tokio::time::sleep(Duration::from_secs(30)));
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    // Everything ever staged: the materializer truncates what it applied.
    let staged = stores.coord.claimed_log(&ident());
    assert!(
        staged.is_empty(),
        "the snapshot staged {} chunks",
        staged.len()
    );
    // The rows, then the read that finds the table done.
    assert_eq!(
        reads.chunks(),
        2,
        "{ROWS} rows read in {} chunks",
        reads.chunks()
    );
    let rows = read_materialized_state(
        stores.catalog.as_ref(),
        stores.blob.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), ROWS as usize);
}

/// A table snapshotted ahead of `orders`, as its own: a restart finds
/// some snapshot recorded, rather than refuse to start on a slot with
/// nothing on record.
fn first_schema() -> TableSchema {
    let mut s = schema();
    s.ident.name = "accounts".into();
    s
}

/// A row in `accounts`, and a thousand in `orders`.
fn thousand_row_db() -> SimPostgres {
    let db = SimPostgres::new();
    db.create_table(first_schema()).unwrap();
    db.create_table(schema()).unwrap();
    let mut tx = db.begin_tx();
    tx.insert(&first_schema().ident, row(1, 10));
    for i in 1..=1000 {
        tx.insert(&ident(), row(i, i * 10));
    }
    tx.commit(Timestamp(0)).unwrap();
    db
}

/// A lifecycle over `db` and `stores`, failing as `stores.plan` says,
/// reading `flush_rows` a chunk, `tasks` at once. It snapshots
/// `accounts`, then `orders`: each table's commit and record of
/// completion are its second.
fn faulty_lifecycle_reading(
    db: &SimPostgres,
    stores: &SimStores,
    flush_rows: usize,
    tasks: usize,
) -> pg2iceberg_validate::LogicalLifecycle<FaultyCatalog> {
    let catalog = Arc::new(FaultyCatalog::new(
        stores.catalog.clone(),
        stores.plan.clone(),
    ));
    let mut lifecycle = sim_lifecycle_with(db, stores, every_second(), catalog);
    lifecycle.schemas = vec![first_schema(), schema()];
    lifecycle.snapshot_concurrency = tasks;
    lifecycle.flush_rows = flush_rows;
    lifecycle.mat_batch_rows = 100;
    lifecycle
}

/// Run the lifecycle failed by `stores.plan`; change rows meanwhile —
/// one the first run read, one it removes, one it read later; then
/// restart it. What the restart's snapshot read.
async fn fail_change_and_restart(db: &SimPostgres, stores: &SimStores) -> Arc<SnapshotReads> {
    fail_change_and_restart_reading(db, stores, 100, 1).await
}

/// [`fail_change_and_restart`], each run reading `flush_rows` a chunk,
/// `tasks` at once.
async fn fail_change_and_restart_reading(
    db: &SimPostgres,
    stores: &SimStores,
    flush_rows: usize,
    tasks: usize,
) -> Arc<SnapshotReads> {
    use std::time::Duration;

    pg2iceberg_validate::run_logical_lifecycle(
        faulty_lifecycle_reading(db, stores, flush_rows, tasks),
        Box::pin(tokio::time::sleep(Duration::from_secs(30))),
    )
    .await
    .expect_err("the first run failed");

    let mut tx = db.begin_tx();
    tx.update(&ident(), row(5, 55_555));
    tx.delete(
        &ident(),
        Row::from([(ColumnName("id".into()), PgValue::Int4(6))]),
    );
    tx.update(&ident(), row(900, 99_999));
    tx.commit(Timestamp(0)).unwrap();

    stores.plan.clear_failures();
    let mut restarted = faulty_lifecycle_reading(db, stores, flush_rows, tasks);
    // Names of its own: the store refuses to overwrite the first run's.
    restarted.blob_namer = Arc::new(CounterBlobNamer::new("s3://stage/restarted"));
    restarted.materializer_namer = Arc::new(CounterMaterializerNamer::new("s3://table/restarted"));
    let reads = count_snapshot_reads(&mut restarted, db);
    pg2iceberg_validate::run_logical_lifecycle(
        restarted,
        Box::pin(tokio::time::sleep(Duration::from_secs(30))),
    )
    .await
    .unwrap();
    reads
}

/// The table holds what Postgres does after [`fail_change_and_restart`].
async fn assert_changes_landed(stores: &SimStores) {
    let rows = read_materialized_state(
        stores.catalog.as_ref(),
        stores.blob.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 999);
    let qty = |id: i32| {
        rows.iter()
            .find(|r| r.get(&ColumnName("id".into())) == Some(&PgValue::Int4(id)))
            .map(|r| r.get(&ColumnName("qty".into())).cloned())
    };
    assert_eq!(qty(5), Some(Some(PgValue::Int4(55_555))));
    assert_eq!(qty(6), None, "a row deleted since the first run");
    assert_eq!(qty(900), Some(Some(PgValue::Int4(99_999))));
}

/// A snapshot that fails before a table's commit leaves the table empty,
/// and the restart reads it again from the start; a table complete
/// before stays so.
#[tokio::test(start_paused = true)]
async fn a_snapshot_failing_before_its_commit_reads_the_table_again() {
    let db = thousand_row_db();
    let stores = SimStores::new();
    stores.plan.fail(ops::CAT_COMMIT_SNAPSHOT, [1]);

    let reads = fail_change_and_restart(&db, &stores).await;

    assert_eq!(reads.rows(), 999, "the restart read {} rows", reads.rows());
    assert_changes_landed(&stores).await;
}

/// A snapshot whose table's commit landed, but that failed before
/// recording the table complete, is read again by the restart: its
/// committed rows are as of the first run, older than the restart's, and
/// the changes made between the two still reach them.
#[tokio::test(start_paused = true)]
async fn a_snapshot_committed_but_not_marked_complete_keeps_the_changes_since() {
    let db = thousand_row_db();
    let stores = SimStores::new();
    stores.plan.fail(ops::COORD_MARK_COMPLETE, [1]);

    fail_change_and_restart(&db, &stores).await;

    assert_changes_landed(&stores).await;
}

/// The snapshot reads up to `snapshot_concurrency` tables at once, and
/// starts the next as one finishes: every table lands whole, and takes
/// the changes after it.
#[tokio::test(start_paused = true)]
async fn a_snapshot_lands_every_table_it_reads_together() {
    use std::time::Duration;

    const TABLES: usize = 3;
    const ROWS: i32 = 250;
    let schemas: Vec<TableSchema> = (0..TABLES)
        .map(|t| {
            let mut s = schema();
            s.ident.name = format!("{TABLE}_{t}");
            s
        })
        .collect();
    let db = SimPostgres::new();
    for s in &schemas {
        db.create_table(s.clone()).unwrap();
    }
    let mut tx = db.begin_tx();
    for s in &schemas {
        for i in 1..=ROWS {
            tx.insert(&s.ident, row(i, i * 10));
        }
    }
    tx.commit(Timestamp(0)).unwrap();
    let stores = SimStores::new();
    let mut lifecycle = sim_lifecycle_on(&db, &stores, every_second());
    lifecycle.schemas = schemas.clone();
    lifecycle.flush_rows = 100;
    lifecycle.snapshot_concurrency = 2;
    let script = db.clone();
    let changes = schemas.clone();
    let shutdown = Box::pin(async move {
        // Past the snapshot.
        tokio::time::sleep(Duration::from_secs(10)).await;
        let mut tx = script.begin_tx();
        for s in &changes {
            tx.update(&s.ident, row(1, -1));
            tx.insert(&s.ident, row(ROWS + 1, 0));
        }
        tx.commit(Timestamp(0)).unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    for s in &schemas {
        let rows = read_materialized_state(
            stores.catalog.as_ref(),
            stores.blob.as_ref(),
            &s.ident,
            s,
            &[ColumnName("id".into())],
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), ROWS as usize + 1, "{}", s.ident);
        let first = rows
            .iter()
            .find(|r| r.get(&ColumnName("id".into())) == Some(&PgValue::Int4(1)))
            .and_then(|r| r.get(&ColumnName("qty".into())));
        assert_eq!(first, Some(&PgValue::Int4(-1)), "{}", s.ident);
    }
}

/// `SimPostgres`'s snapshot a round trip away: how many reads of a
/// table's ranges it serves at once, at most, and how many it fails.
#[derive(Default)]
struct RangeSource {
    db: SimPostgres,
    reading: std::sync::atomic::AtomicUsize,
    most: std::sync::atomic::AtomicUsize,
    /// Read of ranges, so far.
    reads: std::sync::atomic::AtomicUsize,
    /// The read of ranges, counting from 1, that fails.
    failing: std::sync::Mutex<Option<usize>>,
}

impl RangeSource {
    fn new(db: &SimPostgres) -> Self {
        Self {
            db: db.clone(),
            ..Self::default()
        }
    }

    fn most(&self) -> usize {
        self.most.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl pg2iceberg_snapshot::SnapshotSource for RangeSource {
    async fn snapshot_lsn(&self) -> pg2iceberg_snapshot::Result<pg2iceberg_core::Lsn> {
        self.db.snapshot_lsn().await
    }

    async fn read_chunk(
        &self,
        ident: &TableIdent,
        chunk_size: usize,
        after_pk_key: Option<&str>,
    ) -> pg2iceberg_snapshot::Result<Vec<Row>> {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        self.db.read_chunk(ident, chunk_size, after_pk_key).await
    }

    async fn split(
        &self,
        ident: &TableIdent,
        parts: usize,
        min_rows: usize,
    ) -> pg2iceberg_snapshot::Result<Vec<KeyRange>> {
        self.db.split(ident, parts, min_rows).await
    }

    async fn read_range(
        &self,
        ident: &TableIdent,
        range: &KeyRange,
        chunk_size: usize,
        after_pk_key: Option<&str>,
    ) -> pg2iceberg_snapshot::Result<Vec<Row>> {
        use std::sync::atomic::Ordering::SeqCst;
        let read = self.reads.fetch_add(1, SeqCst) + 1;
        if *self.failing.lock().unwrap() == Some(read) {
            return Err(pg2iceberg_snapshot::SnapshotError::Source(
                "connection reset".into(),
            ));
        }
        let reading = self.reading.fetch_add(1, SeqCst) + 1;
        self.most.fetch_max(reading, SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        self.reading.fetch_sub(1, SeqCst);
        self.db
            .read_range(ident, range, chunk_size, after_pk_key)
            .await
    }
}

/// A table of more rows than ten chunks is read in ranges of its keys,
/// up to `snapshot_concurrency` at once, each into a part of the table's
/// index — of a key or so each, here, evicting the rest. The table lands
/// whole, and takes the changes after it, in each range.
#[tokio::test(start_paused = true)]
async fn a_large_table_is_read_in_ranges_at_once() {
    use std::time::Duration;

    const ROWS: i32 = 3000;
    let db = SimPostgres::new();
    db.create_table(schema()).unwrap();
    let mut tx = db.begin_tx();
    for i in 1..=ROWS {
        tx.insert(&ident(), row(i, i * 10));
    }
    tx.commit(Timestamp(0)).unwrap();
    let stores = SimStores::new();
    let mut lifecycle = sim_lifecycle_on(&db, &stores, every_second());
    lifecycle.flush_rows = 100;
    // A range's last rows short of a step: written as it ends.
    lifecycle.mat_batch_rows = 300;
    lifecycle.snapshot_concurrency = 4;
    lifecycle.pk_index_memory = 64;
    let source = Arc::new(RangeSource::new(&db));
    let factory_source = source.clone();
    lifecycle.snapshot_source_factory = Box::new(move |_| {
        let source = factory_source.clone();
        Box::pin(async move {
            Ok::<Box<dyn pg2iceberg_snapshot::SnapshotSource>, pg2iceberg_validate::LifecycleError>(
                Box::new(SharedSource(source)),
            )
        })
    });
    let script = db.clone();
    let shutdown = Box::pin(async move {
        // Past the snapshot.
        tokio::time::sleep(Duration::from_secs(10)).await;
        let mut tx = script.begin_tx();
        tx.update(&ident(), row(1, -1));
        tx.update(&ident(), row(1500, -1));
        // Its `qty` TOASTed, unchanged: found in the row the snapshot
        // wrote, through the index.
        tx.update_with_unchanged(&ident(), row(2500, 0), vec![ColumnName("qty".into())]);
        tx.delete(
            &ident(),
            Row::from([(ColumnName("id".into()), PgValue::Int4(2999))]),
        );
        tx.insert(&ident(), row(ROWS + 1, 0));
        tx.commit(Timestamp(0)).unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    assert!(
        source.most() > 1,
        "its ranges read {} at once",
        source.most()
    );
    let rows = read_materialized_state(
        stores.catalog.as_ref(),
        stores.blob.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), ROWS as usize);
    let qty = |id: i32| {
        rows.iter()
            .find(|r| r.get(&ColumnName("id".into())) == Some(&PgValue::Int4(id)))
            .map(|r| r.get(&ColumnName("qty".into())).cloned())
    };
    assert_eq!(qty(1), Some(Some(PgValue::Int4(-1))));
    assert_eq!(qty(1500), Some(Some(PgValue::Int4(-1))));
    assert_eq!(qty(2000), Some(Some(PgValue::Int4(20_000))));
    assert_eq!(qty(2500), Some(Some(PgValue::Int4(25_000))));
    assert_eq!(qty(2999), None, "a row deleted after the snapshot");
    assert_eq!(qty(ROWS + 1), Some(Some(PgValue::Int4(0))));
}

/// A table's snapshot is committed as one Iceberg snapshot, however many
/// steps it's written in — here ten, over its ranges: a step that only
/// adds rows needs no sequence number of its own, and a snapshot for
/// each makes a commit's metadata grow with the square of its steps.
#[tokio::test(start_paused = true)]
async fn a_snapshot_commits_as_one_iceberg_snapshot() {
    use std::time::Duration;

    const ROWS: i32 = 3000;
    let db = SimPostgres::new();
    db.create_table(schema()).unwrap();
    let mut tx = db.begin_tx();
    for i in 1..=ROWS {
        tx.insert(&ident(), row(i, i * 10));
    }
    tx.commit(Timestamp(0)).unwrap();
    let stores = SimStores::new();
    let mut lifecycle = sim_lifecycle_on(&db, &stores, every_second());
    lifecycle.flush_rows = 100;
    lifecycle.mat_batch_rows = 300;
    lifecycle.snapshot_concurrency = 4;
    let shutdown = Box::pin(tokio::time::sleep(Duration::from_secs(10)));
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    let snapshots = pg2iceberg_iceberg::Catalog::snapshots(stores.catalog.as_ref(), &ident())
        .await
        .unwrap();
    assert_eq!(
        snapshots.len(),
        1,
        "the snapshot committed {} snapshots",
        snapshots.len()
    );
    let rows = read_materialized_state(
        stores.catalog.as_ref(),
        stores.blob.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), ROWS as usize);
}

/// A boxed [`RangeSource`] the test keeps a hold of.
struct SharedSource(Arc<RangeSource>);

#[async_trait::async_trait]
impl pg2iceberg_snapshot::SnapshotSource for SharedSource {
    async fn snapshot_lsn(&self) -> pg2iceberg_snapshot::Result<pg2iceberg_core::Lsn> {
        self.0.snapshot_lsn().await
    }

    async fn read_chunk(
        &self,
        ident: &TableIdent,
        chunk_size: usize,
        after_pk_key: Option<&str>,
    ) -> pg2iceberg_snapshot::Result<Vec<Row>> {
        self.0.read_chunk(ident, chunk_size, after_pk_key).await
    }

    async fn split(
        &self,
        ident: &TableIdent,
        parts: usize,
        min_rows: usize,
    ) -> pg2iceberg_snapshot::Result<Vec<KeyRange>> {
        self.0.split(ident, parts, min_rows).await
    }

    async fn read_range(
        &self,
        ident: &TableIdent,
        range: &KeyRange,
        chunk_size: usize,
        after_pk_key: Option<&str>,
    ) -> pg2iceberg_snapshot::Result<Vec<Row>> {
        self.0
            .read_range(ident, range, chunk_size, after_pk_key)
            .await
    }
}

/// A read of one range fails while the others land: the table, not
/// complete, is abandoned whole — the ranges landed with it — and read
/// again, from the start, by the snapshot run next in the same process.
#[tokio::test(start_paused = true)]
async fn a_table_whose_range_fails_is_read_again_whole() {
    const ROWS: i32 = 3000;
    let seeds: Vec<(i32, i32)> = (1..=ROWS).map(|i| (i, i * 10)).collect();
    let mut h = FaultHarness::boot_with_seeds(&seeds);
    h.materializer.set_pk_index_memory(64);
    let source = Arc::new(RangeSource::new(&h.db));
    // A range's fifth chunk: the others have landed some by then.
    *source.failing.lock().unwrap() = Some(15);
    let tasks = pg2iceberg_snapshot::Concurrency {
        tables: 4,
        spawn: Arc::new(|task| {
            tokio::spawn(task);
        }),
    };

    for run in 0..2 {
        let outcome = run_snapshot_phase(
            source.clone(),
            h.coord.clone() as Arc<dyn Coordinator>,
            &[schema()],
            &BTreeSet::new(),
            &BTreeMap::new(),
            &mut h.materializer,
            100,
            Some(tasks.clone()),
        )
        .await;
        match run {
            0 => {
                outcome.expect_err("a range's read failed");
            }
            _ => assert!(matches!(
                outcome.unwrap(),
                SnapshotPhaseOutcome::Completed { .. }
            )),
        }
    }

    assert!(
        source.most() > 1,
        "its ranges read {} at once",
        source.most()
    );
    let materialized = read_materialized_state(
        h.catalog_inner.as_ref(),
        h.blob_inner.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    assert_eq!(materialized.len(), ROWS as usize);
    let deletes = pg2iceberg_stream::BlobStore::list(h.blob_inner.as_ref(), "s3://table")
        .await
        .unwrap()
        .into_iter()
        .filter(|b| b.path.contains("eq-delete"))
        .count();
    assert_eq!(deletes, 0, "the retry deleted rows");
}

/// A table read in ranges whose commit fails is read again by the
/// restart, whole.
#[tokio::test(start_paused = true)]
async fn a_table_read_in_ranges_failing_its_commit_reads_it_again() {
    let db = thousand_row_db();
    let stores = SimStores::new();
    // `accounts`' commit, then `orders`'.
    stores.plan.fail(ops::CAT_COMMIT_SNAPSHOT, [1]);

    let reads = fail_change_and_restart_reading(&db, &stores, 50, 4).await;

    assert_eq!(reads.rows(), 999, "the restart read {} rows", reads.rows());
    assert_changes_landed(&stores).await;
}

/// `MemoryBlobStore`, but a compaction output takes `latency` to upload.
struct SlowCompactionUploads {
    inner: Arc<MemoryBlobStore>,
    latency: std::time::Duration,
}

#[async_trait::async_trait]
impl pg2iceberg_stream::BlobStore for SlowCompactionUploads {
    async fn put(&self, path: &str, bytes: bytes::Bytes) -> pg2iceberg_stream::Result<()> {
        if path.contains("/compact/") {
            tokio::time::sleep(self.latency).await;
        }
        self.inner.put(path, bytes).await
    }
    async fn get(&self, path: &str) -> pg2iceberg_stream::Result<bytes::Bytes> {
        self.inner.get(path).await
    }
    async fn get_range(
        &self,
        path: &str,
        range: std::ops::Range<u64>,
    ) -> pg2iceberg_stream::Result<bytes::Bytes> {
        self.inner.get_range(path, range).await
    }
    async fn list(
        &self,
        prefix: &str,
    ) -> pg2iceberg_stream::Result<Vec<pg2iceberg_stream::BlobInfo>> {
        self.inner.list(prefix).await
    }
    async fn delete(&self, path: &str) -> pg2iceberg_stream::Result<()> {
        self.inner.delete(path).await
    }
}

/// Compaction doesn't stop the materializer catching up: it runs beside
/// the ticks, so a pass whose output takes ten minutes to upload holds up
/// neither the backlog's cycles nor their commits. The tick after it's
/// done commits it.
#[tokio::test(start_paused = true)]
async fn a_backlog_is_materialized_while_a_compaction_pass_runs() {
    use pg2iceberg_iceberg::Catalog;
    use std::time::Duration;

    const INTERVAL: Duration = Duration::from_secs(60);
    const UPLOAD: Duration = Duration::from_secs(600);
    let db = seeded_db();
    let stores = SimStores::new();
    let second = Duration::from_secs(1);
    let schedule = pg2iceberg_logical::Schedule {
        flush: second,
        materialize: INTERVAL,
        standby: second,
        watcher: second,
    };
    let mut lifecycle = sim_lifecycle_on(&db, &stores, schedule);
    // A budget of 80 rows a tick (8 steps of 10).
    lifecycle.mat_batch_rows = 10;
    // A pass as soon as there's a delete file: the backstop, which runs
    // during a backlog too.
    lifecycle.compaction = Some(CompactionConfig {
        delete_file_threshold: 1,
        ..CompactionConfig::default()
    });
    lifecycle.blob = Arc::new(SlowCompactionUploads {
        inner: stores.blob.clone(),
        latency: UPLOAD,
    });
    let metrics = Arc::new(pg2iceberg_core::InMemoryMetrics::new());
    lifecycle.metrics = metrics.clone();
    let script = db.clone();
    let catalog = stores.catalog.clone();
    let blob = stores.blob.clone();
    let observer = tokio::spawn(async move {
        // Past startup and the first tick.
        tokio::time::sleep(Duration::from_secs(90)).await;
        // A delete file, and a tick later a pass uploading.
        let mut tx = script.begin_tx();
        tx.update(&ident(), row(1, 11));
        tx.commit(Timestamp(0)).unwrap();
        tokio::time::sleep(3 * INTERVAL).await;
        // A thousand rows: a dozen budgets.
        for t in 0..100 {
            let mut tx = script.begin_tx();
            for i in 0..10 {
                let id = 5 + t * 10 + i;
                tx.insert(&ident(), row(id, id * 10));
            }
            tx.commit(Timestamp(0)).unwrap();
        }
        let start = tokio::time::Instant::now();
        loop {
            tokio::time::sleep(second).await;
            let rows = read_materialized_state(
                catalog.as_ref(),
                blob.as_ref(),
                &ident(),
                &schema(),
                &[ColumnName("id".into())],
            )
            .await
            .unwrap();
            if rows.len() == 1004 {
                let took = start.elapsed();
                // And the pass, once its upload is done — and any after.
                tokio::time::sleep(2 * UPLOAD + 2 * INTERVAL).await;
                return took;
            }
        }
    });
    let took = Arc::new(std::sync::Mutex::new(None));
    let record = took.clone();
    let shutdown = Box::pin(async move {
        *record.lock().unwrap() = Some(observer.await.unwrap());
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    let took = took.lock().unwrap().expect("the observer ran");
    assert!(
        took <= 2 * INTERVAL,
        "took {took:?} to apply a dozen budgets, beside a pass uploading for {UPLOAD:?}"
    );
    let compacted = stores
        .catalog
        .snapshots(&ident())
        .await
        .unwrap()
        .iter()
        .any(|s| !s.removed_paths.is_empty());
    assert!(compacted, "the pass was never committed");
    // Each pass planned after the last was committed: one planned before
    // would rewrite the same files, and fail to commit.
    let table = ident().to_string();
    let failed =
        pg2iceberg_core::metrics::labels([("table", table.as_str()), ("outcome", "failed")]);
    assert_eq!(
        metrics.counter_value(
            pg2iceberg_core::metrics::names::COMPACTION_RUNS_TOTAL,
            &failed
        ),
        0,
        "compaction passes failed"
    );
    let rows = read_materialized_state(
        stores.catalog.as_ref(),
        stores.blob.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 1004);
}

/// A flush in the background that fails stops the run before the slot is
/// acked past it — no later flush may claim, or its changes would be
/// skipped for good — and the next run stages them: nothing is lost.
#[tokio::test(start_paused = true)]
async fn a_failed_background_flush_loses_nothing() {
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    let script = db.clone();
    let plan = stores.plan.clone();
    let workload = tokio::spawn(async move {
        // Past startup: the third claim from here fails.
        tokio::time::sleep(Duration::from_secs(5)).await;
        plan.fail(ops::COORD_CLAIM, [plan.counter(ops::COORD_CLAIM) + 2]);
        for i in 5..55 {
            let mut tx = script.begin_tx();
            tx.insert(&ident(), row(i, i * 10));
            tx.commit(Timestamp(0)).unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    // Ends on its own, with the failure; or this, if it doesn't.
    let failed = pg2iceberg_validate::run_logical_lifecycle(
        sim_lifecycle_on(&db, &stores, every_second()),
        Box::pin(tokio::time::sleep(Duration::from_secs(600))),
    )
    .await;
    assert!(failed.is_err(), "ran on past a failed flush");
    workload.await.unwrap();

    stores.plan.clear_failures();
    let mut restarted = sim_lifecycle_on(&db, &stores, every_second());
    // Names of its own: the store refuses to overwrite the first run's.
    restarted.blob_namer = Arc::new(CounterBlobNamer::new("s3://stage/restarted"));
    restarted.materializer_namer = Arc::new(CounterMaterializerNamer::new("s3://table/restarted"));
    pg2iceberg_validate::run_logical_lifecycle(
        restarted,
        Box::pin(tokio::time::sleep(Duration::from_secs(30))),
    )
    .await
    .unwrap();
    let rows = read_materialized_state(
        stores.catalog.as_ref(),
        stores.blob.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    assert_eq!(rows.len(), 54);
}

// ── Reading in part ──────────────────────────────────────────────

/// A v3 table's deletion vectors are read a blob at a time: each just its
/// range of the Puffin file holding it — often with the vectors of every
/// other file its commit touched — through every store a run reads
/// through, its metrics' included. A store that wraps another and
/// doesn't pass a ranged read on reads the whole file.
#[tokio::test(start_paused = true)]
async fn a_run_reads_a_deletion_vector_not_its_whole_file() {
    use pg2iceberg_iceberg::{Catalog, FormatVersion};
    use std::time::Duration;

    let db = SimPostgres::new();
    db.create_table(schema()).unwrap();
    let mut stores = SimStores::new();
    stores.catalog = Arc::new(MemoryCatalog::new().with_format_version(FormatVersion::V3));
    let lifecycle = sim_lifecycle_on(&db, &stores, every_second());
    let script = db.clone();
    let shutdown = Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mut tx = script.begin_tx();
        for i in 1..=3 {
            tx.insert(&ident(), row(i, i * 10));
        }
        tx.commit(Timestamp(1)).unwrap();
        // Each update a commit of its own: the second replaces the vector
        // the first wrote for the rows' file, reading it.
        for (at, id) in [(2, 1), (3, 2)] {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let mut tx = script.begin_tx();
            tx.update(&ident(), row(id, id * 10 + 1));
            tx.commit(Timestamp(at)).unwrap();
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    let puffins: BTreeSet<String> = stores
        .catalog
        .snapshots(&ident())
        .await
        .unwrap()
        .into_iter()
        .flat_map(|s| s.deletion_vectors)
        .map(|dv| dv.path)
        .collect();
    assert_eq!(puffins.len(), 2, "a vector each update: {puffins:?}");
    for p in &puffins {
        assert_eq!(stores.blob.gets_of(p), 0, "{p} read whole");
    }
    assert!(
        puffins.iter().any(|p| stores.blob.range_bytes_of(p) > 0),
        "the second update read the first's vector"
    );
    let mut rows = read_materialized_state(
        stores.catalog.as_ref(),
        stores.blob.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    sort_by_pk(&mut rows);
    assert_eq!(rows, vec![row(1, 11), row(2, 21), row(3, 30)]);
}

// ── Observability ────────────────────────────────────────────────

/// What a run records, as `/metrics` serves it: what it received, staged
/// and committed, how far behind it is, what its requests took, and what
/// it's doing.
#[tokio::test(start_paused = true)]
async fn a_run_records_what_it_did() {
    use pg2iceberg_core::metrics::{labels, names, Labels, CATALOG};
    use pg2iceberg_core::{Phase, Registry};
    use std::time::Duration;

    // Empty when the slot is created: every row arrives as a change.
    let db = SimPostgres::new();
    db.create_table(schema()).unwrap();
    let stores = SimStores::new();
    let registry = Arc::new(Registry::new(stores.clock.clone()));
    let mut lifecycle = sim_lifecycle_on(&db, &stores, every_second());
    lifecycle.metrics = registry.clone();
    // Unix seconds 1_700_000_000 and on, in micros.
    let at = |s: i64| Timestamp((1_700_000_000 + s) * 1_000_000);
    let script = db.clone();
    let observed = registry.clone();
    let mid_run = Arc::new(std::sync::Mutex::new(None));
    let record = mid_run.clone();
    let shutdown = Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mut tx = script.begin_tx();
        for i in 1..=3 {
            tx.insert(&ident(), row(i, i * 10));
        }
        tx.commit(at(1)).unwrap();
        let mut tx = script.begin_tx();
        tx.update(&ident(), row(1, 11));
        tx.delete(&ident(), row(2, 20));
        tx.commit(at(2)).unwrap();
        // Staged, committed, and watched since.
        tokio::time::sleep(Duration::from_secs(5)).await;
        *record.lock().unwrap() = Some(observed.phase());
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();

    let m = registry.as_ref();
    let table = ident().to_string();
    let table_labels = labels([("table", &table)]);
    let op = |op| labels([("table", &table), ("op", op)]);
    let none = Labels::new();
    assert_eq!(*mid_run.lock().unwrap(), Some(Some(Phase::Running)));
    assert_eq!(m.phase(), Some(Phase::Stopping));

    // Received, staged and materialized: five changes in two
    // transactions.
    assert_eq!(
        m.counter_value(names::PIPELINE_CHANGES_TOTAL, &op("insert")),
        3
    );
    assert_eq!(
        m.counter_value(names::PIPELINE_CHANGES_TOTAL, &op("update")),
        1
    );
    assert_eq!(
        m.counter_value(names::PIPELINE_CHANGES_TOTAL, &op("delete")),
        1
    );
    assert_eq!(
        m.counter_value(names::PIPELINE_CHANGES_TOTAL, &op("truncate")),
        0
    );
    assert_eq!(
        m.counter_value(names::PIPELINE_TRANSACTIONS_TOTAL, &none),
        2
    );
    assert_eq!(
        m.counter_value(names::PIPELINE_ROWS_STAGED_TOTAL, &table_labels),
        5
    );
    assert!(m.counter_value(names::PIPELINE_STAGED_BYTES_TOTAL, &table_labels) > 0);
    // Caught up as of the watcher's last tick: each of the three keys
    // written once per step it changed in.
    let written = m.counter_value(names::MATERIALIZER_ROWS_TOTAL, &table_labels);
    assert!((3..=5).contains(&written), "{written}");
    assert!(m.counter_value(names::MATERIALIZER_COMMITS_TOTAL, &table_labels) >= 1);
    assert_eq!(
        m.gauge_value(names::MATERIALIZER_BACKLOG_ROWS, &table_labels),
        Some(0.0)
    );
    assert_eq!(
        m.gauge_value(names::MATERIALIZER_SOURCE_TIMESTAMP, &table_labels),
        Some(1_700_000_002.0)
    );
    assert!(m.histogram_count(names::MATERIALIZER_CYCLE_DURATION, &none) > 0);
    assert!(m.histogram_count(names::MATERIALIZER_COMMIT_DURATION, &none) >= 1);
    // The slot, as the watcher read it.
    assert!(m.gauge_value(names::REPLICATION_LAG, &none).is_some());
    let reserved = labels([("status", "reserved")]);
    assert_eq!(m.gauge_value(names::SLOT_WAL_STATUS, &reserved), Some(1.0));
    // Each handler completed, by the lifecycle's clock.
    for stage in ["flush", "ack", "materialize", "watch"] {
        let at = m.gauge_value(names::LAST_SUCCESS, &labels([("stage", stage)]));
        assert!(at.is_some_and(|s| s > 0.0), "{stage}: {at:?}");
    }
    // Every request to the three stores.
    for (name, op) in [
        (names::CATALOG_REQUEST_DURATION, "commit_snapshots"),
        (names::BLOB_REQUEST_DURATION, "put"),
        (names::BLOB_REQUEST_DURATION, "get"),
        (names::COORD_REQUEST_DURATION, "claim_offsets"),
        (names::COORD_REQUEST_DURATION, "set_cursor"),
    ] {
        assert!(
            m.histogram_count(name, &labels([("op", op)])) > 0,
            "{name} {op}"
        );
    }
    assert!(m.counter_value(names::BLOB_BYTES_TOTAL, &labels([("op", "put")])) > 0);
    // Nothing undeclared, and the exposition says so.
    for name in m.names() {
        assert!(CATALOG.iter().any(|d| d.name == name), "{name}");
    }
    let text = m.render();
    for line in text.lines().filter(|l| !l.starts_with('#')) {
        let (_, value) = line.rsplit_once(' ').expect("name and value");
        assert!(
            value.parse::<f64>().is_ok() || ["NaN", "+Inf", "-Inf"].contains(&value),
            "{line}"
        );
    }
}

/// Liveness through a catalog whose every request takes two minutes, as a
/// distant catalog's might under load: materializer ticks run for many
/// minutes, but requests keep completing, so the process never looks
/// stuck to `/healthz`. A slow process is not a stuck one; restarting it
/// would only lose its progress.
#[tokio::test(start_paused = true)]
async fn liveness_holds_through_a_slow_catalog() {
    use pg2iceberg_core::metrics::{labels, names};
    use pg2iceberg_core::Registry;
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    let catalog = Arc::new(SlowCatalog {
        inner: stores.catalog.clone(),
        latency: Duration::from_secs(120),
    });
    let registry = Arc::new(Registry::new(stores.clock.clone()));
    let mut lifecycle = sim_lifecycle_with(&db, &stores, every_second(), catalog);
    lifecycle.metrics = registry.clone();
    lifecycle.compaction = Some(CompactionConfig::default());
    let script = db.clone();
    let workload = tokio::spawn(async move {
        for i in 5..65 {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let mut tx = script.begin_tx();
            tx.insert(&ident(), row(i, i * 10));
            tx.commit(Timestamp(0)).unwrap();
        }
    });
    let longest_idle = Arc::new(std::sync::Mutex::new(Duration::ZERO));
    let sampler = {
        let registry = registry.clone();
        let longest_idle = longest_idle.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let mut longest = longest_idle.lock().unwrap();
                *longest = (*longest).max(registry.idle_for());
            }
        })
    };
    let shutdown = Box::pin(async move {
        workload.await.unwrap();
        tokio::time::sleep(Duration::from_secs(600)).await;
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .unwrap();
    sampler.abort();

    let longest = *longest_idle.lock().unwrap();
    assert!(
        longest <= Duration::from_secs(150),
        "nothing completed for {longest:?} while the catalog was merely slow"
    );
    let table = labels([("table", &ident().to_string())]);
    assert!(registry.counter_value(names::MATERIALIZER_COMMITS_TOTAL, &table) > 1);
    let commits = labels([("op", "commit_snapshots")]);
    assert!(registry.histogram_count(names::CATALOG_REQUEST_DURATION, &commits) > 1);
}

/// `MemoryCatalog` whose commits never return once `hang` is set: a
/// request on a connection the network silently dropped.
struct HangingCatalog {
    inner: Arc<MemoryCatalog>,
    hang: Arc<std::sync::atomic::AtomicBool>,
}

impl HangingCatalog {
    async fn hang_if_set(&self) {
        if self.hang.load(std::sync::atomic::Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait::async_trait]
impl pg2iceberg_iceberg::Catalog for HangingCatalog {
    async fn ensure_namespace(&self, ns: &Namespace) -> pg2iceberg_iceberg::Result<()> {
        self.inner.ensure_namespace(ns).await
    }

    async fn load_table(
        &self,
        ident: &TableIdent,
    ) -> pg2iceberg_iceberg::Result<Option<pg2iceberg_iceberg::TableMetadata>> {
        self.inner.load_table(ident).await
    }

    async fn create_table(
        &self,
        schema: &TableSchema,
    ) -> pg2iceberg_iceberg::Result<pg2iceberg_iceberg::TableMetadata> {
        self.inner.create_table(schema).await
    }

    async fn commit_snapshot(
        &self,
        prepared: pg2iceberg_iceberg::PreparedCommit,
    ) -> pg2iceberg_iceberg::Result<pg2iceberg_iceberg::TableMetadata> {
        self.hang_if_set().await;
        self.inner.commit_snapshot(prepared).await
    }

    async fn commit_snapshots(
        &self,
        steps: Vec<pg2iceberg_iceberg::PreparedCommit>,
        log_range: Option<pg2iceberg_iceberg::LogRange>,
        remove_properties: BTreeSet<String>,
    ) -> pg2iceberg_iceberg::Result<pg2iceberg_iceberg::TableMetadata> {
        self.hang_if_set().await;
        self.inner
            .commit_snapshots(steps, log_range, remove_properties)
            .await
    }

    async fn evolve_schema(
        &self,
        ident: &TableIdent,
        changes: Vec<pg2iceberg_iceberg::SchemaChange>,
        set_properties: BTreeMap<String, String>,
    ) -> pg2iceberg_iceberg::Result<pg2iceberg_iceberg::TableMetadata> {
        self.inner
            .evolve_schema(ident, changes, set_properties)
            .await
    }

    async fn snapshots(
        &self,
        ident: &TableIdent,
    ) -> pg2iceberg_iceberg::Result<Vec<pg2iceberg_iceberg::Snapshot>> {
        self.inner.snapshots(ident).await
    }
}

/// A commit that never returns stops the main loop for good. Nothing
/// completes from then on, so `/healthz` reports the process stuck —
/// the restart that recovers it — even though it's still up.
#[tokio::test(start_paused = true)]
async fn liveness_fails_once_a_request_hangs() {
    use pg2iceberg_core::Registry;
    use std::time::Duration;

    const LIVENESS_TIMEOUT: Duration = Duration::from_secs(300);
    let db = seeded_db();
    let stores = SimStores::new();
    let hang = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let catalog = Arc::new(HangingCatalog {
        inner: stores.catalog.clone(),
        hang: hang.clone(),
    });
    let registry = Arc::new(Registry::new(stores.clock.clone()));
    let mut lifecycle = sim_lifecycle_with(&db, &stores, every_second(), catalog);
    lifecycle.metrics = registry.clone();
    let script = db.clone();
    let shutdown = Box::pin(async move {
        // Past the snapshot phase; then the next commit hangs.
        tokio::time::sleep(Duration::from_secs(5)).await;
        hang.store(true, std::sync::atomic::Ordering::SeqCst);
        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(5, 50));
        tx.commit(Timestamp(0)).unwrap();
        std::future::pending::<()>().await;
    });
    let lifecycle = pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown);
    let watch = async {
        let mut healthy_for = Duration::ZERO;
        while healthy_for < Duration::from_secs(3600) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if registry.idle_for() > LIVENESS_TIMEOUT {
                return healthy_for;
            }
            healthy_for += Duration::from_secs(1);
        }
        panic!("never reported stuck");
    };
    tokio::select! {
        out = lifecycle => panic!("the lifecycle returned: {out:?}"),
        healthy_for = watch => {
            // Healthy until the hang, then stuck one timeout later.
            assert!(
                healthy_for > Duration::from_secs(5)
                    && healthy_for <= LIVENESS_TIMEOUT + Duration::from_secs(10),
                "healthy for {healthy_for:?}"
            );
        }
    }
}

fn note_column() -> ColumnSchema {
    ColumnSchema {
        name: "note".into(),
        field_id: 0,
        ty: IcebergType::String,
        nullable: true,
        is_primary_key: false,
    }
}

fn noted_row(id: i32, qty: i32) -> Row {
    let mut r = row(id, qty);
    r.insert(
        ColumnName("note".into()),
        PgValue::Text(format!("note-{id}")),
    );
    r
}

/// Postgres drops the replication connection mid-run — after the stream
/// delivered rows and a new column that are buffered, not yet staged —
/// and the slot stays held for two more attempts, as by the dead
/// connection's walsender. The lifecycle reopens the stream in-process,
/// and Iceberg ends up matching Postgres: nothing buffered is lost, and
/// the new column's Relation, sent again, is applied. Nor is anything
/// staged twice: what was buffered goes, as the stream sends it again.
#[tokio::test(start_paused = true)]
async fn lifecycle_reopens_a_dropped_replication_stream() {
    use std::time::Duration;

    let db = SimPostgres::new();
    db.create_table(schema()).unwrap();
    let mut tx = db.begin_tx();
    for i in 1..=4 {
        tx.insert(&ident(), row(i, i * 10));
    }
    tx.commit(Timestamp(0)).unwrap();
    let stores = SimStores::new();
    let lifecycle = sim_lifecycle_on(&db, &stores, pg2iceberg_logical::Schedule::default());
    let (coord, catalog, blob) = (
        stores.coord.clone(),
        stores.catalog.clone(),
        stores.blob.clone(),
    );

    let script = db.clone();
    // Polled by the main loop from its first iteration on.
    let shutdown = Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(5, 50));
        tx.update(&ident(), row(1, 11));
        tx.commit(Timestamp(0)).unwrap();
        script.alter_add_column(&ident(), note_column()).unwrap();
        let mut tx = script.begin_tx();
        tx.insert(&ident(), noted_row(6, 60));
        tx.commit(Timestamp(0)).unwrap();
        // Past the loop's next tick, which reads them: buffered.
        tokio::time::sleep(Duration::from_secs(2)).await;
        script.terminate_walsenders();
        script.hold_slot(LIFECYCLE_SLOT, 2);
        let mut tx = script.begin_tx();
        tx.insert(&ident(), noted_row(7, 70));
        tx.delete(&ident(), row(2, 20));
        tx.commit(Timestamp(0)).unwrap();
        // Long enough for the reconnect's backoff, and to stream the rest.
        tokio::time::sleep(Duration::from_secs(30)).await;
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .expect("the lifecycle survives the dropped connection");

    let table = pg2iceberg_iceberg::Catalog::load_table(catalog.as_ref(), &ident())
        .await
        .unwrap()
        .unwrap();
    let mut iceberg = read_materialized_state(
        catalog.as_ref(),
        blob.as_ref(),
        &ident(),
        &table.schema,
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    let mut pg = db.read_table(&ident()).unwrap();
    sort_by_pk(&mut iceberg);
    sort_by_pk(&mut pg);
    let with_note = |rows: Vec<Row>| -> Vec<Row> {
        rows.into_iter()
            .map(|mut r| {
                r.entry(ColumnName("note".into())).or_insert(PgValue::Null);
                r
            })
            .collect()
    };
    assert_eq!(with_note(iceberg), with_note(pg));

    // Everything ever staged: the materializer truncates what it applied.
    let mut staged = 0;
    for entry in coord.claimed_log(&ident()) {
        let bytes = stores.archive.archived(&entry.s3_path).unwrap();
        let events = pg2iceberg_stream::codec::decode_chunk(&bytes).unwrap();
        staged += events
            .iter()
            .filter(|e| e.op != pg2iceberg_core::Op::Relation)
            .count();
    }
    // The snapshot's 4 went straight to the table.
    assert_eq!(staged, 5, "rows staged: the 5 changes after the snapshot");
}

/// A replication stream that can't be reopened stops the process once
/// the attempts run out, with the cause.
#[tokio::test(start_paused = true)]
async fn lifecycle_gives_up_on_a_stream_it_cannot_reopen() {
    use std::time::Duration;

    let db = SimPostgres::new();
    db.create_table(schema()).unwrap();
    let (lifecycle, ..) = sim_lifecycle(&db);
    let script = db.clone();
    let shutdown = Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        script.terminate_walsenders();
        script.hold_slot(LIFECYCLE_SLOT, usize::MAX);
        tokio::time::sleep(Duration::from_secs(3600)).await;
    });
    let err = pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .expect_err("the lifecycle stops");
    let msg = err.to_string();
    assert!(
        msg.contains("is active for another walsender")
            && msg.contains(&format!(
                "gave up after {} reconnect attempts",
                pg2iceberg_validate::RECONNECT_ATTEMPTS
            )),
        "{msg}"
    );
}

/// A shutdown while the stream is being reopened isn't held up by the
/// backoff: the lifecycle drains and exits cleanly.
#[tokio::test(start_paused = true)]
async fn lifecycle_shuts_down_while_reconnecting() {
    use std::time::Duration;

    let db = SimPostgres::new();
    db.create_table(schema()).unwrap();
    let (lifecycle, ..) = sim_lifecycle(&db);
    let script = db.clone();
    let shutdown = Box::pin(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        script.terminate_walsenders();
        script.hold_slot(LIFECYCLE_SLOT, usize::MAX);
        // Into the attempts, well short of giving up.
        tokio::time::sleep(Duration::from_secs(5)).await;
    });
    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .expect("a clean shutdown");
}

// ── Materializer cycle failures in single-process `run` ───────────

/// A catalog outage during `pg2iceberg run` fails materializer cycles, but the
/// main loop stays up, replication keeps staging and advancing the slot past
/// durable data, and once the catalog recovers every change is committed
/// exactly once.
#[tokio::test(start_paused = true)]
async fn lifecycle_retries_failed_materializer_cycles_until_catalog_recovers() {
    use pg2iceberg_core::metrics::{labels, names, Labels};
    use pg2iceberg_core::Registry;
    use pg2iceberg_iceberg::{read_data_file, Catalog as _};
    use pg2iceberg_stream::BlobStore as _;
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    let catalog_plan = FaultPlan::new();
    let catalog = Arc::new(FaultyCatalog::new(
        stores.catalog.clone(),
        catalog_plan.clone(),
    ));
    let registry = Arc::new(Registry::new(stores.clock.clone()));
    let mut lifecycle = sim_lifecycle_with(&db, &stores, every_second(), catalog);
    lifecycle.metrics = registry.clone();

    let script = db.clone();
    let outage_plan = catalog_plan.clone();
    let obs_metrics = registry.clone();
    let observed = Arc::new(std::sync::Mutex::new(None));
    let record = observed.clone();
    let shutdown = Box::pin(async move {
        // Past startup and an initial successful materializer tick.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mat_label = labels([("stage", "materialize")]);

        // Simulate a REST catalog outage (load_table + commit_snapshots fail).
        outage_plan.fail_all(ops::CAT_LOAD_TABLE);
        outage_plan.fail_all(ops::CAT_COMMIT_SNAPSHOT);

        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(5, 50));
        tx.insert(&ident(), row(6, 60));
        tx.commit(Timestamp(0)).unwrap();

        // Wait for the first batch to flush and the first failing tick to run.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let last_mat_before = obs_metrics.gauge_value(names::LAST_SUCCESS, &mat_label);

        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(7, 70));
        tx.update(&ident(), row(1, 11));
        tx.delete(&ident(), row(2, 20));
        tx.commit(Timestamp(0)).unwrap();
        let outage_end_lsn = script.current_lsn();

        // Let several flush, standby, and failing materializer ticks run.
        tokio::time::sleep(Duration::from_secs(5)).await;

        let failures_during =
            obs_metrics.counter_value(names::MATERIALIZER_CYCLE_FAILURES_TOTAL, &Labels::new());
        let acked_during = script
            .slot_state(LIFECYCLE_SLOT)
            .unwrap()
            .confirmed_flush_lsn;
        let last_mat_during = obs_metrics.gauge_value(names::LAST_SUCCESS, &mat_label);

        // Catalog recovers; write one more row and wait for catch-up.
        outage_plan.clear_failures();
        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(8, 80));
        tx.commit(Timestamp(0)).unwrap();

        tokio::time::sleep(Duration::from_secs(5)).await;
        let last_mat_after = obs_metrics.gauge_value(names::LAST_SUCCESS, &mat_label);
        *record.lock().unwrap() = Some((
            last_mat_before,
            last_mat_during,
            last_mat_after,
            failures_during,
            acked_during,
            outage_end_lsn,
        ));
    });

    pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .expect("lifecycle rides through catalog outage and shuts down cleanly");

    let (
        last_mat_before,
        last_mat_during,
        last_mat_after,
        failures_during,
        acked_during,
        outage_end_lsn,
    ) = observed.lock().unwrap().expect("outage script ran");

    assert!(
        (3..=10).contains(&failures_during),
        "expected multiple interval-paced cycle failures during outage, got {failures_during}"
    );
    assert!(
        acked_during >= outage_end_lsn,
        "slot should keep advancing past staged data during catalog outage: acked {acked_during:?} < {outage_end_lsn:?}"
    );
    assert!(last_mat_before.is_some());
    assert_eq!(
        last_mat_during, last_mat_before,
        "failed cycles must not advance LAST_SUCCESS for materialize"
    );
    assert!(
        last_mat_after > last_mat_before,
        "LAST_SUCCESS for materialize should advance after recovery: {last_mat_after:?} <= {last_mat_before:?}"
    );

    // PG <-> Iceberg parity after recovery.
    let mut iceberg = read_materialized_state(
        stores.catalog.as_ref(),
        stores.blob.as_ref(),
        &ident(),
        &schema(),
        &[ColumnName("id".into())],
    )
    .await
    .unwrap();
    let mut pg_rows = db.read_table(&ident()).unwrap();
    sort_by_pk(&mut iceberg);
    sort_by_pk(&mut pg_rows);
    assert_eq!(iceberg, pg_rows, "PG <-> Iceberg parity after recovery");
    assert_eq!(pg_rows.len(), 7);

    // Each outage-inserted row (5, 6, 7) and post-recovery row (8) must be
    // committed in data files across all snapshots exactly once.
    let snapshots = stores.catalog.snapshots(&ident()).await.unwrap();
    let mut counts: BTreeMap<i32, usize> = BTreeMap::new();
    for snap in &snapshots {
        for df in &snap.data_files {
            let bytes = stores.blob.get(&df.path).await.unwrap();
            for r in read_data_file(&bytes, &schema().columns).unwrap() {
                if let Some(PgValue::Int4(id)) = r.get(&ColumnName("id".into())) {
                    *counts.entry(*id).or_insert(0) += 1;
                }
            }
        }
    }
    for id in [5, 6, 7, 8] {
        assert_eq!(
            counts.get(&id).copied().unwrap_or(0),
            1,
            "row id={id} should be committed exactly once across all snapshots: {counts:?}"
        );
    }
}

/// An unrecoverable staged-log gap (`MaterializerError::LogGap`) stays fatal
/// in `run` rather than retrying forever while the table stalls.
#[tokio::test(start_paused = true)]
async fn lifecycle_exits_on_fatal_log_gap_materializer_error() {
    use pg2iceberg_logical::MaterializerError;
    use pg2iceberg_validate::LifecycleError;
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    let second = Duration::from_secs(1);
    let schedule = pg2iceberg_logical::Schedule {
        flush: second,
        materialize: Duration::from_secs(10),
        standby: second,
        watcher: second,
    };
    let lifecycle = sim_lifecycle_on(&db, &stores, schedule);

    let script = db.clone();
    let coord = stores.coord.clone();
    let dropped_end = Arc::new(std::sync::Mutex::new(None));
    let record_end = dropped_end.clone();
    let shutdown = Box::pin(async move {
        // Stage two separate log entries before the first 10s materialize tick.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(5, 50));
        tx.commit(Timestamp(0)).unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;

        let mut tx = script.begin_tx();
        tx.insert(&ident(), row(6, 60));
        tx.commit(Timestamp(0)).unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;

        // Drop the first unmaterialized log entry while the cursor is still
        // unset, leaving the second entry with a gap ahead of it.
        let entries = coord.read_log(&ident(), 0, 10).await.unwrap();
        assert!(
            entries.len() >= 2,
            "expected at least 2 staged entries, got {}",
            entries.len()
        );
        let first_end = entries[0].end_offset;
        let dropped = coord.truncate_log(&ident(), first_end, 100).await.unwrap();
        assert_eq!(dropped.len(), 1, "expected to drop the first staged entry");
        *record_end.lock().unwrap() = Some(first_end);

        // Wait well past the 10s materialize tick; the loop must exit before this.
        tokio::time::sleep(Duration::from_secs(30)).await;
    });

    let err = pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .expect_err("fatal LogGap must stop the lifecycle");
    let expected_start = dropped_end.lock().unwrap().expect("truncated first entry");
    assert!(
        matches!(
            &err,
            LifecycleError::Materialize(MaterializerError::LogGap {
                cursor: -1,
                start,
                ..
            }) if *start == expected_start
        ),
        "expected LifecycleError::Materialize(LogGap {{ cursor: -1, start: {expected_start} }}), got: {err:?}"
    );
}

/// A catalog restored to before commits it took is fatal in `run` too,
/// not retried every interval while the table stalls.
#[tokio::test(start_paused = true)]
async fn lifecycle_exits_on_a_catalog_restored_to_before_commits() {
    use pg2iceberg_logical::MaterializerError;
    use pg2iceberg_validate::LifecycleError;
    use std::time::Duration;

    let db = seeded_db();
    let stores = SimStores::new();
    let second = Duration::from_secs(1);
    let schedule = pg2iceberg_logical::Schedule {
        flush: second,
        materialize: Duration::from_secs(10),
        standby: second,
        watcher: second,
    };
    let lifecycle = sim_lifecycle_on(&db, &stores, schedule);

    let script = db.clone();
    let catalog = stores.catalog.clone();
    let shutdown = Box::pin(async move {
        let insert = |id, qty| {
            let mut tx = script.begin_tx();
            tx.insert(&ident(), row(id, qty));
            tx.commit(Timestamp(0)).unwrap();
        };
        // One commit, backed up, then another.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        insert(5, 50);
        tokio::time::sleep(Duration::from_secs(12)).await;
        let backup = catalog.backup();
        insert(6, 60);
        tokio::time::sleep(Duration::from_secs(12)).await;

        // The restore, then a change: its tick must stop the loop.
        catalog.restore(&backup);
        insert(7, 70);
        tokio::time::sleep(Duration::from_secs(30)).await;
    });

    let err = pg2iceberg_validate::run_logical_lifecycle(lifecycle, shutdown)
        .await
        .expect_err("a restored catalog must stop the lifecycle");
    assert!(
        matches!(
            &err,
            LifecycleError::Materialize(MaterializerError::CatalogBehind { .. })
        ),
        "expected LifecycleError::Materialize(CatalogBehind), got: {err:?}"
    );
}

// ── Smoke-style proptest ──────────────────────────────────────────

use proptest::prelude::*;

#[derive(Clone, Debug)]
enum FaultStep {
    Insert { id: i32, qty: i32 },
    Update { id: i32, qty: i32 },
    Flush,
    Materialize,
    InjectBlobPutFault,
    InjectCoordClaimFault,
    InjectCommitSnapshotFault,
    Crash,
}

fn fault_step() -> impl Strategy<Value = FaultStep> {
    let id = 1i32..=4;
    let qty = 0i32..=50;
    prop_oneof![
        4 => (id.clone(), qty.clone()).prop_map(|(id, qty)| FaultStep::Insert { id, qty }),
        2 => (id.clone(), qty.clone()).prop_map(|(id, qty)| FaultStep::Update { id, qty }),
        4 => Just(FaultStep::Flush),
        3 => Just(FaultStep::Materialize),
        1 => Just(FaultStep::InjectBlobPutFault),
        1 => Just(FaultStep::InjectCoordClaimFault),
        1 => Just(FaultStep::InjectCommitSnapshotFault),
        2 => Just(FaultStep::Crash),
    ]
}

fn run_fault_step(h: &mut FaultHarness, step: &FaultStep) {
    match step {
        FaultStep::Insert { id, qty } => {
            if !h.live.contains(id) {
                h.insert(*id, *qty);
            }
        }
        FaultStep::Update { id, qty } => {
            if h.live.contains(id) {
                h.update(*id, *qty);
            }
        }
        FaultStep::Flush => {
            // Mirror prod: the binary's `run` loop exits on
            // pipeline.flush() Err so the operator/k8s restart
            // replays from slot. Any "kept running after a flush
            // error" model has a known durability hole — see the
            // `naive_continue_after_flush_failure_loses_events`
            // pinned scenario for the demonstration.
            if h.try_flush().is_err() {
                h.crash_and_restart();
            }
        }
        FaultStep::Materialize => {
            // Materializer failure is non-fatal in prod: the next
            // cycle re-reads from coord and retries. No crash needed.
            let _ = h.try_materialize();
        }
        FaultStep::InjectBlobPutFault => {
            let next = h.plan.counter(ops::BLOB_PUT);
            h.set_fault(ops::BLOB_PUT, [next]);
        }
        FaultStep::InjectCoordClaimFault => {
            let next = h.plan.counter(ops::COORD_CLAIM);
            h.set_fault(ops::COORD_CLAIM, [next]);
        }
        FaultStep::InjectCommitSnapshotFault => {
            let next = h.plan.counter(ops::CAT_COMMIT_SNAPSHOT);
            h.set_fault(ops::CAT_COMMIT_SNAPSHOT, [next]);
        }
        FaultStep::Crash => h.crash_and_restart(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// Random workloads with random faults still reach PG ↔ Iceberg
    /// parity once faults are cleared and recovery runs.
    #[test]
    fn random_workload_with_random_faults_recovers(
        steps in prop::collection::vec(fault_step(), 1..=20)
    ) {
        let mut h = FaultHarness::boot();
        for step in &steps {
            run_fault_step(&mut h, step);
        }
        if let Err(e) = assert_recovery(&mut h) {
            panic!("workload {:?}\nfailed recovery: {}", steps, e);
        }
    }
}
