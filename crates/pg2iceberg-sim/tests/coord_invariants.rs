//! Invariant tests for `MemoryCoordinator`.
//!
//! These tests pin behaviors that any correct `Coordinator` impl must satisfy
//! — the future PG impl will be tested against the same suite via a shared
//! `coord_conformance` test crate.

use pg2iceberg_coord::{
    schema::CoordSchema, CommitBatch, CoordError, Coordinator, OffsetClaim, StagedLogSize,
};
use pg2iceberg_core::{Lsn, Namespace, TableIdent, WorkerId};
use pg2iceberg_sim::{clock::TestClock, coord::MemoryCoordinator};
use pollster::block_on;
use std::sync::Arc;
use std::time::Duration;

fn ident(name: &str) -> TableIdent {
    TableIdent {
        namespace: Namespace(vec!["public".into()]),
        name: name.into(),
    }
}

fn coord_at_t0() -> (MemoryCoordinator, TestClock) {
    let clock = TestClock::at(0);
    let arc: Arc<dyn pg2iceberg_core::Clock> = Arc::new(clock.clone());
    (
        MemoryCoordinator::new(CoordSchema::default_name(), arc),
        clock,
    )
}

fn claim(table: &str, n: u64, path: &str) -> OffsetClaim {
    OffsetClaim {
        table: ident(table),
        record_count: n,
        byte_size: 100,
        s3_path: path.into(),
    }
}

// ---------- claim_offsets atomicity & monotonicity ----------

#[test]
fn empty_batch_returns_receipt_with_no_grants() {
    let (c, _) = coord_at_t0();
    let r = block_on(c.claim_offsets(&CommitBatch {
        claims: vec![],
        flushable_lsn: Lsn(42),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    assert_eq!(r.flushable_lsn, Lsn(42));
    assert!(r.grants.is_empty());
}

#[test]
fn first_claim_starts_at_zero_and_grants_match() {
    let (c, _) = coord_at_t0();
    let r = block_on(c.claim_offsets(&CommitBatch {
        claims: vec![claim("a", 5, "s3://a/0.parquet")],
        flushable_lsn: Lsn(100),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    assert_eq!(r.flushable_lsn, Lsn(100));
    assert_eq!(r.grants.len(), 1);
    assert_eq!(r.grants[0].start_offset, 0);
    assert_eq!(r.grants[0].end_offset, 5);
    assert_eq!(r.grants[0].s3_path, "s3://a/0.parquet");
}

#[test]
fn successive_claims_form_contiguous_offset_ranges() {
    let (c, _) = coord_at_t0();
    block_on(c.claim_offsets(&CommitBatch {
        claims: vec![claim("a", 3, "p0")],
        flushable_lsn: Lsn(1),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    let r = block_on(c.claim_offsets(&CommitBatch {
        claims: vec![claim("a", 7, "p1")],
        flushable_lsn: Lsn(2),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    assert_eq!(r.grants[0].start_offset, 3);
    assert_eq!(r.grants[0].end_offset, 10);
}

#[test]
fn batches_with_multiple_tables_assign_independently() {
    let (c, _) = coord_at_t0();
    let r = block_on(c.claim_offsets(&CommitBatch {
        claims: vec![claim("a", 4, "pa"), claim("b", 6, "pb")],
        flushable_lsn: Lsn(1),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    let by_table: std::collections::BTreeMap<_, _> = r
        .grants
        .iter()
        .map(|g| (g.table.name.clone(), (g.start_offset, g.end_offset)))
        .collect();
    assert_eq!(by_table.get("a"), Some(&(0, 4)));
    assert_eq!(by_table.get("b"), Some(&(0, 6)));
}

#[test]
fn multiple_claims_for_same_table_in_one_batch_chain_offsets() {
    // Per-batch totals are aggregated; the running offset is carried
    // across claims in input order.
    let (c, _) = coord_at_t0();
    let r = block_on(c.claim_offsets(&CommitBatch {
        claims: vec![
            claim("a", 2, "p0"),
            claim("a", 3, "p1"),
            claim("a", 1, "p2"),
        ],
        flushable_lsn: Lsn(1),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    assert_eq!(r.grants[0].start_offset, 0);
    assert_eq!(r.grants[0].end_offset, 2);
    assert_eq!(r.grants[1].start_offset, 2);
    assert_eq!(r.grants[1].end_offset, 5);
    assert_eq!(r.grants[2].start_offset, 5);
    assert_eq!(r.grants[2].end_offset, 6);
}

#[test]
fn read_log_filters_by_offset_and_orders_ascending() {
    let (c, _) = coord_at_t0();
    block_on(c.claim_offsets(&CommitBatch {
        claims: vec![
            claim("a", 5, "p0"),
            claim("a", 5, "p1"),
            claim("a", 5, "p2"),
        ],
        flushable_lsn: Lsn(1),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    // After offset 5, expect the latter two entries.
    let entries = block_on(c.read_log(&ident("a"), 5, 100)).unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].end_offset, 10);
    assert_eq!(entries[1].end_offset, 15);
}

#[test]
fn read_log_respects_limit() {
    let (c, _) = coord_at_t0();
    let claims: Vec<_> = (0..5).map(|i| claim("a", 1, &format!("p{i}"))).collect();
    block_on(c.claim_offsets(&CommitBatch {
        claims,
        flushable_lsn: Lsn(1),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    let entries = block_on(c.read_log(&ident("a"), 0, 3)).unwrap();
    assert_eq!(entries.len(), 3);
    assert_eq!(entries[2].end_offset, 3);
}

#[test]
fn truncate_log_returns_paths_and_drops_rows() {
    let (c, _) = coord_at_t0();
    block_on(c.claim_offsets(&CommitBatch {
        claims: vec![
            claim("a", 3, "p0"),
            claim("a", 3, "p1"),
            claim("a", 3, "p2"),
        ],
        flushable_lsn: Lsn(1),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    // At most `limit`, the first by offset.
    let dropped = block_on(c.truncate_log(&ident("a"), 6, 1)).unwrap();
    assert_eq!(dropped, vec!["p0".to_string()]);
    let dropped = block_on(c.truncate_log(&ident("a"), 6, 100)).unwrap();
    assert_eq!(dropped, vec!["p1".to_string()]);
    let remaining = block_on(c.read_log(&ident("a"), 0, 100)).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].s3_path, "p2");
}

#[test]
fn staged_log_size_counts_what_the_log_holds() {
    let (c, _) = coord_at_t0();
    assert_eq!(
        block_on(c.staged_log_size(&ident("a"))).unwrap(),
        StagedLogSize::default()
    );
    block_on(c.claim_offsets(&CommitBatch {
        claims: vec![
            claim("a", 3, "p0"),
            claim("a", 2, "p1"),
            claim("b", 1, "q0"),
        ],
        flushable_lsn: Lsn(1),
        replicated_lsn: None,
        markers: vec![],
    }))
    .unwrap();
    let a = block_on(c.staged_log_size(&ident("a"))).unwrap();
    assert_eq!(a.files, 2);
    block_on(c.truncate_log(&ident("a"), 3, 100)).unwrap();
    let after = block_on(c.staged_log_size(&ident("a"))).unwrap();
    assert_eq!(after.files, 1);
    assert!(after.bytes < a.bytes);
    assert_eq!(block_on(c.staged_log_size(&ident("b"))).unwrap().files, 1);
}

// ---------- cursor semantics ----------

#[test]
fn claim_group_binds_the_schema_to_one_group() {
    let (c, _) = coord_at_t0();
    block_on(c.claim_group("a")).unwrap();
    block_on(c.claim_group("a")).unwrap();
    let refused = block_on(c.claim_group("b")).unwrap_err();
    assert!(
        matches!(&refused, CoordError::GroupMismatch { holder, configured } if holder == "a" && configured == "b"),
        "{refused}"
    );
}

#[test]
fn claim_group_refuses_a_schema_holding_another_groups_cursors() {
    let (c, _) = coord_at_t0();
    // Cursors from before the schema recorded its group.
    block_on(c.ensure_cursor("old#snapshot", &ident("t"))).unwrap();
    block_on(c.ensure_cursor("old", &ident("t"))).unwrap();
    let refused = block_on(c.claim_group("new")).unwrap_err();
    assert!(
        matches!(&refused, CoordError::GroupMismatch { holder, .. } if holder == "old"),
        "{refused}"
    );
    // Its own, `#…` ones too, are no obstacle.
    block_on(c.claim_group("old")).unwrap();
}

#[test]
fn table_cursors_lists_every_groups_cursor_of_the_table() {
    let (c, _) = coord_at_t0();
    block_on(c.ensure_cursor("b", &ident("t"))).unwrap();
    block_on(c.ensure_cursor("a", &ident("t"))).unwrap();
    block_on(c.ensure_cursor("a", &ident("u"))).unwrap();
    block_on(c.set_cursor("b", &ident("t"), 7)).unwrap();
    assert_eq!(
        block_on(c.table_cursors(&ident("t"))).unwrap(),
        vec![("a".to_string(), -1), ("b".to_string(), 7)]
    );
    assert!(block_on(c.table_cursors(&ident("v"))).unwrap().is_empty());
}

#[test]
fn ensure_cursor_creates_at_minus_one_and_get_returns_some() {
    let (c, _) = coord_at_t0();
    assert_eq!(
        block_on(c.get_cursor("default", &ident("a"))).unwrap(),
        None
    );
    block_on(c.ensure_cursor("default", &ident("a"))).unwrap();
    assert_eq!(
        block_on(c.get_cursor("default", &ident("a"))).unwrap(),
        Some(-1)
    );
}

#[test]
fn ensure_cursor_does_not_overwrite_existing() {
    let (c, _) = coord_at_t0();
    block_on(c.ensure_cursor("default", &ident("a"))).unwrap();
    block_on(c.set_cursor("default", &ident("a"), 42)).unwrap();
    block_on(c.ensure_cursor("default", &ident("a"))).unwrap();
    assert_eq!(
        block_on(c.get_cursor("default", &ident("a"))).unwrap(),
        Some(42)
    );
}

#[test]
fn set_cursor_on_unensured_row_is_not_found() {
    let (c, _) = coord_at_t0();
    let err = block_on(c.set_cursor("default", &ident("a"), 10)).unwrap_err();
    assert!(matches!(err, pg2iceberg_coord::CoordError::NotFound(_)));
}

#[test]
fn a_committed_cursor_records_the_highest_offset_committed() {
    let (c, _) = coord_at_t0();
    let t = ident("a");
    assert_eq!(block_on(c.committed_offset("default", &t)).unwrap(), None);
    block_on(c.ensure_cursor("default", &t)).unwrap();
    assert_eq!(block_on(c.committed_offset("default", &t)).unwrap(), None);

    // A cursor moved alone isn't a commit.
    block_on(c.set_cursor("default", &t, 5)).unwrap();
    assert_eq!(block_on(c.committed_offset("default", &t)).unwrap(), None);

    block_on(c.set_committed_cursor("default", &t, 9)).unwrap();
    assert_eq!(block_on(c.get_cursor("default", &t)).unwrap(), Some(9));
    assert_eq!(
        block_on(c.committed_offset("default", &t)).unwrap(),
        Some(9)
    );

    // Past what's committed, the cursor moves and the record stays.
    block_on(c.set_cursor("default", &t, 14)).unwrap();
    assert_eq!(block_on(c.get_cursor("default", &t)).unwrap(), Some(14));
    assert_eq!(
        block_on(c.committed_offset("default", &t)).unwrap(),
        Some(9)
    );

    // A group's record is its own.
    block_on(c.ensure_cursor("other", &t)).unwrap();
    assert_eq!(block_on(c.committed_offset("other", &t)).unwrap(), None);
}

#[test]
fn set_committed_cursor_on_unensured_row_is_not_found() {
    let (c, _) = coord_at_t0();
    let err = block_on(c.set_committed_cursor("default", &ident("a"), 10)).unwrap_err();
    assert!(matches!(err, pg2iceberg_coord::CoordError::NotFound(_)));
}

// ---------- consumer heartbeats with TTL ----------

#[test]
fn registered_consumer_appears_in_active_until_ttl_expires() {
    let (c, clock) = coord_at_t0();
    let w = WorkerId("worker-1".into());
    block_on(c.register_consumer("default", &w, Duration::from_secs(30))).unwrap();
    assert_eq!(
        block_on(c.active_consumers("default")).unwrap(),
        vec![w.clone()]
    );

    // Just before expiry → still active.
    clock.advance(Duration::from_secs(29));
    assert_eq!(
        block_on(c.active_consumers("default")).unwrap(),
        vec![w.clone()]
    );

    // Past TTL → swept out by the implicit cleanup pass that
    // `active_consumers` runs before returning the live list.
    clock.advance(Duration::from_secs(2));
    assert!(block_on(c.active_consumers("default")).unwrap().is_empty());
}

#[test]
fn active_consumers_sorted_by_id() {
    let (c, _) = coord_at_t0();
    for w in ["c", "a", "b"] {
        block_on(c.register_consumer("default", &WorkerId(w.into()), Duration::from_secs(60)))
            .unwrap();
    }
    let active = block_on(c.active_consumers("default")).unwrap();
    let ids: Vec<&str> = active.iter().map(|w| w.0.as_str()).collect();
    assert_eq!(ids, vec!["a", "b", "c"]);
}

/// `replicated_lsn` follows the highest `CommitBatch::replicated_lsn`
/// claimed — with claims or without — and ignores batches that carry
/// none (a backfill's). Mirrors the production coordinator's test.
#[test]
fn replicated_lsn_tracks_replication_claims_only() {
    let (c, _) = coord_at_t0();
    assert_eq!(block_on(c.replicated_lsn()).unwrap(), Lsn::ZERO);
    let batch = |claims: Vec<OffsetClaim>, lsn: u64, replicated: Option<u64>| CommitBatch {
        replicated_lsn: replicated.map(Lsn),
        ..CommitBatch::without_markers(claims, Lsn(lsn))
    };
    block_on(c.claim_offsets(&batch(vec![claim("a", 1, "s3://a/0")], 100, Some(100)))).unwrap();
    assert_eq!(block_on(c.replicated_lsn()).unwrap(), Lsn(100));
    block_on(c.claim_offsets(&batch(vec![claim("a", 1, "s3://a/1")], 500, None))).unwrap();
    assert_eq!(block_on(c.replicated_lsn()).unwrap(), Lsn(100));
    block_on(c.claim_offsets(&batch(vec![], 150, Some(150)))).unwrap();
    assert_eq!(block_on(c.replicated_lsn()).unwrap(), Lsn(150));
    block_on(c.claim_offsets(&batch(vec![claim("a", 1, "s3://a/2")], 120, Some(120)))).unwrap();
    assert_eq!(block_on(c.replicated_lsn()).unwrap(), Lsn(150));
}

/// A write in flight keeps the earliest start it's recorded with — the key
/// ranges of a snapshot each record theirs — until it ends; tables and
/// writers apart. Mirrors the production coordinator's test.
#[test]
fn writes_in_flight_keep_their_earliest_start_until_they_end() {
    let (c, _) = coord_at_t0();
    let writes = |t: &str| {
        block_on(c.writes_in_flight(&ident(t)))
            .unwrap()
            .into_iter()
            .map(|w| (w.writer, w.since_ms))
            .collect::<Vec<_>>()
    };
    assert!(writes("a").is_empty());
    block_on(c.begin_write(&ident("a"), "snapshot", 200)).unwrap();
    block_on(c.begin_write(&ident("a"), "snapshot", 100)).unwrap();
    block_on(c.begin_write(&ident("a"), "snapshot", 300)).unwrap();
    block_on(c.begin_write(&ident("a"), "compaction", 400)).unwrap();
    block_on(c.begin_write(&ident("b"), "snapshot", 500)).unwrap();
    assert_eq!(
        writes("a"),
        [("compaction".into(), 400), ("snapshot".into(), 100)]
    );
    block_on(c.end_write(&ident("a"), "snapshot")).unwrap();
    block_on(c.end_write(&ident("a"), "snapshot")).unwrap();
    assert_eq!(writes("a"), [("compaction".into(), 400)]);
    assert_eq!(writes("b"), [("snapshot".into(), 500)]);
    // Ended, a writer starts afresh.
    block_on(c.begin_write(&ident("a"), "snapshot", 600)).unwrap();
    assert_eq!(
        writes("a"),
        [("compaction".into(), 400), ("snapshot".into(), 600)]
    );
}
