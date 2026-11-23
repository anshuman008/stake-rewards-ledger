use rewards_core::ingest;
use rusqlite::params;
use serde_json::json;
#[test]
fn canonical_point_reads_match_confirmed_views_and_reject_dead_banks() {
    let c = ingest::open(":memory:").unwrap();
    for slot in 1..=3u64 {
        let raw = json!({"slot":slot}).to_string();
        c.execute(
            "INSERT INTO raw_transactions VALUES (?1,?2,0,?3)",
            params![format!("s{slot}"), slot, raw],
        )
        .unwrap();
        c.execute(
            "INSERT INTO raw_blocks VALUES (?1,?2,0,0,?3)",
            params![slot, format!("h{slot}"), raw],
        )
        .unwrap();
        c.execute(
            "INSERT INTO raw_slots VALUES (?1,?2,'{}')",
            params![slot, if slot == 1 { 0 } else { 2 }],
        )
        .unwrap();
    }
    c.execute("INSERT INTO raw_slots VALUES (3,6,'{}')", [])
        .unwrap();
    assert_eq!(
        ingest::canonical_transaction(&c, "s2").unwrap(),
        json!({"slot":2})
    );
    assert_eq!(ingest::canonical_block(&c, 2).unwrap(), json!({"slot":2}));
    for slot in [1, 3] {
        assert!(ingest::canonical_transaction(&c, &format!("s{slot}")).is_err());
        assert!(ingest::canonical_block(&c, slot).is_err());
    }
    let slots = c
        .prepare("SELECT slot FROM canonical_blocks ORDER BY slot")
        .unwrap()
        .query_map([], |r| r.get::<_, u64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(slots, vec![2]);
}
