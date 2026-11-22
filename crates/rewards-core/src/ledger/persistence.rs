use super::*;

pub(super) fn persist(
    c: &mut Connection,
    p: &Proof,
    observations: &[StateObservation],
) -> Result<()> {
    let tx = c.transaction()?;
    // Derived material is a deterministic projection; raw evidence is immutable. Rebuild atomically.
    for table in [
        "authority_registry",
        "stake_generations",
        "authority_intervals",
        "delegation_intervals",
        "account_states",
        "lineage_edges",
        "canonical_events",
        "journals",
        "journal_lines",
        "reward_receipts",
    ] {
        tx.execute(&format!("DELETE FROM {table}"), [])?;
    }
    for (key, role) in [(crate::MAX_YIELD, "max_yield"), (crate::EXIT, "exit")] {
        tx.execute(
            "INSERT INTO authority_registry VALUES (?1,'native',?2,?3,NULL)",
            params![key, role, p.start_slot],
        )?;
    }
    let mut previous = BTreeMap::<(String, u64), &StateObservation>::new();
    for o in observations {
        let a = &o.account;
        let gen_key = (a.pubkey.clone(), o.generation);
        tx.execute(
            "INSERT OR IGNORE INTO stake_generations VALUES (?1,?2,?3,NULL,NULL)",
            params![a.pubkey, o.generation, a.slot],
        )?;
        if o.closed {
            tx.execute("UPDATE stake_generations SET closed_slot=?3,close_reason='tx postBalance zero' WHERE pubkey=?1 AND generation=?2",params![a.pubkey,o.generation,a.slot])?;
        }
        let old = previous.get(&gen_key);
        let authority_changed = old.is_none_or(|old| {
            old.account.state.staker != a.state.staker
                || old.account.state.withdrawer != a.state.withdrawer
                || old.account.state.lockup != a.state.lockup
        });
        if authority_changed {
            tx.execute("UPDATE authority_intervals SET end_position=?3 WHERE pubkey=?1 AND generation=?2 AND end_position IS NULL",params![a.pubkey,o.generation,o.position])?;
            tx.execute(
                "INSERT OR REPLACE INTO authority_intervals VALUES (?1,?2,?3,NULL,?4,?5,?6,?7)",
                params![
                    a.pubkey,
                    o.generation,
                    o.position,
                    a.state.staker,
                    a.state.withdrawer,
                    if crate::native(&a.state.staker) {
                        "native"
                    } else {
                        "outside"
                    },
                    serde_json::to_string(&a.state.lockup)?
                ],
            )?;
        }
        if old.is_none_or(|old| old.account.state.delegation != a.state.delegation) {
            tx.execute("UPDATE delegation_intervals SET end_position=?3 WHERE pubkey=?1 AND generation=?2 AND end_position IS NULL",params![a.pubkey,o.generation,o.position])?;
            tx.execute(
                "INSERT OR REPLACE INTO delegation_intervals VALUES (?1,?2,?3,NULL,?4)",
                params![
                    a.pubkey,
                    o.generation,
                    o.position,
                    serde_json::to_string(&a.state.delegation)?
                ],
            )?;
        }
        if o.closed {
            tx.execute("UPDATE authority_intervals SET end_position=?3 WHERE pubkey=?1 AND generation=?2 AND end_position IS NULL",params![a.pubkey,o.generation,o.position])?;
            tx.execute("UPDATE delegation_intervals SET end_position=?3 WHERE pubkey=?1 AND generation=?2 AND end_position IS NULL",params![a.pubkey,o.generation,o.position])?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO account_states VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![
                a.pubkey,
                o.generation,
                o.position,
                a.slot,
                a.lamports.to_string(),
                serde_json::to_string(&a.state)?,
                crate::hash(decode::bytes(&a.data_b64)?)
            ],
        )?;
        previous.insert(gen_key, o);
    }
    for l in &p.lineage {
        tx.execute(
            "INSERT OR REPLACE INTO lineage_edges VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                l.event,
                l.kind,
                l.src,
                l.src_generation,
                l.dst,
                l.dst_generation,
                l.lamports,
                l.slot
            ],
        )?;
    }
    for f in &p.flows {
        tx.execute(
            "INSERT OR IGNORE INTO canonical_events VALUES (?1,?2,NULL,?3,?4,'hand-abi-v1')",
            params![f.event, f.slot, f.kind, f.evidence],
        )?;
        tx.execute(
            "INSERT INTO journals VALUES (?1,?2,?3,?4,?5,?6)",
            params![f.key, f.event, f.user, f.kind, f.slot, f.lamports],
        )?;
        tx.execute(
            "INSERT INTO journal_lines VALUES (?1,0,?2,?3)",
            params![f.key, format!("stake_asset:{}", f.pubkey), f.lamports],
        )?;
        tx.execute(
            "INSERT INTO journal_lines VALUES (?1,1,?2,?3)",
            params![
                f.key,
                format!("offset:{}", f.kind),
                (-f.lamports.parse::<i128>()?).to_string()
            ],
        )?;
    }
    for r in &p.receipts {
        tx.execute(
            "INSERT INTO reward_receipts VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![
                r.key,
                r.event,
                r.user,
                r.pubkey,
                r.rail,
                r.source_validator,
                r.earned_epoch,
                r.received_slot,
                r.lamports,
                r.attribution
            ],
        )?;
    }
    tx.execute(
        "DELETE FROM user_window_summary WHERE window=?1",
        [&p.window],
    )?;
    tx.execute("DELETE FROM suspense WHERE window=?1", [&p.window])?;
    for u in &p.users {
        tx.execute(
            "INSERT INTO user_window_summary VALUES (?1,?2,?3)",
            params![p.window, u.user, serde_json::to_string(u)?],
        )?;
    }
    for s in &p.suspense {
        tx.execute(
            "INSERT INTO suspense VALUES (?1,?2,?3,?4,?5,?6)",
            params![p.window, s.user, s.pubkey, s.event, s.reason, s.lamports],
        )?;
    }
    tx.execute(
        "INSERT OR REPLACE INTO coverage_ranges VALUES (?1,?2)",
        params![p.window, serde_json::to_string(&p.coverage_issues)?],
    )?;
    tx.execute(
        "INSERT OR REPLACE INTO metadata VALUES ('proof',?1)",
        [serde_json::to_string(p)?],
    )?;
    tx.commit()?;
    Ok(())
}

pub fn proof(c: &Connection) -> Result<Proof> {
    let raw: String = c.query_row("SELECT value FROM metadata WHERE key='proof'", [], |r| {
        r.get(0)
    })?;
    Ok(serde_json::from_str(&raw)?)
}

pub fn inflation_totals(c: &Connection, epoch: u64) -> Result<BTreeMap<String, i128>> {
    let mut totals = BTreeMap::new();
    let keys = ingest::native_keys(c)?;
    ingest::visit_window(
        c,
        "canonical_blocks",
        "slot",
        (epoch + 1) * crate::MAINNET_SLOTS_PER_EPOCH - 1,
        (epoch + 2) * crate::MAINNET_SLOTS_PER_EPOCH - 1,
        |v| {
            let b = &v["blockMeta"];
            let slot = number(&b["slot"])?;
            if slot / crate::MAINNET_SLOTS_PER_EPOCH != epoch + 1 {
                return Ok(());
            }
            for r in array(&b["rewards"]["rewards"])? {
                if number(&r["rewardType"])? == 3 && keys.contains(text(&r["pubkey"])?) {
                    *totals.entry(text(&r["pubkey"])?.into()).or_default() +=
                        signed(&r["lamports"])?;
                }
            }
            Ok(())
        },
    )?;
    Ok(totals)
}

pub fn counts(c: &Connection) -> Result<Value> {
    let mut result = serde_json::Map::new();
    for table in [
        "raw_accounts",
        "canonical_accounts",
        "raw_transactions",
        "canonical_transactions",
        "raw_blocks",
        "canonical_blocks",
        "raw_slots",
        "dead_slots",
        "raw_conflicts",
        "snapshot_accounts",
        "stake_generations",
        "authority_intervals",
        "delegation_intervals",
        "journals",
        "journal_lines",
        "reward_receipts",
        "lineage_edges",
        "backfill_runs",
    ] {
        let n: u64 = c.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))?;
        result.insert(table.into(), json!(n));
    }
    for (label, table) in [
        ("rpc_backfill_blocks", "canonical_blocks"),
        ("rpc_backfill_transactions", "canonical_transactions"),
        ("rpc_backfill_slot_statuses", "raw_slots"),
    ] {
        let n: u64 = c.query_row(
            &format!(
                "SELECT COUNT(*) FROM {table} WHERE json_extract(raw,'$.provenance')='rpc_backfill'"
            ),
            [],
            |r| r.get(0),
        )?;
        result.insert(label.into(), json!(n));
    }
    Ok(Value::Object(result))
}
