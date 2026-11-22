//! Preserve original stream holes after RPC repair, and assess their Native perimeter impact.
use crate::{
    ingest,
    ledger::StateObservation,
    model::{Account, Transaction, number},
};
use anyhow::Result;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub fn gaps(
    c: &Connection,
    opening: &BTreeMap<String, Account>,
    closing: &BTreeMap<String, Account>,
    observations: &[StateObservation],
    transactions: &[Transaction],
    start: u64,
    end: u64,
) -> Result<Vec<Value>> {
    let mut owners = BTreeMap::<String, BTreeSet<String>>::new();
    for a in opening
        .values()
        .chain(closing.values())
        .chain(observations.iter().map(|o| &o.account))
    {
        if crate::native(&a.state.staker) && !a.state.withdrawer.is_empty() {
            owners
                .entry(a.pubkey.clone())
                .or_default()
                .insert(a.state.withdrawer.clone());
        }
    }
    let mut manifests = Vec::new();
    let mut q = c.prepare("SELECT path,json FROM backfill_runs ORDER BY path")?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (path, raw) = row?;
        let manifest = serde_json::from_str::<Value>(&raw)?;
        // Sparse signature/finality evidence is not a full block scan. It neither fills a
        // capture gap nor invalidates an independently completed full-range backfill.
        if !matches!(
            manifest["status"].as_str(),
            Some("targeted_transactions_only" | "targeted_finality_only")
        ) {
            manifests.push((path, manifest));
        }
    }
    let mut q=c.prepare("SELECT DISTINCT slot FROM raw_slots WHERE COALESCE(json_extract(raw,'$.provenance'),'yellowstone') NOT IN ('rpc_backfill','rpc_finality_repair','rpc_signature_repair') ORDER BY slot")?;
    let slots = q
        .query_map([], |r| r.get::<_, u64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut ranges: Vec<(u64, u64, &str)> = slots
        .windows(2)
        .filter(|p| p[1] > p[0] + 1)
        .map(|p| (p[0] + 1, p[1] - 1, "stream_slot_gap"))
        .collect();
    let mut q=c.prepare("SELECT slot FROM confirmed_slots s WHERE slot>?1 AND slot<=?2 AND NOT EXISTS(SELECT 1 FROM canonical_blocks b WHERE b.slot=s.slot) ORDER BY slot")?;
    for slot in q.query_map(params![start, end], |r| r.get::<_, u64>(0))? {
        let slot = slot?;
        if !ranges.iter().any(|(a, b, _)| *a <= slot && *b >= slot) {
            ranges.push((slot, slot, "missing_block_meta"));
        }
    }
    for (_, m) in &manifests {
        let a = number(&m["from_slot"])?;
        let b = number(&m["to_slot"])?;
        if !ranges.iter().any(|(x, y, _)| *x <= a && *y >= b) {
            ranges.push((a, b, "rpc_metadata_repair"));
        }
    }
    ranges.sort_by_key(|(a, b, _)| (*a, *b));
    let mut out = Vec::new();
    for (from, to, gap_kind) in ranges {
        let in_window = to > start && from <= end;
        let repairs: Vec<_> = manifests
            .iter()
            .filter(|(_, m)| {
                m["from_slot"].as_u64().is_some_and(|s| s <= to)
                    && m["to_slot"].as_u64().is_some_and(|s| s >= from)
            })
            .collect();
        let repair = repairs.first().copied();
        let bridged:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM canonical_blocks child JOIN canonical_blocks parent ON parent.slot=child.parent_slot WHERE child.slot=?1 AND child.parent_slot<=?2 AND child.height=parent.height+1)",params![to.saturating_add(1),from.saturating_sub(1)],|r|r.get(0))?;
        let mut produced_set = BTreeSet::new();
        let mut completed_set = BTreeSet::new();
        let mut covered = BTreeSet::new();
        let mut all_complete = true;
        for (_, m) in &repairs {
            all_complete &= matches!(m["status"].as_str(), Some("complete" | "verified_skipped"));
            covered.extend(number(&m["from_slot"])?..=number(&m["to_slot"])?);
            for v in crate::model::array(&m["produced_slots"])? {
                let slot = number(v)?;
                if slot >= from && slot <= to {
                    produced_set.insert(slot);
                }
            }
            for v in crate::model::array(&m["completed_slots"])? {
                completed_set.insert(number(v)?);
            }
        }
        let produced = produced_set.len();
        let mut loaded = 0;
        for slot in &produced_set {
            let present: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM raw_blocks b WHERE b.slot=?1 AND EXISTS(SELECT 1 FROM raw_slots s WHERE s.slot=b.slot AND s.status IN (1,2)) AND NOT EXISTS(SELECT 1 FROM raw_slots d WHERE d.slot=b.slot AND d.status=6))",
                [slot],
                |r| r.get(0),
            )?;
            if present && completed_set.contains(slot) {
                loaded += 1;
            }
        }
        let mut status = if bridged {
            "skipped_by_canonical_chain"
        } else {
            "pending_unfilled"
        };
        if !repairs.is_empty()
            && all_complete
            && produced == loaded
            && (from..=to).all(|s| covered.contains(&s))
            && (produced > 0 || bridged)
        {
            status = if produced == 0 {
                "verified_skipped_rpc"
            } else {
                "filled_rpc_backfill"
            };
        }
        let mut touched = BTreeSet::new();
        let mut changed = BTreeSet::new();
        let mut users = BTreeSet::new();
        let mut native_txs = 0;
        let mut selected_txs = 0;
        for t in transactions
            .iter()
            .filter(|t| t.slot >= from && t.slot <= to)
        {
            selected_txs += 1;
            let mut relevant = false;
            for (i, key) in t.keys.iter().enumerate() {
                if let Some(os) = owners.get(key) {
                    relevant = true;
                    touched.insert(key.clone());
                    users.extend(os.iter().cloned());
                    if t.pre[i] != t.post[i] {
                        changed.insert(key.clone());
                    }
                }
            }
            if relevant {
                native_txs += 1;
            }
        }
        if !in_window && let Some((_, m)) = repair {
            touched.extend(
                m["native_accounts_touched"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned),
            );
            changed.extend(
                m["native_balances_changed"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned),
            );
        }
        let mut runtime_accounts = BTreeSet::new();
        ingest::visit_window(
            c,
            "canonical_blocks",
            "slot",
            from.saturating_sub(1),
            to,
            |v| {
                for r in v["blockMeta"]["rewards"]["rewards"]
                    .as_array()
                    .into_iter()
                    .flatten()
                {
                    if let Some(key) = r["pubkey"].as_str()
                        && let Some(os) = owners.get(key)
                    {
                        touched.insert(key.to_owned());
                        runtime_accounts.insert(key.to_owned());
                        users.extend(os.iter().cloned());
                        if crate::model::signed(&r["lamports"])? != 0 {
                            changed.insert(key.to_owned());
                        }
                    }
                }
                Ok(())
            },
        )?;
        out.push(json!({"gap_kind":gap_kind,"from_slot":from,"to_slot":to,"slot_count":to-from+1,"in_window":in_window,"status":status,"provenance":if repair.is_some(){"rpc_backfill"}else{"yellowstone_parent_chain"},"produced_blocks":produced,"loaded_blocks":loaded,"selected_transactions_in_window":selected_txs,"native_transactions":native_txs,"native_accounts_touched":touched,"native_balances_changed":changed,"native_runtime_reward_accounts":runtime_accounts,"affected_known_users":users,"account_writes_backfilled":false,"balance_evidence":"RPC transaction meta pre/postBalances and block rewards; no account-write updates manufactured","manifest":repair.map(|(p,_)|p),"all_manifests":repairs.iter().map(|(p,_)|p).collect::<Vec<_>>(),"max_supported_transaction_version":repair.map(|(_,m)|&m["max_supported_transaction_version"]),"compatibility_notes":repair.map(|(_,m)|&m["compatibility_notes"])}));
    }
    // A zero-slot getBlocks verification is still valuable even if no raw slot stream is present.
    // Normal capture audits enumerate the holes above, independently of these repair claims.
    Ok(out)
}

pub fn manifests(c: &Connection) -> Result<Vec<Value>> {
    let mut q = c.prepare("SELECT json FROM backfill_runs ORDER BY path")?;
    q.query_map([], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}

pub fn has_unfilled(gaps: &[Value]) -> bool {
    gaps.iter()
        .any(|g| g["in_window"] == true && g["status"] == "pending_unfilled")
}

pub fn rpc_rows(c: &Connection, start: u64, end: u64) -> Result<usize> {
    Ok(
        ingest::raw_window(c, "canonical_transactions", "slot,tx_index", start, end)?
            .iter()
            .filter(|v| v["provenance"] == "rpc_backfill")
            .count(),
    )
}
