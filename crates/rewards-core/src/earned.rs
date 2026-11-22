//! Earned-epoch presentation is separate from the immutable receipt-window ledger hash.
use crate::{ledger::Proof, report};
use anyhow::{Context, Result};
use rusqlite::Connection;
use serde_json::{Value, json};

pub fn inflation_ready(c: &Connection, p: &Proof, epoch: u64) -> Result<bool> {
    let covers_boundary = epoch
        .checked_add(1)
        .and_then(|e| e.checked_mul(crate::MAINNET_SLOTS_PER_EPOCH))
        .is_some_and(|slot| p.start_slot < slot && p.end_slot >= slot);
    if !covers_boundary {
        return Ok(false);
    }

    let inflation = report::verifier(c, &p.window, "inflation")?;
    let distribution = report::verifier(c, &p.window, "distribution")?;
    let partitions = report::verifier(c, &p.window, "epoch_rewards")?;
    let determinism = report::verifier(c, &p.window, "determinism")?;
    Ok(inflation.is_some_and(|v| {
        v["status"] == "passed"
            && v["ledger_hash"] == p.ledger_hash
            && v["earned_epoch"] == epoch
            && v["selected"]
                .as_u64()
                .zip(v["universe"].as_u64())
                .is_some_and(|(selected, universe)| selected == universe)
    }) && distribution.is_some_and(|v| {
        v["ledger_hash"] == p.ledger_hash
            && v["earned_epoch"] == epoch
            && matches!(
                v["status"].as_str(),
                Some("passed" | "passed_with_zero_receipt_exceptions")
            )
    }) && partitions.is_some_and(|v| {
        v["status"] == "complete_at_checkpoint"
            && v["ledger_hash"] == p.ledger_hash
            && v["earned_epoch"] == epoch
    }) && determinism
        .is_some_and(|v| v["status"] == "passed" && v["original_hash"] == p.ledger_hash))
}
/// Historical observation, not a protocol deadline or guarantee. Missing private leaves stay unknown.
pub fn expected_bonds_slot(epoch: u64) -> Result<u64> {
    epoch
        .checked_add(1)
        .and_then(|e| e.checked_mul(crate::MAINNET_SLOTS_PER_EPOCH))
        .and_then(|s| s.checked_add(722_000))
        .context("Bonds expected slot overflow")
}
pub fn user(c: &Connection, p: &Proof, user: &str, epoch: u64) -> Result<Value> {
    let u = p
        .users
        .iter()
        .find(|u| u.user == user)
        .context("withdrawer not found")?;
    let evidence = report::verifier(c, &p.window, &format!("earned_{epoch}"))?
        .filter(|v| v["ledger_hash"] == p.ledger_hash && v["earned_epoch"] == epoch);
    let mut rails = serde_json::Map::new();
    let inflation_receipts: Vec<_> = p
        .receipts
        .iter()
        .filter(|r| r.user == user && r.rail == "inflation" && r.earned_epoch == Some(epoch))
        .collect();
    let inflation = inflation_receipts.iter().try_fold(0u128, |a, r| {
        Ok::<_, anyhow::Error>(a + r.lamports.parse::<u128>()?)
    })?;
    let ready = inflation_ready(c, p, epoch)?;
    rails.insert("inflation".into(),json!({"received_lamports":inflation.to_string(),"entitled_lamports":if ready{Some(inflation.to_string())}else{None},"claimable_lamports":if ready{Some("0")}else{None},"status":if ready{"settled"}else{"pending_verification"},"proven_absent":ready&&inflation==0,"source_validator_basis":"pre-credit replay state at receipt; earned-epoch delegation history is not established; RPC DelegateStake does not reconstruct historical Stake bytes","receipts":inflation_receipts,"reason":if ready{"all-address inflation RPC, runtime receipts, partition completion, distribution and deterministic rebuild verified"}else{"inflation verifier gates have not all passed for this ledger hash and earned epoch"}}));
    for (name, rail) in [("jito_mev", "jito_mev"), ("bonds", "bonds_settlement")] {
        if let Some(row) = evidence
            .as_ref()
            .and_then(|v| v["users"][user][name].as_object())
        {
            rails.insert(name.into(), json!(row));
            continue;
        }
        let receipts: Vec<_> = p
            .receipts
            .iter()
            .filter(|r| r.user == user && r.rail == rail && r.earned_epoch == Some(epoch))
            .collect();
        let received = receipts.iter().try_fold(0u128, |a, r| {
            Ok::<_, anyhow::Error>(a + r.lamports.parse::<u128>()?)
        })?;
        let expected = expected_bonds_slot(epoch)?;
        let status = if name == "bonds" && p.end_slot < expected {
            format!("pending_expected_after_slot_{expected}")
        } else if name == "bonds" {
            "unverifiable_private_tree".into()
        } else {
            "pending_verification".into()
        };
        rails.insert(name.into(),json!({"received_lamports":received.to_string(),"entitled_lamports":null,"claimable_lamports":null,"status":status,"proven_absent":false,"receipts":receipts,"reason":if name=="bonds"{"unsubmitted per-user Bonds leaves are private; expected arrival is an observed historical estimate, not proof of absence"}else{"published Jito roots and claim state have not been verified for this window"}}));
    }
    let mut counterparty_notes = Vec::new();
    let observed = report::verifier(c, &p.window, "counterparties")?;
    for f in p.flows.iter().filter(|f| {
        f.kind == "ownership_in"
            && (f.user == user
                || p.flows.iter().any(|out| {
                    out.event == f.event && out.user == user && out.kind == "ownership_out"
                }))
    }) {
        if crate::identity::off_curve(&f.user)? {
            counterparty_notes.push(json!({"event":f.event,"new_withdrawer":f.user,"off_curve":true,"note":"off-curve authority; may be a PDA; this does not identify its controlling program"}));
        }
        if let Some(row) = observed
            .as_ref()
            .filter(|v| v["ledger_hash"] == p.ledger_hash)
            .and_then(|v| v["addresses"][&f.user].as_object())
        {
            counterparty_notes.push(json!(row));
        }
    }
    let complete = u.publishable
        && rails
            .values()
            .all(|v| v["status"] == "settled" || v["proven_absent"] == true);
    Ok(
        json!({"window":p.window,"ledger_hash":p.ledger_hash,"earned_epoch":epoch,"receipt_slot_range":[p.start_slot+1,p.end_slot],"user":u,"counterparty_notes":counterparty_notes,"capital_flows":p.flows.iter().filter(|f|f.user==user&&!matches!(f.kind.as_str(),"inflation"|"jito_mev"|"bonds_settlement")).collect::<Vec<_>>(),"capital_flow_meanings":{"product_in":"entered audited Marinade Native management; unchanged withdrawer","product_out":"left audited Marinade Native management; unchanged withdrawer; stake remains owned by this address","perimeter_in":"own stake entered the observed account subset via a same-authority Stake instruction","perimeter_out":"own stake left the observed account subset via a same-authority Stake instruction"},"rails":rails,"complete_earned_epoch":complete,"earned_epoch_receipts":evidence.as_ref().and_then(|v|v["receipts"].as_array().map(|rs|rs.iter().filter(|r|r["user"]==user&&r["earned_epoch"]==epoch).cloned().collect::<Vec<_>>())),"received_window_receipts":p.receipts.iter().filter(|r|r.user==user).collect::<Vec<_>>(),"coverage_issues":p.coverage_issues,"source_evidence":evidence.as_ref().map(|v|v["evidence_manifest"].clone())}),
    )
}
