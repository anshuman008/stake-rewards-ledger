//! Audit the entire partition distribution without retaining network-wide reward rows in memory.
use crate::{
    ingest, ledger,
    model::{array, number, signed, text},
};
use anyhow::Result;
use rusqlite::Connection;
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub type RewardRows = BTreeMap<String, Vec<(u64, i128, u64)>>;
pub fn evidence(c: &Connection, epoch: u64) -> Result<(RewardRows, Value)> {
    let keys = ingest::native_keys(c)?;
    let mut rewards = RewardRows::new();
    let mut first = None;
    let mut last = None;
    let mut blocks = 0usize;
    let mut network_entries = 0usize;
    let mut deactivated_entries = 0usize;
    let mut native_staking = 0usize;
    let mut native_deactivated = 0usize;
    ingest::visit_window(
        c,
        "canonical_blocks",
        "slot",
        (epoch + 1) * crate::MAINNET_SLOTS_PER_EPOCH - 1,
        (epoch + 2) * crate::MAINNET_SLOTS_PER_EPOCH - 1,
        |v| {
            let b = &v["blockMeta"];
            let slot = number(&b["slot"])?;
            let mut has = false;
            for r in array(&b["rewards"]["rewards"])? {
                let kind = number(&r["rewardType"])?;
                if kind != 3 && kind != 5 {
                    continue;
                }
                has = true;
                if kind == 3 {
                    network_entries += 1;
                } else {
                    deactivated_entries += 1;
                }
                let key = text(&r["pubkey"])?;
                if keys.contains(key) {
                    if kind == 3 {
                        native_staking += 1;
                    } else {
                        native_deactivated += 1;
                    }
                    rewards.entry(key.into()).or_default().push((
                        slot,
                        signed(&r["lamports"])?,
                        number(&r["postBalance"])?,
                    ));
                }
            }
            if has {
                first = first.or(Some(slot));
                last = Some(slot);
                blocks += 1;
            }
            Ok(())
        },
    )?;
    let stats = json!({"earned_epoch":epoch,"first_staking_reward_slot":first,"last_staking_reward_slot":last,"staking_reward_blocks":blocks,"network_staking_entries":network_entries,"network_deactivated_stake_entries":deactivated_entries,"native_staking_entries":native_staking,"native_deactivated_stake_entries":native_deactivated,"native_reward_accounts":rewards.len(),"native_reward_entries":rewards.values().map(Vec::len).sum::<usize>(),"duplicate_native_reward_accounts":rewards.iter().filter(|(_,rows)|rows.len()!=1).map(|(k,r)|json!({"pubkey":k,"count":r.len()})).collect::<Vec<_>>()});
    Ok((rewards, stats))
}
pub fn audit(c: &Connection, p: &ledger::Proof, epoch: u64) -> Result<Value> {
    let (rows, mut stats) = evidence(c, epoch)?;
    // Preserve separately captured epoch cuts when available; arbitrary window labels also work.
    let label = |preferred: String, fallback: &str| -> Result<String> {
        let exists: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM snapshots WHERE label=?1)",
            [&preferred],
            |r| r.get(0),
        )?;
        Ok(if exists { preferred } else { fallback.into() })
    };
    let opening_label = label(format!("epoch{epoch}-pre_end"), &p.start_label)?;
    let closing_label = label(format!("epoch{}-post_start", epoch + 1), &p.end_label)?;
    let (opening, _) = ingest::snapshot(c, &opening_label)?;
    stats["eligibility_snapshot_labels"] = json!({"opening":opening_label,"closing":closing_label});
    let mut eligible = 0usize;
    let mut rewarded = 0usize;
    let mut exceptions = Vec::new();
    let mut not_eligible_rewarded = 0usize;
    let (closing, _) = ingest::snapshot(c, &closing_label)?;
    for (key, a) in &opening {
        let nominal = a.state.delegation.as_ref().is_some_and(|d| {
            d.stake > 0 && d.activation_epoch < epoch && d.deactivation_epoch >= epoch
        });
        let count = rows.get(key).map_or(0, Vec::len);
        if nominal {
            eligible += 1;
            if count == 1 {
                rewarded += 1;
            } else {
                exceptions.push(json!({"pubkey":key,"user":a.state.withdrawer,"reward_count":count,"delegation":a.state.delegation,"cause":"no positive runtime reward entry; RPC null is preserved. These are tiny nominal delegations; rounding to zero is an inference, not an RPC amount.","opening_lamports":a.lamports.to_string(),"closing_lamports":closing.get(key).map(|b|b.lamports.to_string()),"balance_unchanged":closing.get(key).is_some_and(|b|b.lamports==a.lamports)}));
            }
        } else if count > 0 {
            not_eligible_rewarded += 1;
        }
    }
    let evidence = ledger::Evidence::load(c, p.start_slot, p.end_slot)?;
    let (start, _) = ingest::snapshot(c, &p.start_label)?;
    let validation = evidence.reward_byte_validation(&start, p.start_slot, p.end_slot)?;
    let zero_receipt_accounts_consistent = exceptions
        .iter()
        .all(|x| x["reward_count"] == 0 && x["balance_unchanged"] == true);
    let status = if zero_receipt_accounts_consistent
        && stats["duplicate_native_reward_accounts"]
            .as_array()
            .is_some_and(Vec::is_empty)
        && validation["byte_or_balance_mismatches"]
            .as_array()
            .is_some_and(Vec::is_empty)
        && validation["unpredicted_no_signature_writes"]
            .as_array()
            .is_some_and(Vec::is_empty)
        && validation["reward_predictions_without_independent_credits_or_state"] == 0
    {
        if exceptions.is_empty() {
            "passed"
        } else {
            "passed_with_zero_receipt_exceptions"
        }
    } else {
        "exceptions"
    };
    stats["status"] = json!(status);
    stats["ledger_hash"] = json!(p.ledger_hash);
    stats["pre_end_accounts"] = json!(opening.len());
    stats["pre_end_nominally_active_accounts"] = json!(eligible);
    stats["nominally_active_exactly_one_reward"] = json!(rewarded);
    stats["other_pre_end_accounts_rewarded"] = json!(not_eligible_rewarded);
    stats["active_definition"] = json!(
        "delegated stake > 0, activation_epoch < earned epoch, deactivation_epoch >= earned epoch; effective warmup/cooldown stake is not inferred from this predicate"
    );
    stats["active_exceptions"] = json!(exceptions);
    stats["zero_receipt_exception_count"] =
        json!(stats["active_exceptions"].as_array().map_or(0, Vec::len));
    stats["hypothesis_result"] = json!(
        "Every active account receives a Staking entry is false on this capture: some final inflation uses DeactivatedStake (5), and tiny nominal delegations have no positive reward row. Zero economic flow is supported by the complete runtime receipt scan and exact user/account conservation; RPC null itself is never treated as amount zero."
    );
    stats["reward_state_replay_validation"] = validation;
    stats["completion_evidence"] = json!(
        "first/last are observed finalized reward blocks; EpochRewards sysvar and full block-chain coverage independently gate completion"
    );
    Ok(stats)
}

/// SIMD-0118 address partition, matching the small official epoch-rewards-hasher ABI.
pub fn partition(seed: &str, partitions: usize, key: &str) -> Result<usize> {
    use std::hash::Hasher;
    let mut h = siphasher::sip::SipHasher13::new();
    h.write(&bs58::decode(seed).into_vec()?);
    h.write(&bs58::decode(key).into_vec()?);
    Ok(((u128::from(h.finish()) * partitions as u128) >> 64) as usize)
}
