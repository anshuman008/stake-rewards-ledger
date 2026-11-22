//! JSON-RPC json encoding -> the recorder's camelCase/base64/string-u64 envelope.
//! RPC cannot supply account writes. No such rows are manufactured here.
use crate::{
    decode::{self, StakeInstruction},
    model::{Transaction, array, number, signed, text},
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::collections::BTreeSet;

fn b64(s: &str) -> Result<String> {
    Ok(STANDARD.encode(bs58::decode(s).into_vec()?))
}
fn indexes(v: &Value) -> Result<String> {
    Ok(STANDARD.encode(
        array(v)?
            .iter()
            .map(|v| Ok(u8::try_from(number(v)?)?))
            .collect::<Result<Vec<_>>>()?,
    ))
}
fn instruction(ix: &Value) -> Result<Value> {
    let mut out = json!({"programIdIndex":number(&ix["programIdIndex"])?,"accounts":indexes(&ix["accounts"])?,"data":b64(text(&ix["data"])?)?});
    if !ix["stackHeight"].is_null() {
        out["stackHeight"] = ix["stackHeight"].clone();
    }
    Ok(out)
}
/// Normalize one Solana RPC block reward into the recorder's reward envelope.
pub fn reward(r: &Value) -> Result<Value> {
    let kind = match r["rewardType"]
        .as_str()
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "fee" => 1,
        "rent" => 2,
        "staking" => 3,
        "voting" => 4,
        "deactivatedstake" | "deactivated_stake" => 5,
        "vatdebit" | "vat_debit" => 6,
        _ => 0,
    };
    Ok(
        json!({"pubkey":text(&r["pubkey"])?,"lamports":signed(&r["lamports"])?.to_string(),"postBalance":number(&r["postBalance"])?.to_string(),"rewardType":kind,"commission":r["commission"].as_u64().map(|n|n.to_string()).unwrap_or_default(),"commissionBps":"","rpcRewardType":r["rewardType"]}),
    )
}
pub struct NormalizedBlock {
    pub block: Value,
    pub transactions: Vec<Value>,
    pub all_transactions: usize,
}
pub fn block(
    slot: u64,
    b: &Value,
    known_native: &mut BTreeSet<String>,
    recv_ms: u64,
    created_at: &str,
) -> Result<NormalizedBlock> {
    ensure!(
        !b.is_null(),
        "RPC returned null block for produced slot {slot}"
    );
    let txs = array(&b["transactions"])?;
    let mut transactions = Vec::new();
    for (index, entry) in txs.iter().enumerate() {
        let meta = &entry["meta"];
        if meta.is_null() || !meta["err"].is_null() {
            continue;
        }
        let original = &entry["transaction"];
        let message = &original["message"];
        let mut resolved: Vec<String> = array(&message["accountKeys"])?
            .iter()
            .map(|k| Ok(text(k)?.into()))
            .collect::<Result<_>>()?;
        for part in ["writable", "readonly"] {
            if let Some(xs) = meta["loadedAddresses"][part].as_array() {
                for k in xs {
                    resolved.push(text(k)?.into());
                }
            }
        }
        let matching = resolved.iter().any(|k| {
            [
                crate::STAKE,
                crate::PROXY,
                crate::JITO,
                crate::PRIORITY,
                crate::BONDS,
                crate::MAX_YIELD,
                crate::EXIT,
            ]
            .contains(&k.as_str())
                || known_native.contains(k)
        });
        if !matching {
            continue;
        }
        let vote_only = array(&message["instructions"])?.iter().all(|ix| {
            number(&ix["programIdIndex"])
                .ok()
                .and_then(|i| resolved.get(i as usize))
                .is_some_and(|p| {
                    p == "Vote111111111111111111111111111111111111111"
                        || p == "ComputeBudget111111111111111111111111111111"
                })
        });
        if vote_only {
            continue;
        }
        let mut m = message.clone();
        if !message["transactionConfig"].is_null() {
            let mut config = message["transactionConfig"].clone();
            if !config["priorityFee"].is_null() {
                config["priorityFee"] = json!(number(&config["priorityFee"])?.to_string());
            }
            m["config"] = config;
            if let Some(map) = m.as_object_mut() {
                map.remove("transactionConfig");
            }
        }
        m["accountKeys"] = Value::Array(
            array(&message["accountKeys"])?
                .iter()
                .map(|k| Ok(json!(b64(text(k)?)?)))
                .collect::<Result<_>>()?,
        );
        m["recentBlockhash"] = json!(b64(text(&message["recentBlockhash"])?)?);
        m["instructions"] = Value::Array(
            array(&message["instructions"])?
                .iter()
                .map(instruction)
                .collect::<Result<_>>()?,
        );
        m["versioned"] = json!(entry["version"] != "legacy" && !entry["version"].is_null());
        let mut lookups = Vec::new();
        if let Some(xs) = message["addressTableLookups"].as_array() {
            for lookup in xs {
                lookups.push(json!({"accountKey":b64(text(&lookup["accountKey"])?)?,"writableIndexes":indexes(&lookup["writableIndexes"])?,"readonlyIndexes":indexes(&lookup["readonlyIndexes"]) ?}));
            }
        }
        m["addressTableLookups"] = json!(lookups);
        let mut normalized_meta = meta.clone();
        normalized_meta["fee"] = json!(number(&meta["fee"])?.to_string());
        for part in ["preBalances", "postBalances"] {
            normalized_meta[part] = Value::Array(
                array(&meta[part])?
                    .iter()
                    .map(|n| Ok(json!(number(n)?.to_string())))
                    .collect::<Result<_>>()?,
            );
        }
        let mut inner = Vec::new();
        if let Some(groups) = meta["innerInstructions"].as_array() {
            for g in groups {
                inner.push(json!({"index":number(&g["index"])?,"instructions":array(&g["instructions"])?.iter().map(instruction).collect::<Result<Vec<_>>>()?}));
            }
        }
        normalized_meta["innerInstructions"] = json!(inner);
        normalized_meta["innerInstructionsNone"] = json!(meta["innerInstructions"].is_null());
        normalized_meta["logMessages"] = meta["logMessages"]
            .as_array()
            .cloned()
            .map(Value::Array)
            .unwrap_or_else(|| json!([]));
        normalized_meta["logMessagesNone"] = json!(meta["logMessages"].is_null());
        for (rpc, proto) in [
            ("writable", "loadedWritableAddresses"),
            ("readonly", "loadedReadonlyAddresses"),
        ] {
            let values = meta["loadedAddresses"][rpc]
                .as_array()
                .cloned()
                .unwrap_or_default();
            normalized_meta[proto] = Value::Array(
                values
                    .iter()
                    .map(|v| Ok(json!(b64(text(v)?)?)))
                    .collect::<Result<_>>()?,
            );
        }
        normalized_meta["rewards"] = Value::Array(
            meta["rewards"]
                .as_array()
                .unwrap_or(&Vec::new())
                .iter()
                .map(reward)
                .collect::<Result<_>>()?,
        );
        if let Some(map) = normalized_meta.as_object_mut() {
            map.remove("loadedAddresses");
            map.remove("status");
            if meta["err"].is_null() {
                map.remove("err");
            }
        }
        if !meta["returnData"].is_null() {
            normalized_meta["returnData"] = json!({"programId":b64(text(&meta["returnData"]["programId"])?)?,"data":text(&meta["returnData"]["data"][0])?});
        }
        for n in ["computeUnitsConsumed", "costUnits"] {
            if !meta[n].is_null() {
                normalized_meta[n] = json!(number(&meta[n])?.to_string());
            }
        }
        let signatures: Vec<Value> = array(&original["signatures"])?
            .iter()
            .map(|s| Ok(json!(b64(text(s)?)?)))
            .collect::<Result<_>>()?;
        let first = signatures
            .first()
            .context("RPC transaction has no signature")?;
        let row = json!({"recv_ms":recv_ms,"filters":["rpc_backfill"],"provenance":"rpc_backfill","createdAt":created_at,"transaction":{"slot":slot.to_string(),"transaction":{"signature":first,"isVote":false,"index":index.to_string(),"transaction":{"signatures":signatures,"message":m},"meta":normalized_meta}}});
        // Discover children and newly authorized accounts before filtering later transactions.
        let parsed = Transaction::parse(&row)?;
        observe_native(&parsed, known_native)?;
        transactions.push(row);
    }
    let rewards = array(&b["rewards"])?
        .iter()
        .map(reward)
        .collect::<Result<Vec<_>>>()?;
    let mut block_meta = json!({"slot":slot.to_string(),"blockhash":text(&b["blockhash"])?,"parentSlot":number(&b["parentSlot"])?.to_string(),"parentBlockhash":text(&b["previousBlockhash"])?,"blockHeight":{"blockHeight":number(&b["blockHeight"])?.to_string()},"executedTransactionCount":txs.len().to_string(),"rewards":{"rewards":rewards}});
    if !b["blockTime"].is_null() {
        block_meta["blockTime"] = json!({"timestamp":signed(&b["blockTime"])?.to_string()});
    }
    if !b["numRewardPartitions"].is_null() {
        block_meta["rewards"]["numPartitions"] =
            json!({"numPartitions":number(&b["numRewardPartitions"])?.to_string()});
    }
    Ok(NormalizedBlock {
        block: json!({"recv_ms":recv_ms,"filters":["rpc_backfill"],"provenance":"rpc_backfill","createdAt":created_at,"blockMeta":block_meta}),
        transactions,
        all_transactions: txs.len(),
    })
}

pub fn observe_native(
    transaction: &Transaction,
    known_native: &mut BTreeSet<String>,
) -> Result<()> {
    for ix in &transaction.instructions {
        if ix.program == crate::STAKE {
            match decode::stake_instruction(&ix.data)? {
                StakeInstruction::InitializeChecked
                    if ix.accounts.iter().any(|k| crate::native(k)) =>
                {
                    if let Some(key) = ix.accounts.first() {
                        known_native.insert(key.clone());
                    }
                }
                StakeInstruction::Initialize { staker, .. } if crate::native(&staker) => {
                    if let Some(key) = ix.accounts.first() {
                        known_native.insert(key.clone());
                    }
                }
                StakeInstruction::Authorize {
                    authority: Some(key),
                    withdrawer: false,
                    ..
                } if crate::native(&key) => {
                    if let Some(key) = ix.accounts.first() {
                        known_native.insert(key.clone());
                    }
                }
                StakeInstruction::Authorize {
                    authority: None,
                    withdrawer: false,
                    checked: true,
                } if ix.accounts.iter().any(|k| crate::native(k)) => {
                    if let Some(key) = ix.accounts.first() {
                        known_native.insert(key.clone());
                    }
                }
                StakeInstruction::Split(_)
                | StakeInstruction::MoveStake(_)
                | StakeInstruction::MoveLamports(_)
                    if ix
                        .accounts
                        .first()
                        .is_some_and(|k| known_native.contains(k)) =>
                {
                    if let Some(dst) = ix.accounts.get(1) {
                        known_native.insert(dst.clone());
                    }
                }
                _ => {}
            }
        }
    }

    Ok(())
}

/// Normalize a signature-targeted finalized RPC result at its independently recovered block index.
pub fn transaction(result: &Value, index: u64) -> Result<Value> {
    let slot = number(&result["slot"])?;
    let message = &result["transaction"]["message"];
    let fake = json!({"blockhash":message["recentBlockhash"],"previousBlockhash":message["recentBlockhash"],"parentSlot":slot.saturating_sub(1),"blockHeight":0,"blockTime":result["blockTime"],"rewards":[],"transactions":[{"transaction":result["transaction"],"meta":result["meta"],"version":result["version"]}]});
    let mut known = array(&message["accountKeys"])?
        .iter()
        .map(|k| text(k).map(str::to_owned))
        .collect::<Result<BTreeSet<_>>>()?;
    let mut row = block(slot, &fake, &mut known, 0, "signature_repair")?
        .transactions
        .into_iter()
        .next()
        .context("successful RPC repair transaction was filtered")?;
    row["transaction"]["transaction"]["index"] = json!(index.to_string());
    Ok(row)
}
