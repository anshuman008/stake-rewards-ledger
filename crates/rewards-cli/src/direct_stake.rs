use crate::verify::Rpc;
use anyhow::{Context, Result, ensure};
use rewards_core::{
    STAKE, decode,
    model::{array, number, signed, text},
    rpc_normalize,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub fn parse_pubkey(value: &str) -> std::result::Result<String, String> {
    let mut bytes = [0; 32];
    match bs58::decode(value).onto(&mut bytes) {
        Ok(32) => Ok(value.to_owned()),
        _ => Err("expected a base58-encoded 32-byte Solana public key".to_owned()),
    }
}

pub fn run(wallets: &[String], accounts: &[String], epoch: u64, url: &str) -> Result<Value> {
    let mut rpc = Rpc::new(url)?;
    statement(wallets, accounts, epoch, |method, params| {
        rpc.call(method, params)
    })
}

fn statement(
    wallets: &[String],
    accounts: &[String],
    epoch: u64,
    mut call: impl FnMut(&str, Value) -> Result<Value>,
) -> Result<Value> {
    let head = call("getEpochInfo", json!([{"commitment":"finalized"}]))?;
    ensure!(
        epoch < number(&head["epoch"])?,
        "earned epoch {epoch} has not ended at finalized commitment"
    );

    let explicit: BTreeSet<_> = accounts.iter().collect();
    let wallets: BTreeSet<_> = wallets.iter().collect();
    let mut discovery = BTreeMap::new();
    let mut rows: BTreeMap<_, _> = explicit
        .iter()
        .map(|&key| (key.clone(), json!({"explicitly_selected":true})))
        .collect();
    for wallet in wallets {
        // StakeStateV2 is laid out as variant (4), rent (8), staker (32), withdrawer (32).
        let snapshot = call(
            "getProgramAccounts",
            json!([STAKE,{
                "commitment":"finalized","withContext":true,"encoding":"base64",
                "filters":[{"memcmp":{"offset":44,"bytes":wallet}}]
            }]),
        )?;
        let slot = number(&snapshot["context"]["slot"])?;
        let matches = array(&snapshot["value"])?;
        discovery.insert(wallet, json!({"slot":slot,"accounts":matches.len()}));
        for entry in matches {
            let account = &entry["account"];
            let key = text(&entry["pubkey"])?;
            ensure!(
                account["owner"] == STAKE,
                "{key}: expected Stake Program owner"
            );
            let data = &account["data"];
            ensure!(data[1] == "base64", "{key}: expected base64 account data");
            let state = decode::stake_state(&decode::bytes(text(&data[0])?)?)?;
            ensure!(
                state.withdrawer == *wallet,
                "{key}: stake snapshot does not match requested withdraw authority"
            );
            let row = rows
                .entry(key.to_owned())
                .or_insert_with(|| json!({"explicitly_selected":false}));
            if row["current_account_observation"]["slot"]
                .as_u64()
                .is_none_or(|observed| slot >= observed)
            {
                row["current_account_observation"] = json!({
                    "slot":slot,
                    "withdraw_authority":wallet,
                    "stake_authority":state.staker,
                    "validator_vote_account":state.delegation.map(|d|d.voter),
                });
            }
        }
    }

    let keys: Vec<_> = rows.keys().cloned().collect();
    let mut by_slot = BTreeMap::<u64, Vec<(String, Value)>>::new();
    for chunk in keys.chunks(32) {
        let response = call(
            "getInflationReward",
            json!([chunk,{"epoch":epoch,"commitment":"finalized"}]),
        )?;
        let rewards = array(&response)?;
        ensure!(
            rewards.len() == chunk.len(),
            "inflation response length mismatch"
        );
        for (key, reward) in chunk.iter().zip(rewards) {
            if reward.is_null() {
                rows.get_mut(key)
                    .context("missing selected stake account")?["status"] = json!("no_rpc_credit");
                continue;
            }
            ensure!(
                number(&reward["epoch"])? == epoch,
                "{key}: inflation response epoch mismatch"
            );
            by_slot
                .entry(number(&reward["effectiveSlot"])?)
                .or_default()
                .push((key.clone(), reward.clone()));
        }
    }

    let mut verified = 0;
    let mut total = 0u128;
    for (slot, credits) in by_slot {
        let block = call(
            "getBlock",
            json!([slot,{"commitment":"finalized","transactionDetails":"none","rewards":true}]),
        )?;
        let rewards = block["rewards"].as_array();
        for (key, credit) in credits {
            let row = rows
                .get_mut(&key)
                .context("missing selected stake account")?;
            row["rpc_credit"] = credit;
            let Some(rewards) = rewards else {
                row["status"] = json!("block_rewards_unavailable");
                continue;
            };
            let Some(amount) = matched_credit(rewards, &key, &row["rpc_credit"])? else {
                row["status"] = json!("block_reward_mismatch");
                continue;
            };
            row["status"] = json!("verified_credit");
            row["inflation_received_lamports"] = json!(amount.to_string());
            row["blockhash"] = json!(text(&block["blockhash"])?);
            verified += 1;
            total += u128::from(amount);
        }
    }

    Ok(json!({
        "earned_epoch":epoch,
        "commitment":"finalized",
        "wallet_discovery":discovery,
        "ownership_scope":"Wallet lookup uses current withdrawal authority. Credits are per stake account; ownership at the earned epoch and complete wallet history are unproven.",
        "verified_accounts":verified,
        "accounts_with_unverified_rpc_credits":rows.values().filter(|row|
            row["status"] == "block_rewards_unavailable" || row["status"] == "block_reward_mismatch"
        ).count(),
        "accounts_without_rpc_credits":rows.values().filter(|row|row["status"] == "no_rpc_credit").count(),
        "verified_inflation_subtotal_lamports":total.to_string(),
        "accounts":rows,
    }))
}

fn matched_credit(rewards: &[Value], key: &str, credit: &Value) -> Result<Option<u64>> {
    let mut matched = None;
    for raw in rewards.iter().filter(|r| r["pubkey"] == key) {
        let reward = rpc_normalize::reward(raw)?;
        if matches!(number(&reward["rewardType"])?, 3 | 5) {
            if matched.is_some() {
                return Ok(None);
            }
            matched = Some(reward);
        }
    }
    let Some(reward) = matched else {
        return Ok(None);
    };
    let amount = number(&credit["amount"])?;
    let matches = u64::try_from(signed(&reward["lamports"])?).ok() == Some(amount)
        && number(&reward["postBalance"])? == number(&credit["postBalance"])?;
    Ok(matches.then_some(amount))
}

/// Supply recorded RPC data to the same statement builder used for a live lookup.
pub fn demo() -> Result<Value> {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/stake-rewards-1084.json"))?;
    let epoch = number(&fixture["earned_epoch"])?;
    let credits = fixture["credits"]
        .as_object()
        .context("missing demo credits")?;
    let accounts: Vec<_> = credits.keys().cloned().collect();
    let mut scenarios = Vec::new();
    for (scenario, block) in [
        ("complete", &fixture["block"]),
        ("missing_block", &Value::Null),
    ] {
        let report = statement(&[], &accounts, epoch, |method, params| match method {
            "getEpochInfo" => Ok(json!({"epoch":epoch + 2})),
            "getInflationReward" if params[1]["epoch"] == epoch => {
                let mut results = Vec::new();
                for address in array(&params[0])? {
                    results.push(
                        credits
                            .get(text(address)?)
                            .context("unknown demo account")?,
                    );
                }
                Ok(json!(results))
            }
            "getBlock" if params[0] == fixture["effective_slot"] => Ok(block.clone()),
            _ => anyhow::bail!("request outside demo fixture: {method}"),
        })?;
        scenarios.push(json!({
            "scenario":scenario,
            "earned_epoch":epoch,
            "stake_accounts":accounts.len(),
            "verified_accounts":report["verified_accounts"],
            "unverified_accounts":report["accounts_with_unverified_rpc_credits"],
            "verified_inflation_subtotal_lamports":report["verified_inflation_subtotal_lamports"],
        }));
    }
    Ok(json!(scenarios))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demo_excludes_all_four_credits_when_the_block_is_unavailable() {
        let scenarios = demo().unwrap();
        assert_eq!(scenarios[0]["verified_accounts"], 4);
        assert_eq!(
            scenarios[0]["verified_inflation_subtotal_lamports"],
            "1974616"
        );
        assert_eq!(scenarios[1]["unverified_accounts"], 4);
        assert_eq!(scenarios[1]["verified_accounts"], 0);
        assert_eq!(scenarios[1]["verified_inflation_subtotal_lamports"], "0");
    }

    #[test]
    fn requires_unambiguous_stake_credit_and_matching_post_balance() {
        let credit = json!({"amount":42,"postBalance":10042});
        let reward =
            json!({"pubkey":"stake","rewardType":"Staking","lamports":42,"postBalance":10042});
        let single_reward = std::slice::from_ref(&reward);
        assert_eq!(
            matched_credit(single_reward, "stake", &credit).unwrap(),
            Some(42)
        );
        assert_eq!(
            matched_credit(&[reward.clone(), reward.clone()], "stake", &credit).unwrap(),
            None
        );
        assert_eq!(
            matched_credit(single_reward, "other", &credit).unwrap(),
            None
        );
        let mut wrong_amount = credit.clone();
        wrong_amount["amount"] = json!(41);
        assert_eq!(
            matched_credit(single_reward, "stake", &wrong_amount).unwrap(),
            None
        );
        let mut wrong_balance = credit.clone();
        wrong_balance["postBalance"] = json!(10043);
        assert_eq!(
            matched_credit(single_reward, "stake", &wrong_balance).unwrap(),
            None
        );
        let mut non_stake = reward;
        non_stake["rewardType"] = json!("Voting");
        assert_eq!(
            matched_credit(&[non_stake], "stake", &credit).unwrap(),
            None
        );
    }
}
