use super::*;
use anyhow::Context;
use base64::{Engine, engine::general_purpose::STANDARD};
use rewards_core::history;
use std::collections::BTreeMap;

pub fn states(root: &Path) -> Result<BTreeMap<String, Value>> {
    let mut out = BTreeMap::<String, (u64, Value)>::new();
    for folder in ["claim-state", "extra-state"] {
        if !root.join(folder).exists() {
            continue;
        }
        for e in fs::read_dir(root.join(folder))? {
            let v = read(e?.path())?;
            let slot = number(&v["result"]["context"]["slot"])?;
            for (k, account) in array(&v["params"][0])?
                .iter()
                .zip(array(&v["result"]["value"])?)
            {
                let key = text(k)?.to_owned();
                match out.get(&key) {
                    Some((old_slot, old)) if *old_slot == slot => ensure!(
                        old == account,
                        "finalized account responses disagree at same context slot"
                    ),
                    Some((old_slot, _)) if *old_slot > slot => {}
                    _ => {
                        out.insert(key, (slot, account.clone()));
                    }
                }
            }
        }
    }
    Ok(out.into_iter().map(|(k, (_, v))| (k, v)).collect())
}
pub fn claims(root: &Path, epoch: u64, url: &str) -> Result<Value> {
    let raw = states(root)?;
    let mut rpc = Rpc::new(url)?;
    let info = cached_rpc(
        &mut rpc,
        root,
        "getEpochInfo",
        json!([{"commitment":"finalized"}]),
    )?;
    let current = number(&info["epoch"])?;
    let trees = read(root.join("jito-trees.json"))?;
    let leaves = read(root.join("jito-entitlements.json"))?;
    let mut tree_results = BTreeMap::new();
    let mut roots_ok = 0;
    let mut roots_bad = Vec::new();
    for t in array(&trees)? {
        let key = text(&t["distribution"])?;
        let program = text(&t["program"])?;
        let result = if let Some(a) = raw.get(key).filter(|x| !x.is_null()) {
            ensure!(a["owner"] == program, "distribution owner mismatch");
            let decoded =
                history::distribution_state(program, &STANDARD.decode(text(&a["data"][0])?)?)?;
            let valid = json!(decoded.root) == t["computed_root"]
                && decoded.earned_epoch == epoch
                && decoded.max_total_claim == t["max_total_claim"]
                && decoded.max_nodes == number(&t["leaf_count"])?;
            if valid {
                roots_ok += 1;
            } else {
                roots_bad.push(key.to_owned());
            }
            let unclaimed = decoded
                .max_total_claim
                .parse::<u64>()?
                .checked_sub(decoded.claimed.parse::<u64>()?)
                .context("Jito claimed total exceeds distribution cap")?;
            json!({"verified":valid,"decoded":decoded,"unclaimed_cap_lamports":unclaimed.to_string(),"note":"cap remainder includes any unallocated rounding dust; not a sum of Native leaf entitlements"})
        } else {
            json!({"verified":false,"reason":"distribution account unavailable or not yet fetched"})
        };
        tree_results.insert(key.to_owned(), result);
    }
    let mut records = Vec::new();
    let mut totals = BTreeMap::<String, (usize, u128)>::new();
    let mut payers = BTreeMap::<String, usize>::new();
    let mut slots = Vec::new();
    let mut mismatches = Vec::new();
    for leaf in array(&leaves["all"])? {
        let distribution = text(&leaf["distribution"])?;
        let tree = &tree_results[distribution];
        let amount = number(&leaf["amount"])?;
        let key = text(&leaf["claim_status_account"])?;
        let mut state = "unknown";
        let mut decoded = None;
        if tree["verified"] == true
            && let Some(account) = raw.get(key)
        {
            if account.is_null() {
                state = if current > number(&tree["decoded"]["expires_at"])? {
                    "unknown_after_expiry"
                } else {
                    "claimable"
                };
            } else {
                let program = text(&leaf["program"])?;
                ensure!(account["owner"] == program, "claim status owner mismatch");
                let s =
                    history::claim_state(program, &STANDARD.decode(text(&account["data"][0])?)?)?;
                let matches = s.claimant.as_ref().is_none_or(|k| leaf["claimant"] == *k)
                    && s.amount.as_ref().is_none_or(|a| a == &amount.to_string());
                if s.claimed && matches {
                    state = "received";
                    *payers.entry(s.payer.clone()).or_default() += 1;
                    if let Some(slot) = s.slot {
                        slots.push(slot);
                    }
                } else {
                    mismatches
                        .push(json!({"claimant":leaf["claimant"],"claim_status":key,"decoded":s}));
                    state = "suspense";
                }
                decoded = Some(s);
            }
        }
        let counter = totals.entry(state.into()).or_default();
        counter.0 += 1;
        counter.1 += u128::from(amount);
        records.push(json!({"earned_epoch":epoch,"stake_account":leaf["claimant"],"user":leaf["withdraw_authority"],"rail":leaf["rail"],"entitled_lamports":amount.to_string(),"state":state,"distribution":distribution,"claim_status":key,"claim_state":decoded,"merkle_root_verified":tree["verified"],"owner_attribution_evidence":"official published epoch stake metadata; authority fields are not committed in Jito leaf hash"}));
    }
    atomic(&root.join("jito-register.json"), &json!(records))?;
    atomic(
        &root.join("jito-root-verification.json"),
        &json!(tree_results),
    )?;
    slots.sort_unstable();
    let v = json!({"earned_epoch":epoch,"observed_current_epoch":current,"verified_distribution_roots":roots_ok,"mismatching_roots":roots_bad,"native_leaf_count":records.len(),"totals":totals.into_iter().map(|(k,(count,amount))|(k,json!({"leaves":count,"lamports":amount.to_string()}))).collect::<BTreeMap<_,_>>(),"claim_status_mismatches":mismatches,"payers":payers,"first_claim_slot":slots.first(),"last_claim_slot":slots.last(),"unique_claim_slots":slots.iter().collect::<BTreeSet<_>>().len(),"claim_delay_slots_min":slots.first().map(|s|s-(epoch+1)*rewards_core::MAINNET_SLOTS_PER_EPOCH),"claim_delay_slots_max":slots.last().map(|s|s-(epoch+1)*rewards_core::MAINNET_SLOTS_PER_EPOCH),"per_leaf_source":"reconstructed public Jito merkle trees, chain root equality and unique ClaimStatus PDA; received transaction balance effects checked separately for audit cohort"});
    atomic(&root.join("jito-summary.json"), &v)?;
    Ok(v)
}

fn inflation(root: &Path) -> Result<BTreeMap<(u64, String), Value>> {
    let mut out = BTreeMap::new();
    for e in fs::read_dir(root.join("inflation"))? {
        let v = read(e?.path())?;
        let epoch = number(&v["params"][1]["epoch"])?;
        for (key, r) in array(&v["params"][0])?.iter().zip(array(&v["result"])?) {
            let k = (epoch, text(key)?.to_owned());
            if let Some(old) = out.insert(k, r.clone()) {
                ensure!(old == *r, "historical inflation RPC responses disagree");
            }
        }
    }
    Ok(out)
}
fn account_bytes(v: &Value) -> Result<Vec<u8>> {
    Ok(STANDARD.decode(text(&v["data"][0])?)?)
}
fn put_total(map: &mut BTreeMap<String, i128>, key: &str, amount: i128) {
    *map.entry(key.into()).or_default() += amount;
}

fn history_coverage(root: &Path, key: &str, start: u64, end: u64) -> Result<Value> {
    let mut missing = Vec::new();
    let mut complete = false;
    let mut signatures = 0;
    for page in 0..20 {
        let p = root.join("signatures").join(format!("{key}-{page}.json"));
        if !p.exists() {
            break;
        }
        let v = read(p)?;
        let rows = array(&v["result"])?;
        for r in rows {
            let slot = number(&r["slot"])?;
            if slot < start || slot > end || !r["err"].is_null() {
                continue;
            }
            signatures += 1;
            let signature = text(&r["signature"])?;
            let p = root.join("transactions").join(format!("{signature}.json"));
            if (!p.exists() || read(p)?["result"].is_null())
                && !root
                    .join("archive-transactions")
                    .join(format!("{signature}.json"))
                    .exists()
            {
                missing.push(signature.to_owned());
            }
        }
        if rows.len() < 1000
            || rows
                .last()
                .is_some_and(|r| number(&r["slot"]).is_ok_and(|s| s < start))
        {
            complete = true;
            break;
        }
    }
    Ok(
        json!({"pages_complete":complete,"successful_signatures_in_window":signatures,"missing_transactions":missing,"complete":complete&&missing.is_empty()}),
    )
}

/// Independent historical balance proof. No absent account write is fabricated.
pub fn audit(root: &Path, epoch: u64) -> Result<Value> {
    collect::normalize_cached(root)?;
    let cohort = read(root.join("cohort.json"))?;
    let mut target_map = cohort["accounts"]
        .as_object()
        .context("cohort accounts")?
        .clone();
    if root.join("supplemental-accounts.json").exists() {
        for (k, v) in read(root.join("supplemental-accounts.json"))?
            .as_object()
            .context("supplemental accounts")?
        {
            target_map.entry(k.clone()).or_insert_with(|| v.clone());
        }
    }
    let targets = &target_map;
    let keys: BTreeSet<_> = targets.keys().cloned().collect();
    let metadata = read(root.join("epoch-native-accounts.json"))?;
    let metadata = metadata.as_object().context("epoch Native metadata")?;
    let anchors = inflation(root)?;
    let raw = states(root)?;
    let mut archive_rewards = BTreeMap::new();
    let mut other_runtime = Vec::new();
    let mut archive_stats = Vec::new();
    let mut crosscheck_bad = Vec::new();
    let mut crosscheck_count = 0;
    let mut crosscheck_null = 0;
    for payout_epoch in epoch + 1..=1083 {
        let mut slots = Vec::new();
        let mut entries = 0;
        let mut network_types = BTreeMap::<u64, usize>::new();
        for e in fs::read_dir(root.join("old-faithful").join(payout_epoch.to_string()))? {
            let p = e?.path();
            if p.extension().and_then(|x| x.to_str()) != Some("json") {
                continue;
            }
            let v = read(p)?;
            let slot = number(&v["slot"])?;
            let mut has_staking = false;
            for r in array(&v["rewards"])? {
                let kind = number(&r["reward_type"])?;
                *network_types.entry(kind).or_default() += 1;
                if kind != 3 && kind != 5 {
                    if metadata.contains_key(text(&r["pubkey"])?)
                        && rewards_core::model::signed(&r["lamports"])? != 0
                    {
                        other_runtime.push(json!({"slot":slot,"reward":r}));
                    }
                    continue;
                }
                has_staking = true;
                entries += 1;
                let k = (payout_epoch - 1, text(&r["pubkey"])?.to_owned());
                if anchors.contains_key(&k) {
                    ensure!(
                        archive_rewards.insert(k, (slot, r.clone())).is_none(),
                        "duplicate archive reward"
                    );
                }
            }
            if has_staking {
                slots.push(slot);
            }
        }
        slots.sort_unstable();
        archive_stats.push(json!({"payout_epoch":payout_epoch,"first_inflation_slot":slots.first(),"last_inflation_slot":slots.last(),"inflation_blocks":slots.len(),"network_inflation_entries":entries,"reward_types":network_types,"range_scanned":[payout_epoch*rewards_core::MAINNET_SLOTS_PER_EPOCH,payout_epoch*rewards_core::MAINNET_SLOTS_PER_EPOCH+799]}));
    }
    for ((earned, key), r) in &anchors {
        if *earned >= 1083 {
            continue;
        }
        let a = archive_rewards.get(&(*earned, key.clone()));
        if r.is_null() {
            crosscheck_null += 1;
            if a.is_some() {
                crosscheck_bad.push(json!({"earned_epoch":earned,"account":key,"reason":"RPC null but archive reward exists"}));
            }
        } else {
            crosscheck_count += 1;
            let ok = a.is_some_and(|(slot, a)| {
                number(&r["amount"]).ok() == number(&a["lamports"]).ok()
                    && number(&r["postBalance"]).ok() == number(&a["post_balance"]).ok()
                    && number(&r["effectiveSlot"]).ok() == Some(*slot)
            });
            if !ok {
                crosscheck_bad
                    .push(json!({"earned_epoch":earned,"account":key,"rpc":r,"archive":a}));
            }
        }
    }
    let archive_check = json!({"ranges":archive_stats,"positive_rpc_crosschecks":crosscheck_count,"null_rpc_crosschecks":crosscheck_null,"mismatches":crosscheck_bad,"right_anchor":"earned epoch 1083 payout in epoch 1084 is RPC-only: epoch-1084 CAR not available"});
    atomic(&root.join("archive-crosscheck.json"), &archive_check)?;
    let mut txs = Vec::new();
    for e in fs::read_dir(root.join("normalized"))? {
        txs.push(rewards_core::model::Transaction::parse(&read(e?.path())?)?);
    }
    txs.sort_by_key(|t| (t.slot, t.index, t.signature.clone()));
    // A later successful Bonds proof can identify a Split-created recipient only when the
    // complete intervening history contains no withdrawer rotation or re-initialization.
    // This seeds authority metadata at creation, never raw Stake bytes or a prior balance.
    let mut claim_authorities = BTreeMap::<String, Vec<(u64, u64, String, String, String)>>::new();
    for t in txs.iter().filter(|t| !t.failed) {
        for ix in &t.instructions {
            if let Some(c) = history::claim_proof(ix)?
                && c.rail == "bonds_settlement"
                && let (Some(staker), Some(withdrawer)) = (c.staker, c.withdrawer)
            {
                claim_authorities.entry(c.claimant).or_default().push((
                    t.slot,
                    t.index,
                    staker,
                    withdrawer,
                    t.signature.clone(),
                ));
            }
        }
    }
    let mut creation_identities = BTreeMap::<(String, String), (decode::StakeState, Value)>::new();
    for t in txs.iter().filter(|t| !t.failed) {
        for ix in t
            .instructions
            .iter()
            .filter(|ix| ix.program == rewards_core::STAKE)
        {
            if !matches!(
                decode::stake_instruction(&ix.data)?,
                decode::StakeInstruction::Split(_)
            ) {
                continue;
            }
            let Some(key) = ix.accounts.get(1).filter(|k| keys.contains(*k)) else {
                continue;
            };
            let Some(staker) = ix.accounts.get(2).filter(|k| rewards_core::native(k)) else {
                continue;
            };
            if history::creation_anchor(t, key, epoch)?.is_none() {
                continue;
            }
            let Some(proofs) = claim_authorities.get(key) else {
                continue;
            };
            let Some((slot, index, claim_staker, withdrawer, signature)) = proofs
                .iter()
                .find(|(slot, index, ..)| (*slot, *index) >= (t.slot, t.index))
            else {
                continue;
            };
            if staker != claim_staker
                || history_coverage(root, key, t.slot, *slot)?["complete"] != true
            {
                continue;
            }
            let intervening_change = txs
                .iter()
                .filter(|other| {
                    (other.slot, other.index) >= (t.slot, t.index)
                        && (other.slot, other.index) <= (*slot, *index)
                })
                .any(|other| {
                    other.instructions.iter().any(|op| {
                        op.program == rewards_core::STAKE
                            && match decode::stake_instruction(&op.data) {
                                Ok(
                                    decode::StakeInstruction::Authorize {
                                        withdrawer: true, ..
                                    }
                                    | decode::StakeInstruction::Initialize { .. }
                                    | decode::StakeInstruction::InitializeChecked,
                                ) => op.accounts.first() == Some(key),
                                Ok(decode::StakeInstruction::Split(_)) => {
                                    op.accounts.get(1) == Some(key)
                                        && !(other.signature == t.signature && op.path == ix.path)
                                }
                                _ => false,
                            }
                    })
                });
            if intervening_change {
                continue;
            }
            creation_identities.insert((t.signature.clone(),key.clone()),(decode::StakeState{variant:1,staker:staker.clone(),withdrawer:withdrawer.clone(),..Default::default()},json!({"basis":"Native Split signer + later successful Bonds authority leaf; complete intervening account history with no withdrawer rotation or reinitialization","claim_signature":signature,"claim_slot":slot})));
        }
    }
    let mut events = Vec::new();
    for key in &keys {
        for earned in epoch + 1..=1083 {
            if let Some(r) = anchors.get(&(earned, key.clone())).filter(|x| !x.is_null()) {
                let post = number(&r["postBalance"])?;
                let amount = number(&r["amount"])?;
                let of = archive_rewards.get(&(earned, key.clone()));
                events.push(history::BalanceEvent {
                    pubkey: key.clone(),
                    slot: number(&r["effectiveSlot"])?,
                    position: 0,
                    signature: None,
                    kind: "inflation".into(),
                    pre: post
                        .checked_sub(amount)
                        .context("inflation underflow")?
                        .to_string(),
                    post: post.to_string(),
                    delta: amount.to_string(),
                    evidence: if of.is_some() {
                        "old_faithful CID authenticated reward + independent getInflationReward"
                    } else {
                        "getInflationReward; CAR unavailable for right anchor"
                    }
                    .into(),
                });
            }
        }
    }
    for r in &other_runtime {
        let reward = &r["reward"];
        let key = text(&reward["pubkey"])?;
        if keys.contains(key) {
            let post = number(&reward["post_balance"])?;
            let delta = rewards_core::model::signed(&reward["lamports"])?;
            events.push(history::BalanceEvent {
                pubkey: key.into(),
                slot: number(&r["slot"])?,
                position: 0,
                signature: None,
                kind: "unknown_runtime".into(),
                pre: (i128::from(post) - delta).to_string(),
                post: post.to_string(),
                delta: delta.to_string(),
                evidence: "Old Faithful reward type outside inflation; suspense".into(),
            });
        }
    }
    atomic(
        &root.join("other-native-runtime-rewards.json"),
        &json!(other_runtime),
    )?;
    let mut flows = Vec::new();
    let mut issues = Vec::new();
    let mut lineage = Vec::new();
    let mut claims = Vec::<Value>::new();
    let mut receipt_identities = BTreeMap::<String, usize>::new();
    let mut duplicate_receipts = Vec::new();
    let mut tx_conservation_errors = 0;
    let mut priority_controls = Vec::new();
    let mut states = BTreeMap::<String, decode::StakeState>::new();
    let mut moves = Vec::new();
    for t in &txs {
        let mut account_map = BTreeMap::new();
        for (i, key) in t.keys.iter().enumerate() {
            let state = if let Some((state, _)) =
                creation_identities.get(&(t.signature.clone(), key.clone()))
            {
                Some(state.clone())
            } else if let Some(s) = states.get(key) {
                Some(s.clone())
            } else {
                metadata.get(key).map(|m| decode::StakeState {
                    variant: 1,
                    staker: m["staker"].as_str().unwrap_or("").into(),
                    withdrawer: m["user"].as_str().unwrap_or("").into(),
                    ..Default::default()
                })
            };
            if let Some(state) = state {
                account_map.insert(
                    key.clone(),
                    rewards_core::model::Account {
                        pubkey: key.clone(),
                        lamports: t.pre[i],
                        data_b64: String::new(),
                        state,
                        slot: 0,
                        signature: None,
                        write_version: 0,
                    },
                );
            }
        }
        // A successful Bonds claim checks destination authorities against the authenticated leaf.
        // This is evidence for an otherwise undiscovered recipient, not fabricated Stake bytes.
        for ix in &t.instructions {
            if let Some(c) = history::claim_proof(ix)?
                && c.staker.as_deref().is_some_and(rewards_core::native)
                && let Some(i) = t.keys.iter().position(|k| k == &c.claimant)
            {
                account_map
                    .entry(c.claimant.clone())
                    .and_modify(|a| {
                        if a.state.staker.is_empty() || a.state.withdrawer.is_empty() {
                            a.state = decode::StakeState {
                                variant: 1,
                                staker: c.staker.clone().unwrap_or_default(),
                                withdrawer: c.withdrawer.clone().unwrap_or_default(),
                                ..Default::default()
                            };
                        }
                    })
                    .or_insert_with(|| rewards_core::model::Account {
                        pubkey: c.claimant,
                        lamports: t.pre[i],
                        data_b64: String::new(),
                        state: decode::StakeState {
                            variant: 1,
                            staker: c.staker.unwrap_or_default(),
                            withdrawer: c.withdrawer.unwrap_or_default(),
                            ..Default::default()
                        },
                        slot: 0,
                        signature: None,
                        write_version: 0,
                    });
            }
        }
        let mut engine = rewards_core::ledger::Engine::new(account_map, BTreeMap::new(), &[]);
        if let Err(e) = engine.transaction(t) {
            issues.push(json!({"signature":t.signature,"slot":t.slot,"reason":format!("classifier failed: {e:#}")}));
        }
        tx_conservation_errors += engine.tx_conservation_errors;
        if engine.tx_conservation_errors > 0 {
            issues.push(json!({"signature":t.signature,"slot":t.slot,"reason":"whole-transaction pre/post balance sum does not equal negative fee"}));
        }
        for (k, a) in &engine.accounts {
            states.insert(k.clone(), a.state.clone());
        }
        for ix in &t.instructions {
            if ix.program == rewards_core::STAKE
                && let Ok(op) = decode::stake_instruction(&ix.data)
                && matches!(
                    op,
                    decode::StakeInstruction::MoveLamports(_)
                        | decode::StakeInstruction::MoveStake(_)
                        | decode::StakeInstruction::Merge
                        | decode::StakeInstruction::Split(_)
                )
                && ix.accounts.iter().take(2).any(|k| keys.contains(k))
            {
                moves.push(json!({"signature":t.signature,"slot":t.slot,"fee_payer":t.keys.first(),"op":op,"accounts":ix.accounts.iter().take(2).collect::<Vec<_>>(),"via_native_proxy":ix.ancestors.iter().any(|p|p==rewards_core::PROXY)}));
            }
            let Some(c) = history::claim_proof(ix)? else {
                continue;
            };
            let native = metadata.contains_key(&c.claimant)
                || c.staker.as_deref().is_some_and(rewards_core::native);
            if !native && ix.program != rewards_core::PRIORITY {
                continue;
            }
            let mut earned = None;
            let mut vote = None;
            let mut authenticated = false;
            let mut source = String::new();
            if ix.program == rewards_core::BONDS {
                let bond = ix.accounts.get(1).context("bond")?;
                let bytes = bs58::decode(bond).into_vec()?;
                for e in epoch.saturating_sub(10)..=t.slot / rewards_core::MAINNET_SLOTS_PER_EPOCH {
                    let (pda, _) = history::find_program_address(
                        &[
                            b"settlement_account",
                            &bytes,
                            &c.computed_root,
                            &e.to_le_bytes(),
                        ],
                        rewards_core::BONDS,
                    )?;
                    if pda == c.distribution {
                        earned = Some(e);
                        authenticated = true;
                        source =
                            "submitted proof -> root -> epoch/bond committed Settlement PDA".into();
                        break;
                    }
                }
                if let Some(a) = raw.get(bond).filter(|v| !v.is_null()) {
                    ensure!(a["owner"] == rewards_core::BONDS, "wrong bond owner");
                    let b = account_bytes(a)?;
                    ensure!(
                        b.get(..8) == Some(&history::hashv(&[b"account:Bond"])[..8]),
                        "bond discriminator"
                    );
                    vote = Some(decode::pubkey(b.get(40..72).context("bond vote")?));
                }
                if let Some(a) = raw.get(&c.distribution).filter(|v| !v.is_null()) {
                    let s = history::settlement_state(&account_bytes(a)?)?;
                    authenticated &= s.root == c.computed_root && Some(s.earned_epoch) == earned;
                    source.push_str("; live Settlement root crosscheck");
                }
            } else if let Some(a) = raw.get(&c.distribution).filter(|v| !v.is_null()) {
                ensure!(a["owner"] == ix.program, "wrong Jito owner");
                let s = history::distribution_state(&ix.program, &account_bytes(a)?)?;
                authenticated = s.root == Some(c.computed_root);
                earned = Some(s.earned_epoch);
                vote = Some(s.vote);
                source = "submitted proof matches live distribution root".into();
            }
            let status_pda = if ix.program == rewards_core::BONDS {
                history::find_program_address(
                    &[
                        b"claims_account",
                        &bs58::decode(&c.distribution).into_vec()?,
                    ],
                    rewards_core::BONDS,
                )?
                .0
            } else {
                history::find_program_address(
                    &[
                        b"CLAIM_STATUS",
                        &bs58::decode(&c.claimant).into_vec()?,
                        &bs58::decode(&c.distribution).into_vec()?,
                    ],
                    &ix.program,
                )?
                .0
            };
            authenticated &= status_pda == c.status;
            let marker = if let Some(a) = raw.get(&c.status).filter(|v| !v.is_null()) {
                ensure!(a["owner"] == ix.program, "wrong claim marker owner");
                let bytes = account_bytes(a)?;
                if ix.program == rewards_core::BONDS {
                    let marked =
                        history::settlement_claim_bit(&bytes, c.index.context("Bonds index")?)?;
                    authenticated &= marked;
                    json!({"live_claim_bitmap_set":marked})
                } else {
                    let s = history::claim_state(&ix.program, &bytes)?;
                    authenticated &= s.claimed
                        && s.amount.as_ref().is_none_or(|a| a == &c.amount)
                        && s.claimant.as_ref().is_none_or(|k| k == &c.claimant);
                    json!({"live_claim_status":s})
                }
            } else {
                json!({"unavailable":"closed or not fetched; successful on-chain claim authenticates submitted leaf, not unsubmitted leaves"})
            };
            let receipt = engine
                .receipts
                .iter()
                .find(|r| r.pubkey == c.claimant && r.rail == c.rail && r.lamports == c.amount);
            let delta = |key: &str| {
                t.keys
                    .iter()
                    .position(|k| k == key)
                    .map(|i| i128::from(t.post[i]) - i128::from(t.pre[i]))
            };
            let same_source_total = t
                .instructions
                .iter()
                .filter_map(|i| history::claim_proof(i).ok().flatten())
                .filter(|other| other.distribution == c.distribution)
                .map(|other| other.amount.parse::<i128>())
                .collect::<std::result::Result<Vec<_>, _>>()?
                .iter()
                .sum::<i128>();
            let control_exact = !native
                && delta(&c.claimant) == Some(c.amount.parse()?)
                && delta(&c.distribution) == Some(-same_source_total);
            let exact = receipt.is_some() || control_exact;
            let mut record = json!({"earned_epoch":earned,"received_slot":t.slot,"signature":t.signature,"instruction":ix.path,"rail":c.rail,"stake_account":c.claimant,"native_membership_evidence":if c.staker.is_some(){"claim argument authenticated in merkle leaf"}else{"epoch-1080 published stake metadata; historical membership transitions separately decoded"},"user":c.withdrawer.clone().or_else(||metadata.get(&c.claimant).and_then(|v|v["user"].as_str()).map(str::to_owned)),"amount":c.amount,"entitled_lamports":c.amount,"state":if authenticated&&exact{"received"}else{"suspense"},"merkle_verified":authenticated,"claim_marker":marker,"claim_pda_verified":status_pda==c.status,"balance_credit_matches_leaf":exact,"distribution":c.distribution,"computed_root":c.computed_root,"claim_status":c.status,"index":c.index,"validator_vote":vote,"fee_payer":t.keys.first(),"outer_submitter":ix.ancestors,"delay_slots_after_earned_epoch":earned.map(|e|t.slot.saturating_sub((e+1)*rewards_core::MAINNET_SLOTS_PER_EPOCH)),"evidence":source,"proof":c.proof,"native":native,"entitlement_identity":if c.staker.is_some(){json!({"staker":c.staker,"withdrawer":c.withdrawer,"index":c.index,"note":"Bonds leaf commits authority pair, not destination pubkey; this stake account is the actual receipt target"})}else{json!({"stake_account":c.claimant})}});
            if native {
                let id = if let Some(index) = c.index {
                    format!("{}:{}:{index}", c.rail, c.distribution)
                } else {
                    format!("{}:{}", c.rail, c.status)
                };
                record["receipt_identity"] = json!(id);
                if let Some(prior) = receipt_identities.insert(id.clone(), claims.len()) {
                    record["state"] = json!("suspense");
                    record["reason"] = json!("duplicate received entitlement identity");
                    claims[prior]["state"] = json!("suspense");
                    duplicate_receipts
                        .push(json!({"identity":id,"first":prior,"second_signature":t.signature}));
                }
                claims.push(record);
            } else {
                priority_controls.push(record);
            }
        }
        let mut tx_events = history::transaction_events(t, &keys);
        for e in &mut tx_events {
            let kinds: BTreeSet<_> = engine
                .flows
                .iter()
                .filter(|f| f.pubkey == e.pubkey)
                .map(|f| f.kind.clone())
                .collect();
            e.kind = if kinds.is_empty() {
                "unknown".into()
            } else {
                kinds.into_iter().collect::<Vec<_>>().join("+")
            };
        }
        events.extend(tx_events);
        flows.extend(engine.flows);
        issues.extend(engine.suspense.iter().map(|s| json!(s)));
        lineage.extend(engine.lineage);
    }
    let end_cut = 1084 * rewards_core::MAINNET_SLOTS_PER_EPOCH + 799;
    let mut proofs = Vec::new();
    let mut history_complete = 0;
    let mut closure_anchors = 0;
    let mut creation_anchors = 0;
    let mut fully_reconciled = 0;
    let mut balance_linked = 0;
    let mut missing_anchor = 0;
    let mut kind_totals = BTreeMap::new();
    let mut residuals = BTreeMap::<String, usize>::new();
    for (key, meta) in targets {
        let coverage = history_coverage(
            root,
            key,
            (epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH,
            end_cut,
        )?;
        history_complete += usize::from(coverage["complete"] == true);
        let opening = anchors.get(&(epoch, key.clone())).filter(|v| !v.is_null());
        let closing = anchors.get(&(1083, key.clone())).filter(|v| !v.is_null());
        let closure = txs
            .iter()
            .rev()
            .filter(|t| t.slot <= end_cut)
            .find_map(|t| {
                t.keys
                    .iter()
                    .position(|k| k == key)
                    .filter(|i| t.pre[*i] != t.post[*i])
                    .map(|i| (t, t.post[i]))
            });
        let derived_close = closing.is_none()
            && coverage["complete"] == true
            && closure.is_some_and(|(_, post)| post == 0);
        let creation = if opening.is_none() {
            txs.iter()
                .filter(|t| {
                    t.slot >= (epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH
                        && t.slot <= end_cut
                })
                .find_map(|t| match history::creation_anchor(t, key, epoch) {
                    Ok(Some(a)) => Some(Ok((a, t.signature.clone()))),
                    Ok(None) => None,
                    Err(e) => Some(Err(e)),
                })
                .transpose()?
        } else {
            None
        };
        let a = if let Some(a) = opening {
            history::Anchor {
                slot: number(&a["effectiveSlot"])?,
                post: number(&a["postBalance"])?.to_string(),
                earned_epoch: epoch,
                position: 0,
            }
        } else if let Some((a, _)) = &creation {
            creation_anchors += 1;
            a.clone()
        } else {
            missing_anchor += 1;
            proofs.push(json!({"stake_account":key,"user":meta["user"],"state":"pending","reason":"missing opening inflation or proven zero-prebalance creation anchor","opening":opening,"closing":closing,"history":coverage}));
            continue;
        };
        let b = if let Some(b) = closing {
            history::Anchor {
                slot: number(&b["effectiveSlot"])?,
                post: number(&b["postBalance"])?.to_string(),
                earned_epoch: 1083,
                position: 0,
            }
        } else if derived_close {
            closure_anchors += 1;
            history::Anchor {
                slot: end_cut,
                post: "0".into(),
                earned_epoch: 1083,
                position: 0,
            }
        } else {
            missing_anchor += 1;
            proofs.push(json!({"stake_account":key,"user":meta["user"],"state":"pending","reason":"missing independent closing inflation anchor and no proven terminal closure","opening":a,"closing":closing,"history":coverage}));
            continue;
        };
        let proof = history::balance_chain(key, a, b, &events)?;
        balance_linked += usize::from(proof.linked);
        let mut classified = BTreeMap::new();
        let mut unknown = events.iter().any(|e| {
            e.pubkey == *key
                && e.kind == "unknown_runtime"
                && (e.slot, e.position) > (proof.opening.slot, proof.opening.position)
                && (e.slot, e.position) <= (proof.closing.slot, proof.closing.position)
        });
        for e in events.iter().filter(|e| {
            e.pubkey == *key
                && (e.slot, e.position) > (proof.opening.slot, proof.opening.position)
                && (e.slot, e.position) <= (proof.closing.slot, proof.closing.position)
                && e.kind == "inflation"
        }) {
            put_total(&mut classified, "inflation", e.delta.parse()?);
        }
        for f in flows.iter().filter(|f| {
            let sig = f.event.split(':').next().unwrap_or("");
            let position = txs
                .iter()
                .find(|t| t.signature == sig)
                .map_or(2, |t| t.index * 2 + 2);
            f.pubkey == *key
                && (f.slot, position) > (proof.opening.slot, proof.opening.position)
                && (f.slot, position) <= (proof.closing.slot, proof.closing.position)
        }) {
            if f.kind == "unknown" {
                unknown = true;
            } else {
                put_total(&mut classified, &f.kind, f.lamports.parse()?);
            }
        }
        let classified_sum: i128 = classified.values().sum();
        let residual = proof.closing.post.parse::<i128>()?
            - proof.opening.post.parse::<i128>()?
            - classified_sum;
        let claim_pending = claims.iter().any(|c| {
            c["stake_account"] == *key
                && number(&c["received_slot"])
                    .is_ok_and(|s| s > proof.opening.slot && s <= proof.closing.slot)
                && c["state"] != "received"
        });
        let classifier_issue = issues.iter().any(|i| {
            i["pubkey"] == *key
                || i["signature"].as_str().is_some_and(|sig| {
                    txs.iter()
                        .any(|t| t.signature == sig && t.keys.contains(key))
                })
        });
        let good = !classifier_issue
            && proof.linked
            && !unknown
            && residual == 0
            && !claim_pending
            && coverage["complete"] == true;
        fully_reconciled += usize::from(good);
        *residuals.entry(residual.to_string()).or_default() += 1;
        for (k, v) in &classified {
            put_total(&mut kind_totals, k, *v);
        }
        let mut account_proof = json!({"stake_account":key,"user":meta["user"],"state":if good{"reconciled"}else{"pending"},"chain":proof,"classified_flows":classified.into_iter().map(|(k,v)|(k,v.to_string())).collect::<BTreeMap<_,_>>(),"classified_residual":residual.to_string(),"unknown_flow":unknown,"claim_pending":claim_pending,"classifier_issue":classifier_issue,"history":coverage,"closing_anchor_source":if derived_close{"terminal zero postBalance + complete signature/transaction history through cut"}else{"independent getInflationReward"},"closure_signature":if derived_close{closure.map(|(t,_)|t.signature.clone())}else{None}});
        if let Some((anchor, signature)) = &creation {
            account_proof["creation_anchor"] = json!({"anchor":anchor,"signature":signature,"basis":"successful Initialize or Split destination with zero transaction preBalance; observed generation starts immediately before creation","authority_evidence":creation_identities.get(&(signature.clone(),key.clone())).map(|(_,e)|e)});
        }
        proofs.push(account_proof);
    }
    let mut receipt_totals = BTreeMap::<String, (usize, u128)>::new();
    for c in &claims {
        let k = format!(
            "{}:{}:{}",
            c["earned_epoch"],
            text(&c["rail"])?,
            text(&c["state"])?
        );
        let t = receipt_totals.entry(k).or_default();
        t.0 += 1;
        t.1 += u128::from(number(&c["amount"])?);
    }
    atomic(&root.join("balance-proofs.json"), &json!(proofs))?;
    atomic(&root.join("balance-events.json"), &json!(events))?;
    atomic(&root.join("historical-flows.json"), &json!(flows))?;
    atomic(&root.join("submitted-claims.json"), &json!(claims))?;
    atomic(
        &root.join("priority-control-claims.json"),
        &json!(priority_controls),
    )?;
    atomic(&root.join("historical-suspense.json"), &json!(issues))?;
    atomic(&root.join("historical-lineage.json"), &json!(lineage))?;
    atomic(&root.join("compounding.json"), &json!(moves))?;
    let random_keys = cohort["accounts"].as_object().context("random cohort")?;
    let random_reconciled = proofs
        .iter()
        .filter(|p| {
            p["state"] == "reconciled"
                && p["stake_account"]
                    .as_str()
                    .is_some_and(|k| random_keys.contains_key(k))
        })
        .count();
    let mut flow_counts = BTreeMap::<String, usize>::new();
    let mut flow_totals = BTreeMap::<String, i128>::new();
    for f in &flows {
        *flow_counts.entry(f.kind.clone()).or_default() += 1;
        *flow_totals.entry(f.kind.clone()).or_default() += f.lamports.parse::<i128>()?;
    }
    let summary = json!({"creation_anchors":creation_anchors,"all_history_flow_counts":flow_counts,"all_history_flow_lamports":flow_totals.into_iter().map(|(k,v)|(k,v.to_string())).collect::<BTreeMap<_,_>>(),"random_cohort_reconciled":random_reconciled,"random_cohort_pending":random_keys.len()-random_reconciled,"earned_epoch":epoch,"cohort_users":cohort["users"],"cohort_accounts":cohort["accounts"].as_object().context("cohort")?.len(),"audit_accounts":targets.len(),"other_native_runtime_reward_entries":other_runtime.len(),"balance_chains_linked":balance_linked,"fully_reconciled_accounts":fully_reconciled,"pending_accounts":targets.len()-fully_reconciled,"missing_anchor_accounts":missing_anchor,"terminal_closure_anchors":closure_anchors,"residual_distribution":residuals,"classified_net_flows":kind_totals.into_iter().map(|(k,v)|(k,v.to_string())).collect::<BTreeMap<_,_>>(),"normalized_transactions":txs.len(),"submitted_native_claims":claims.len(),"priority_control_claims":priority_controls.len(),"claim_totals":receipt_totals.into_iter().map(|(k,(n,a))|(k,json!({"claims":n,"lamports":a.to_string()}))).collect::<BTreeMap<_,_>>(),"classifier_issues":issues.len(),"transaction_conservation_errors":tx_conservation_errors,"duplicate_receipts":duplicate_receipts,"cohort_account_histories_complete":history_complete,"compounding_operations_touching_cohort":moves.len(),"archive":archive_check,"ledger_sha256":rewards_core::hash_json(&proofs)?,"limits":"per-account sample, not full user book; account byte state is not reconstructed from RPC. Classification reuses rewards-core with epoch metadata and decoded authority changes, while independent anchors and tx pre/post balance chains gate publication. Missing proof roots, unknown flows and any chain break remain pending."});
    atomic(&root.join("audit-summary.json"), &summary)?;
    Ok(summary)
}

pub fn settlement_register(root: &Path) -> Result<Value> {
    let claims = read(root.join("submitted-claims.json"))?;
    let raw = states(root)?;
    let api = read(root.join("public-api/v1_protected-events.json"))?;
    let current = read(root.join("jito-summary.json"))?["observed_current_epoch"]
        .as_u64()
        .context("current epoch")?;
    let config = raw
        .get("vbMaRfmTCg92HWGzmd53APkMNpPnGVGZTUHwUJQkXAU")
        .filter(|v| !v.is_null())
        .map(account_bytes)
        .transpose()?;
    let claim_epochs = config
        .as_ref()
        .map(|b| -> Result<u64> {
            Ok(u64::from_le_bytes(
                b.get(72..80)
                    .context("short Bonds config: claim epochs")?
                    .try_into()?,
            ))
        })
        .transpose()?;
    let mut closed = BTreeMap::new();
    for e in fs::read_dir(root.join("normalized"))? {
        let t = rewards_core::model::Transaction::parse(&read(e?.path())?)?;
        if t.failed {
            continue;
        }
        for ix in &t.instructions {
            if ix.program == rewards_core::BONDS
                && ix.ancestors.iter().any(|p| p == rewards_core::BONDS)
                && let Some(event) = history::settlement_close_event(&ix.data)?
            {
                closed.insert(
                    event.settlement.clone(),
                    (event, t.signature.clone(), t.slot),
                );
            }
        }
    }
    let mut settlements = BTreeMap::new();
    for claim in array(&claims)?
        .iter()
        .filter(|c| c["rail"] == "bonds_settlement")
    {
        let key = text(&claim["distribution"])?;
        if settlements.contains_key(key) {
            continue;
        }
        let earned = number(&claim["earned_epoch"])?;
        let mut record = json!({"settlement":key,"earned_epoch":earned,"validator_vote":claim["validator_vote"],"per_claimant_unclaimed_entitlements":"unobservable: private published tree unavailable; submitted proofs only","root":claim["computed_root"]});
        if let Some((c, sig, slot)) = closed.get(key) {
            ensure!(
                json!(c.root) == claim["computed_root"],
                "close event root differs from verified claim"
            );
            let cap = c.max_total_claim.parse::<u64>()?;
            let claimed = c.claimed.parse::<u64>()?;
            let funded = c.funded.parse::<u64>()?;
            record["evidence"] =
                json!({"successful_close_event_signature":sig,"slot":slot,"event":c});
            record["max_total_claim"] = json!(c.max_total_claim);
            record["claimed_lamports"] = json!(c.claimed);
            record["unreceived_cap_lamports"] = json!(
                cap.checked_sub(claimed)
                    .context("claimed > cap")?
                    .to_string()
            );
            record["funded_unclaimed_lamports"] = json!(
                funded
                    .checked_sub(claimed)
                    .context("claimed > funded")?
                    .to_string()
            );
            record["state"] = json!(if c.closed_epoch > c.expiration_epoch {
                "expired"
            } else {
                "closed"
            });
            record["expiration_epoch"] = json!(c.expiration_epoch);
            record["max_merkle_nodes"] = json!(c.max_nodes);
            record["merkle_nodes_claimed"] = json!(c.claimed_nodes);
        } else if let Some(a) = raw.get(key).filter(|v| !v.is_null()) {
            let state = history::settlement_state(&account_bytes(a)?)?;
            ensure!(
                json!(state.root) == claim["computed_root"],
                "live root differs from claim"
            );
            let expires = claim_epochs.map(|n| state.earned_epoch + n);
            record["evidence"] = json!({"live_settlement":state,"config_epochs_to_claim":claim_epochs,"note":"expiry computed from current config; historical config changes are not inferred"});
            record["max_total_claim"] = json!(state.max_total_claim);
            record["claimed_lamports"] = json!(state.claimed);
            record["unreceived_cap_lamports"] = json!(
                (state.max_total_claim.parse::<u64>()? - state.claimed.parse::<u64>()?).to_string()
            );
            record["state"] = json!(if expires.is_some_and(|e| current > e) {
                "expired"
            } else if expires.is_some() {
                "claimable"
            } else {
                "unknown"
            });
            record["expiration_epoch"] = json!(expires);
        } else {
            record["state"] = json!("pending");
            record["reason"] = json!(
                "closed Settlement needs historical CloseSettlementEvent for final totals and expiry; PDA authenticates submitted claim root independently"
            );
        }
        let candidates: Vec<_> = array(&api["protected_events"])?
            .iter()
            .filter(|x| x["epoch"] == earned && x["vote_account"] == claim["validator_vote"])
            .cloned()
            .collect();
        let total = candidates
            .iter()
            .map(|x| number(&x["amount"]))
            .collect::<Result<Vec<_>>>()?
            .iter()
            .map(|a| u128::from(*a))
            .sum::<u128>();
        let single_matches: Vec<_> = candidates
            .iter()
            .filter(|c| {
                record["max_total_claim"]
                    .as_str()
                    .is_some_and(|n| number(&c["amount"]).is_ok_and(|a| a.to_string() == n))
            })
            .cloned()
            .collect();
        let matched = record["max_total_claim"]
            .as_str()
            .is_some_and(|n| n == total.to_string());
        record["matched_reason_events"] = json!(single_matches);
        record["reason_crosschecked"] = json!(matched || single_matches.len() == 1);
        record["secondary_api"] = json!({"events":candidates,"events_sum":total.to_string(),"sum_matches_chain_settlement_cap":matched,"reason_attribution":if matched{"validator/epoch aggregate authenticated against settlement cap; mixed reasons are not split across individual leaves"}else{"candidate reasons only; not an exact chain cap match"}});
        settlements.insert(key.to_owned(), record);
    }
    let mut totals = BTreeMap::<String, (usize, u128, u128)>::new();
    for v in settlements.values() {
        let key = format!("{}:{}", v["earned_epoch"], text(&v["state"])?);
        let t = totals.entry(key).or_default();
        t.0 += 1;
        t.1 += v["claimed_lamports"]
            .as_str()
            .unwrap_or("0")
            .parse::<u128>()?;
        t.2 += v["unreceived_cap_lamports"]
            .as_str()
            .unwrap_or("0")
            .parse::<u128>()?;
    }
    atomic(&root.join("bonds-settlements.json"), &json!(settlements))?;
    let summary = json!({"settlements":settlements.len(),"totals":totals.into_iter().map(|(k,(n,c,u))|(k,json!({"settlements":n,"claimed_lamports":c.to_string(),"unreceived_cap_lamports":u.to_string()}))).collect::<BTreeMap<_,_>>(),"scope":"settlements discovered from sampled submitted claims; not all protocol settlements. Unknown private leaves are not assigned to users."});
    atomic(&root.join("bonds-summary.json"), &summary)?;
    Ok(summary)
}
