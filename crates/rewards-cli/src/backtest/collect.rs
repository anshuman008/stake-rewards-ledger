use super::*;
use anyhow::Context;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

pub fn jito(root: &Path, epoch: u64) -> Result<Value> {
    let client = reqwest::blocking::Client::builder()
        .user_agent("marinade-rewards-prototype/0.2")
        .timeout(std::time::Duration::from_secs(120))
        .build()?;
    let selection = read(root.join("selection.json"))?;
    let users = selection["users"].as_object().context("users")?;
    let mut all = Vec::new();
    let mut selected = Vec::new();
    for authority in [rewards_core::MAX_YIELD, rewards_core::EXIT] {
        for page in 1..=100 {
            let path = root
                .join("jito-api")
                .join(format!("{authority}-{page}.json"));
            let v = if path.exists() {
                read(&path)?
            } else {
                let url = format!(
                    "https://kobe.mainnet.jito.network/api/v1/staker_rewards?epoch={epoch}&stake_authority={authority}&limit=10000&page={page}&sort_order=asc"
                );
                let mut result = None;
                for attempt in 0..6 {
                    match client
                        .get(&url)
                        .send()
                        .and_then(|r| r.error_for_status())
                        .and_then(|r| r.json::<Value>())
                    {
                        Ok(v) => {
                            result = Some(v);
                            break;
                        }
                        Err(e) => {
                            if attempt == 5 {
                                return Err(e.into());
                            }
                            std::thread::sleep(std::time::Duration::from_secs(
                                (1 << attempt).min(20),
                            ));
                        }
                    }
                }
                let v = result.context("Jito request exhausted")?;
                atomic(
                    &path,
                    &json!({"url":url,"fetched_at":chrono::Utc::now().to_rfc3339(),"result":v}),
                )?;
                read(&path)?
            };
            let rows = array(&v["result"]["rewards"])?;
            for row in rows {
                if row["withdraw_authority"]
                    .as_str()
                    .is_some_and(|u| users.contains_key(u))
                {
                    selected.push(row.clone());
                }
                all.push(row.clone());
            }
            println!(
                "{}",
                json!({"stage":"jito","authority":authority,"page":page,"rows":rows.len(),"selected":selected.len()})
            );
            if rows.len() < 10000 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(400));
        }
    }
    let v = json!({"epoch":epoch,"all":all,"selected":selected,"provenance":"official Jito historical staker_rewards API; amounts are candidates until authenticated against submitted merkle proofs and distribution roots","pagination":"exhausted by short page; total_count not trusted"});
    atomic(&root.join("jito-entitlements.json"), &v)?;
    Ok(
        json!({"native_entitlements":array(&v["all"])?.len(),"selected_entitlements":array(&v["selected"])?.len()}),
    )
}

pub fn batches(
    root: &Path,
    method: &str,
    tasks: Vec<(String, Value)>,
    folder: &str,
    url: &str,
    jobs: usize,
) -> Result<usize> {
    let dir = root.join(folder);
    fs::create_dir_all(&dir)?;
    let pending: Vec<_> = tasks
        .into_iter()
        .filter(|(key, _)| {
            !(dir.join(format!("{key}.json")).exists()
                || (folder == "transactions"
                    && root
                        .join("archive-transactions")
                        .join(format!("{key}.json"))
                        .exists()))
        })
        .collect();
    let batch_size = if [
        "getSignaturesForAddress",
        "getMultipleAccounts",
        "getTransaction",
        "getBlock",
    ]
    .contains(&method)
    {
        1
    } else {
        16
    };
    let chunks: Vec<_> = pending.chunks(batch_size).collect();
    let next = AtomicUsize::new(0);
    let gate = Arc::new(Mutex::new(None));
    let rpc = Rpc::new(url)?.interval(
        if method == "getSignaturesForAddress" || method == "getTransaction" {
            1200
        } else if method == "getMultipleAccounts" {
            150
        } else {
            2100
        },
    );
    std::thread::scope(|scope| -> Result<()> {
        let (tx, rx) = std::sync::mpsc::sync_channel(8);
        for _ in 0..jobs.clamp(1, 8) {
            let tx = tx.clone();
            let chunks = &chunks;
            let next = &next;
            let mut worker = rpc.fork_shared(gate.clone());
            scope.spawn(move || {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= chunks.len() {
                        break;
                    }
                    let params: Vec<_> = chunks[i].iter().map(|(_, p)| p.clone()).collect();
                    let t = Instant::now();
                    let r = if params.len() == 1 {
                        worker.call(method, params[0].clone()).map(|v| vec![v])
                    } else {
                        worker.calls(method, &params)
                    };
                    if tx.send((i, r, t.elapsed().as_secs_f64())).is_err() {
                        break;
                    }
                }
            });
        }
        drop(tx);
        let mut errors = Vec::new();
        for (done, (i, result, seconds)) in rx.into_iter().enumerate() {
            let values = match result {
                Ok(v) => v,
                Err(e) => {
                    errors.push(json!({"tasks":chunks[i].iter().map(|(k,_)|k).collect::<Vec<_>>(),"error":e.to_string()}));
                    continue;
                }
            };
            for ((key, params), result) in chunks[i].iter().zip(values) {
                atomic(
                    &dir.join(format!("{key}.json")),
                    &json!({"method":method,"params":params,"result":result,"rpc_endpoint":url,"fetched_at":chrono::Utc::now().to_rfc3339(),"batch_seconds":seconds,"provenance":"finalized_rpc"}),
                )?;
            }
            if (done + 1) % 5 == 0 {
                println!(
                    "{}",
                    json!({"stage":folder,"completed_requests":(done+1)*batch_size,"pending_requests":pending.len()})
                );
            }
        }
        if !errors.is_empty() {
            atomic(
                &root.join(format!("rpc-errors-{folder}.json")),
                &json!(errors),
            )?;
            anyhow::bail!(
                "{} RPC tasks failed; successful results cached; resume stage",
                errors.len()
            );
        }
        Ok(())
    })?;
    Ok(pending.len())
}

pub fn histories(
    root: &Path,
    epoch: u64,
    url: &str,
    jobs: usize,
    address_limit: usize,
) -> Result<Value> {
    let selection = read(root.join("selection.json"))?;
    let users: BTreeSet<String> = selection["users"]
        .as_object()
        .context("users")?
        .keys()
        .cloned()
        .collect();
    let start = (epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH;
    let mut fetched = 0;
    let mut discovered = BTreeSet::new();
    let mut limits = Vec::new();
    let mut depth_limit_reached = false;
    let mut waves = 0;
    let mut deferred = BTreeSet::new();
    let mut queried = BTreeSet::new();
    fs::create_dir_all(root.join("signatures"))?;
    for entry in fs::read_dir(root.join("signatures"))? {
        let v = read(entry?.path())?;
        queried.insert(text(&v["params"][0])?.to_owned());
    }
    let mut mandatory = read(root.join("cohort.json"))?["accounts"]
        .as_object()
        .context("cohort")?
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>();
    if root.join("supplemental-accounts.json").exists() {
        mandatory.extend(
            read(root.join("supplemental-accounts.json"))?
                .as_object()
                .context("supplemental")?
                .keys()
                .cloned(),
        );
    }

    for wave in 0..8 {
        let keys = all_accounts(root)?;
        let mut owner_sample: Vec<_> = users.iter().cloned().collect();
        owner_sample.sort_by_key(|u| rewards_core::hash(format!("owner-history:{epoch}:{u}")));
        owner_sample.truncate(30);
        mandatory.extend(owner_sample.iter().cloned());
        let candidates: BTreeSet<_> = keys.iter().cloned().chain(owner_sample).collect();
        let mut addresses = BTreeSet::new();
        for a in candidates {
            if queried.contains(&a)
                || mandatory.contains(&a)
                || address_limit == 0
                || queried.len() < address_limit
            {
                queried.insert(a.clone());
                addresses.insert(a.clone());
                deferred.remove(&a);
            } else {
                deferred.insert(a);
            }
        }
        atomic(
            &root.join("deferred-history-accounts.json"),
            &json!(deferred),
        )?;
        let mut cursors: BTreeMap<_, Option<String>> =
            addresses.iter().map(|a| (a.clone(), None)).collect();
        let mut signatures = BTreeSet::new();
        for page in 0..20 {
            if cursors.is_empty() {
                break;
            }
            let tasks: Vec<_> = cursors
                .iter()
                .map(|(key, before)| {
                    let mut p = json!({"limit":1000,"commitment":"finalized"});
                    if let Some(b) = before {
                        p["before"] = json!(b);
                    }
                    (format!("{key}-{page}"), json!([key, p]))
                })
                .collect();
            fetched += batches(
                root,
                "getSignaturesForAddress",
                tasks,
                "signatures",
                url,
                jobs,
            )?;
            let mut next = BTreeMap::new();
            for address in cursors.keys() {
                let v = read(
                    root.join("signatures")
                        .join(format!("{address}-{page}.json")),
                )?;
                let rows = array(&v["result"])?;
                for row in rows {
                    if number(&row["slot"])? >= start
                        && number(&row["slot"])?
                            <= 1084 * rewards_core::MAINNET_SLOTS_PER_EPOCH + 799
                        && row["err"].is_null()
                    {
                        signatures.insert(text(&row["signature"])?.to_owned());
                    }
                }
                if rows.len() == 1000 && number(&rows.last().context("page")?["slot"])? >= start {
                    next.insert(
                        address.clone(),
                        Some(text(&rows.last().context("page")?["signature"])?.into()),
                    );
                }
            }
            cursors = next;
            if page == 19 {
                limits.extend(cursors.keys().cloned());
            }
        }
        let archive = super::archive::transactions(root, epoch, jobs.max(8), false)?;
        println!("{}", json!({"stage":"history_archive","result":archive}));
        let tasks=signatures.iter().map(|s|(s.clone(),json!([s,{"encoding":"json","commitment":"finalized","maxSupportedTransactionVersion":1}]))).collect();
        fetched += batches(root, "getTransaction", tasks, "transactions", url, jobs)?;
        let mut known = keys.clone();
        let mut lineage = Vec::new();
        normalize_cached(root)?;
        for signature in &signatures {
            let path = root.join("normalized").join(format!("{signature}.json"));
            if !path.exists() {
                continue;
            }
            let parsed = rewards_core::model::Transaction::parse(&read(path)?)?;
            for ix in &parsed.instructions {
                if ix.program == rewards_core::STAKE
                    && let Ok(op) = decode::stake_instruction(&ix.data)
                    && matches!(
                        op,
                        decode::StakeInstruction::Split(_)
                            | decode::StakeInstruction::Merge
                            | decode::StakeInstruction::MoveStake(_)
                            | decode::StakeInstruction::MoveLamports(_)
                    )
                    && ix.accounts.iter().take(2).any(|k| keys.contains(k))
                {
                    for k in ix.accounts.iter().take(2) {
                        known.insert(k.clone());
                        lineage.push(
                            json!({"pubkey":k,"signature":signature,"slot":parsed.slot,"op":op}),
                        );
                    }
                }
            }
        }
        waves = wave + 1;
        let new: BTreeSet<_> = known.difference(&keys).cloned().collect();
        discovered.extend(new.iter().cloned());
        let all: BTreeSet<_> = keys.union(&discovered).cloned().collect();
        atomic(&root.join("discovered-accounts.json"), &json!(all))?;
        atomic(
            &root.join(format!("lineage-wave-{wave}.json")),
            &json!(lineage),
        )?;
        println!(
            "{}",
            json!({"stage":"history","wave":wave,"accounts":all.len(),"unique_signatures":signatures.len(),"new_lineage_accounts":new.len()})
        );
        if wave == 7 && !new.is_empty() {
            depth_limit_reached = true;
        }
        if new.is_empty() {
            break;
        }
    }
    let v = json!({"new_rpc_method_calls":fetched,"waves":waves,"history_address_limit":address_limit,"queried_address_count":queried.len(),"deferred_history_addresses":deferred.len(),"lineage_depth_limit_reached":depth_limit_reached,"window_start":start,"window_end":1084*rewards_core::MAINNET_SLOTS_PER_EPOCH+799,"accounts":all_accounts(root)?.len(),"pagination_limit_addresses":limits,"discovery_limits":"current Native accounts, epoch-1080 Jito claimant list, same-address histories, selected withdrawer signature histories, and recursive split/merge/move edges. Historical users with no surviving seed or source entitlement, and unsigned transient Native membership without an edge, cannot be discovered exhaustively."});
    atomic(&root.join("history-summary.json"), &v)?;
    Ok(v)
}

pub fn anchors(root: &Path, epoch: u64, url: &str, jobs: usize) -> Result<Value> {
    let keys: Vec<_> = all_accounts(root)?.into_iter().collect();
    let mut calls = 0;
    for earned in epoch..=1083 {
        let tasks = keys
            .chunks(32)
            .map(|k| {
                (
                    format!(
                        "{earned}-{}",
                        rewards_core::hash_json(&k)
                            .expect("a slice of account strings serializes infallibly")
                    ),
                    json!([k,{"epoch":earned,"commitment":"finalized"}]),
                )
            })
            .collect();
        calls += batches(root, "getInflationReward", tasks, "inflation", url, jobs)?;
    }
    Ok(
        json!({"addresses":keys.len(),"earned_epochs":[epoch,1083],"new_rpc_method_calls":calls,"null_policy":"retained, never converted to zero"}),
    )
}

pub fn claim_state(root: &Path, url: &str, jobs: usize) -> Result<Value> {
    let ent = read(root.join("jito-entitlements.json"))?;
    let mut keys = BTreeSet::new();
    for t in array(&read(root.join("jito-trees.json"))?)? {
        keys.insert(text(&t["distribution"])?.to_owned());
    }
    for row in array(&ent["all"])? {
        keys.insert(text(&row["claim_status_account"])?.to_owned());
    }
    keys.insert("vbMaRfmTCg92HWGzmd53APkMNpPnGVGZTUHwUJQkXAU".into());
    let keys: Vec<_> = keys.into_iter().collect();
    let tasks = keys
        .chunks(100)
        .map(|chunk| {
            (
                rewards_core::hash_json(&chunk)
                    .expect("a slice of account strings serializes infallibly"),
                json!([chunk,{"commitment":"finalized","encoding":"base64"}]),
            )
        })
        .collect();
    let calls = batches(root, "getMultipleAccounts", tasks, "claim-state", url, jobs)?;
    Ok(json!({"addresses":keys.len(),"new_rpc_method_calls":calls}))
}

pub fn transactions(root: &Path, epoch: u64, url: &str, jobs: usize) -> Result<Value> {
    let mut signatures = BTreeSet::new();
    let start = (epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH;
    for e in fs::read_dir(root.join("signatures"))? {
        let v = read(e?.path())?;
        for r in array(&v["result"])? {
            if number(&r["slot"])? >= start
                && number(&r["slot"])? <= 1084 * rewards_core::MAINNET_SLOTS_PER_EPOCH + 799
                && r["err"].is_null()
            {
                signatures.insert(text(&r["signature"])?.to_owned());
            }
        }
    }
    let tasks=signatures.iter().map(|s|(s.clone(),json!([s,{"encoding":"json","commitment":"finalized","maxSupportedTransactionVersion":1}]))).collect();
    let calls = batches(root, "getTransaction", tasks, "transactions", url, jobs)?;
    let saved = normalize_cached(root)?;
    Ok(json!({"signatures":signatures.len(),"normalized_transactions":saved,"new_rpc_calls":calls}))
}

pub fn normalize_cached(root: &Path) -> Result<usize> {
    let mut positions = BTreeMap::new();
    if root.join("signatures").exists() {
        for entry in fs::read_dir(root.join("signatures"))? {
            let v = read(entry?.path())?;
            for r in array(&v["result"])? {
                if !r["transactionIndex"].is_null() {
                    let sig = text(&r["signature"])?.to_owned();
                    let position = (number(&r["slot"])?, number(&r["transactionIndex"])?);
                    if let Some(old) = positions.insert(sig, position) {
                        ensure!(
                            old == position,
                            "finalized signature-history positions disagree"
                        );
                    }
                }
            }
        }
    }
    let mut known = all_accounts(root)?;
    let mut saved = 0;
    if root.join("transactions").exists() {
        for entry in fs::read_dir(root.join("transactions"))? {
            let v = read(entry?.path())?;
            let t = &v["result"];
            if t.is_null() {
                continue;
            }
            let fake = json!({"blockhash":t["transaction"]["message"]["recentBlockhash"],"previousBlockhash":t["transaction"]["message"]["recentBlockhash"],"parentSlot":number(&t["slot"])?.saturating_sub(1),"blockHeight":0,"blockTime":t["blockTime"],"rewards":[],"transactions":[{"transaction":t["transaction"],"meta":t["meta"],"version":t["version"]}]});
            let normalized = rewards_core::rpc_normalize::block(
                number(&t["slot"])?,
                &fake,
                &mut known,
                0,
                "historical_rpc",
            )?;
            for mut row in normalized.transactions {
                row["provenance"] = json!("historical_rpc");
                let parsed = rewards_core::model::Transaction::parse(&row)?;
                if let Some((slot, index)) = positions.get(&parsed.signature) {
                    ensure!(*slot == parsed.slot, "signature-history slot mismatch");
                    row["transaction"]["transaction"]["index"] = json!(index.to_string());
                    row["transaction_order_evidence"] =
                        json!("finalized getSignaturesForAddress.transactionIndex");
                }
                let path = root
                    .join("normalized")
                    .join(format!("{}.json", parsed.signature));
                // Prefer the canonical transaction position from a full block when available.
                if !path.exists() || read(&path)?["provenance"] != "historical_rpc_block" {
                    atomic(&path, &row)?;
                }
                saved += 1;
            }
        }
    }
    if root.join("claim-blocks").exists() {
        for entry in fs::read_dir(root.join("claim-blocks"))? {
            let v = read(entry?.path())?;
            let slot = number(&v["params"][0])?;
            let normalized = rewards_core::rpc_normalize::block(
                slot,
                &v["result"],
                &mut known,
                0,
                "historical_rpc",
            )?;
            for mut row in normalized.transactions {
                row["provenance"] = json!("historical_rpc_block");
                let parsed = rewards_core::model::Transaction::parse(&row)?;
                atomic(
                    &root
                        .join("normalized")
                        .join(format!("{}.json", parsed.signature)),
                    &row,
                )?;
                saved += 1;
            }
        }
    }
    if root.join("archive-transactions").exists() {
        for e in fs::read_dir(root.join("archive-transactions"))? {
            let row = super::archive::redecode(&read(e?.path())?)?;
            let t = rewards_core::model::Transaction::parse(&row)?;
            if let Some((slot, index)) = positions.get(&t.signature) {
                ensure!(
                    *slot == t.slot && *index == t.index,
                    "CAR and finalized signature-history transaction positions disagree"
                );
            }
            atomic(
                &root
                    .join("normalized")
                    .join(format!("{}.json", t.signature)),
                &row,
            )?;
        }
    }
    Ok(saved)
}

pub fn claim_blocks(root: &Path, url: &str, jobs: usize) -> Result<Value> {
    let cohort = all_accounts(root)?;
    let mut slots = BTreeSet::new();
    for row in array(&read(root.join("jito-register.json"))?)? {
        if cohort.contains(text(&row["stake_account"])?)
            && row["state"] == "received"
            && let Some(slot) = row["claim_state"]["slot"].as_u64()
        {
            slots.insert(slot);
        }
    }
    let tasks = slots.iter().map(|s|(s.to_string(),json!([s,{"encoding":"json","transactionDetails":"full","rewards":true,"maxSupportedTransactionVersion":1,"commitment":"finalized"}]))).collect();
    let calls = batches(root, "getBlock", tasks, "claim-blocks", url, jobs);
    let normalized = normalize_cached(root)?;
    calls?;
    Ok(json!({"claim_slots":slots.len(),"normalized_transactions":normalized}))
}

pub fn extra_states(root: &Path, url: &str, jobs: usize) -> Result<Value> {
    normalize_cached(root)?;
    let mut keys = BTreeSet::new();
    for e in fs::read_dir(root.join("normalized"))? {
        let row = read(e?.path())?;
        let t = rewards_core::model::Transaction::parse(&row)?;
        for ix in &t.instructions {
            if let Some(c) = rewards_core::history::claim_proof(ix)? {
                keys.insert(c.distribution);
                keys.insert(c.status);
                if ix.program == rewards_core::BONDS {
                    keys.extend(ix.accounts.iter().take(4).cloned());
                }
            }
        }
    }
    let keys: Vec<_> = keys.into_iter().collect();
    let tasks = keys
        .chunks(100)
        .map(|chunk| {
            (
                rewards_core::hash_json(&chunk)
                    .expect("a slice of account strings serializes infallibly"),
                json!([chunk,{"encoding":"base64","commitment":"finalized"}]),
            )
        })
        .collect();
    let calls = batches(root, "getMultipleAccounts", tasks, "extra-state", url, jobs)?;
    Ok(json!({"addresses":keys.len(),"new_rpc_calls":calls}))
}

pub fn settlements(root: &Path, url: &str, jobs: usize) -> Result<Value> {
    let claims = read(root.join("submitted-claims.json"))?;
    let settlements: BTreeSet<_> = array(&claims)?
        .iter()
        .filter(|c| c["rail"] == "bonds_settlement")
        .map(|c| text(&c["distribution"]).map(str::to_owned))
        .collect::<Result<_>>()?;
    let tasks = settlements
        .iter()
        .map(|s| (s.clone(), json!([s,{"limit":2,"commitment":"finalized"}])))
        .collect();
    batches(
        root,
        "getSignaturesForAddress",
        tasks,
        "settlement-signatures",
        url,
        jobs,
    )?;
    let mut signatures = BTreeSet::new();
    for s in &settlements {
        let v = read(root.join("settlement-signatures").join(format!("{s}.json")))?;
        for r in array(&v["result"])? {
            if r["err"].is_null() {
                signatures.insert(text(&r["signature"])?.to_owned());
            }
        }
    }
    let tasks=signatures.iter().map(|s|(s.clone(),json!([s,{"encoding":"json","commitment":"finalized","maxSupportedTransactionVersion":1}]))).collect();
    let result = batches(root, "getTransaction", tasks, "transactions", url, jobs);
    normalize_cached(root)?;
    result?;
    Ok(json!({"settlements":settlements.len(),"lifecycle_signatures":signatures.len()}))
}

pub fn priority_control(root: &Path, url: &str, jobs: usize) -> Result<Value> {
    let trees = read(root.join("jito-trees.json"))?;
    let keys: Vec<_> = array(&trees)?
        .iter()
        .filter(|t| t["rail"] == "jito_priority_fee")
        .map(|t| text(&t["distribution"]).map(str::to_owned))
        .collect::<Result<_>>()?;
    let tasks = keys
        .iter()
        .map(|k| (k.clone(), json!([k,{"limit":4,"commitment":"finalized"}])))
        .collect();
    batches(
        root,
        "getSignaturesForAddress",
        tasks,
        "priority-signatures",
        url,
        jobs,
    )?;
    let mut signatures = BTreeSet::new();
    for key in &keys {
        let v = read(root.join("priority-signatures").join(format!("{key}.json")))?;
        for r in array(&v["result"])? {
            if r["err"].is_null() {
                signatures.insert(text(&r["signature"])?.to_owned());
            }
        }
    }
    let tasks=signatures.iter().map(|s|(s.clone(),json!([s,{"encoding":"json","commitment":"finalized","maxSupportedTransactionVersion":1}]))).collect();
    batches(root, "getTransaction", tasks, "transactions", url, jobs)?;
    normalize_cached(root)?;
    let mut rpc = Rpc::new(url)?;
    let feature = cached_rpc(
        &mut rpc,
        root,
        "getAccountInfo",
        json!(["Crbnc267wkJvFhYakqwWWX57sx5bkrftJLekzy6yWKLT",{"encoding":"base64","commitment":"finalized"}]),
    )?;
    let summary = read(root.join("jito-summary.json"))?;
    let mut times = BTreeMap::new();
    for slot in [
        1081 * rewards_core::MAINNET_SLOTS_PER_EPOCH,
        number(&summary["first_claim_slot"])?,
        number(&summary["last_claim_slot"])?,
    ] {
        times.insert(
            slot.to_string(),
            cached_rpc(&mut rpc, root, "getBlockTime", json!([slot]))?,
        );
    }
    let result = json!({"control_distributions":keys,"control_signatures":signatures.len(),"simd0123_feature_account":feature,"jito_claim_times":times});
    atomic(&root.join("control-observations.json"), &result)?;
    Ok(result)
}

pub fn augment(root: &Path) -> Result<Value> {
    normalize_cached(root)?;
    let metadata = read(root.join("epoch-native-accounts.json"))?;
    let mut accounts = BTreeMap::new();
    for e in fs::read_dir(root.join("normalized"))? {
        let t = rewards_core::model::Transaction::parse(&read(e?.path())?)?;
        for ix in &t.instructions {
            if ix.program != rewards_core::BONDS {
                continue;
            }
            if let Some(c) = rewards_core::history::claim_proof(ix)?
                && c.staker.as_deref().is_some_and(rewards_core::native)
            {
                let m=metadata.get(&c.claimant).cloned().unwrap_or_else(||json!({"user":c.withdrawer,"staker":c.staker,"note":"submitted authenticated authority pair; no epoch-1080 metadata anchor"}));
                accounts.insert(c.claimant, m);
            }
        }
    }
    atomic(&root.join("supplemental-accounts.json"), &json!(accounts))?;
    Ok(
        json!({"supplemental_bonds_receipt_accounts":accounts.len(),"scope":"observed Native Bonds receipt recipients; supplements, does not replace, random 300-user cohort"}),
    )
}

pub fn repair(root: &Path, url: &str, jobs: usize) -> Result<Value> {
    let proofs = read(root.join("balance-proofs.json"))?;
    let mut signatures = BTreeSet::new();
    for p in array(&proofs)? {
        if let Some(a) = p["history"]["missing_transactions"].as_array() {
            for s in a {
                signatures.insert(text(s)?.to_owned());
            }
        }
    }
    let tasks=signatures.iter().map(|s|(s.clone(),json!([s,{"encoding":"json","commitment":"finalized","maxSupportedTransactionVersion":1}]))).collect();
    let calls = batches(root, "getTransaction", tasks, "transactions", url, jobs)?;
    normalize_cached(root)?;
    Ok(json!({"missing_signatures":signatures.len(),"new_rpc_calls":calls}))
}

pub fn complete_cohort(root: &Path, epoch: u64, url: &str, jobs: usize) -> Result<Value> {
    let proofs = read(root.join("balance-proofs.json"))?;
    let keys: BTreeSet<_> = array(&proofs)?
        .iter()
        .filter(|p| !p["chain"].is_null() && p["history"]["complete"] != true)
        .map(|p| text(&p["stake_account"]).map(str::to_owned))
        .collect::<Result<_>>()?;
    let mut cursors: BTreeMap<_, Option<String>> = keys.iter().map(|k| (k.clone(), None)).collect();
    let mut signatures = BTreeSet::new();
    for page in 0..20 {
        if cursors.is_empty() {
            break;
        }
        let tasks = cursors
            .iter()
            .map(|(k, b)| {
                let mut config = json!({"limit":1000,"commitment":"finalized"});
                if let Some(b) = b {
                    config["before"] = json!(b);
                }
                (format!("{k}-{page}"), json!([k, config]))
            })
            .collect();
        batches(
            root,
            "getSignaturesForAddress",
            tasks,
            "signatures",
            url,
            jobs,
        )?;
        let mut next = BTreeMap::new();
        for key in cursors.keys() {
            let v = read(root.join("signatures").join(format!("{key}-{page}.json")))?;
            let rows = array(&v["result"])?;
            for r in rows {
                let s = number(&r["slot"])?;
                if s >= (epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH
                    && s <= 1084 * rewards_core::MAINNET_SLOTS_PER_EPOCH + 799
                    && r["err"].is_null()
                {
                    signatures.insert(text(&r["signature"])?.to_owned());
                }
            }
            if rows.len() == 1000
                && number(&rows.last().context("history page")?["slot"])?
                    >= (epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH
            {
                next.insert(
                    key.clone(),
                    Some(text(&rows.last().context("history page")?["signature"])?.into()),
                );
            }
        }
        cursors = next;
    }
    let archive = super::archive::transactions(root, epoch, 8, false)?;
    let tasks=signatures.iter().map(|s|(s.clone(),json!([s,{"encoding":"json","commitment":"finalized","maxSupportedTransactionVersion":1}]))).collect();
    batches(root, "getTransaction", tasks, "transactions", url, jobs)?;
    normalize_cached(root)?;
    Ok(
        json!({"anchored_accounts_completed":keys.len(),"signatures":signatures.len(),"archive":archive,"pagination_limit_addresses":cursors.keys().collect::<Vec<_>>()}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn real_same_slot_rpc_transactions_use_recorded_canonical_positions() {
        let f: Value =
            serde_json::from_str(include_str!("fixtures/same-slot-mainnet.json")).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let key = text(&f["account"]).unwrap();
        atomic(&root.join("cohort.json"), &json!({"accounts":{key:{}}})).unwrap();
        atomic(&root.join("signatures/account-0.json"), &f["history"]).unwrap();
        for t in array(&f["transactions"]).unwrap() {
            let sig = text(&t["params"][0]).unwrap();
            atomic(&root.join("transactions").join(format!("{sig}.json")), t).unwrap();
        }
        for a in array(&f["archive"]).unwrap() {
            atomic(
                &root
                    .join("archive-transactions")
                    .join(format!("{}.json", text(&a["signature"]).unwrap())),
                &a["row"],
            )
            .unwrap();
        }
        normalize_cached(root).unwrap();
        let mut events = Vec::new();
        for r in array(&f["history"]["result"]).unwrap() {
            let sig = text(&r["signature"]).unwrap();
            let row = read(root.join("normalized").join(format!("{sig}.json"))).unwrap();
            let t = rewards_core::model::Transaction::parse(&row).unwrap();
            assert_eq!(t.index, number(&r["transactionIndex"]).unwrap());
            events.extend(rewards_core::history::transaction_events(
                &t,
                &BTreeSet::from([key.to_owned()]),
            ));
        }
        let proof = rewards_core::history::balance_chain(
            key,
            rewards_core::history::Anchor {
                slot: 467684272,
                post: "90489061558".into(),
                earned_epoch: 1080,
                position: 0,
            },
            rewards_core::history::Anchor {
                slot: 467684274,
                post: "90493347560".into(),
                earned_epoch: 1081,
                position: 0,
            },
            &events,
        )
        .unwrap();
        assert!(proof.linked, "{proof:?}");
        assert_eq!(proof.residual, "0");
    }
}
