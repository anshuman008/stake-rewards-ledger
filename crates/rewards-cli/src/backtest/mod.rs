//! Resumable historical evidence under a separate, capped data root. Never writes live capture.
mod analyze;
mod archive;
mod collect;
mod merkle;
mod report;
mod sources;
use crate::verify::Rpc;
use anyhow::{Context, Result, ensure};
use rewards_core::{
    decode,
    model::{array, number, text},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    time::Instant,
};

#[allow(clippy::too_many_arguments)] // CLI options are forwarded once; stages remain small.
pub fn run(
    epoch: u64,
    out: &Path,
    stage: &str,
    sample: usize,
    url: &str,
    jobs: usize,
    history_address_limit: usize,
) -> Result<Value> {
    ensure!(
        epoch == 1080,
        "this prototype pins earned epoch 1080 and its published tree configuration"
    );
    let root = out.join(format!("epoch-{epoch}"));
    fs::create_dir_all(&root)?;
    match stage {
        "sources" => sources::fetch(&root, epoch),
        "freeze" => sources::manifest(&root, false),
        "verify-manifest" => sources::manifest(&root, true),
        "select" => select(&root, epoch, sample),
        "select-historical" => {
            let p = root.join("selection.json");
            let old = root.join("selection-unfiltered.json");
            if !old.exists() {
                fs::rename(&p, &old)?;
            } else if p.exists() {
                fs::remove_file(&p)?;
            }
            select(&root, epoch, sample)
        }
        "jito" => collect::jito(&root, epoch),
        "jito-reconstruct" => merkle::jito_from_stakes(&root, epoch),
        "history" => collect::histories(&root, epoch, url, jobs, history_address_limit),
        "transactions" => collect::transactions(&root, epoch, url, jobs),
        "anchors" => collect::anchors(&root, epoch, url, jobs),
        "claim-state" => collect::claim_state(&root, url, jobs),
        "cohort" => merkle::cohort(&root, epoch),
        "claims" => analyze::claims(&root, epoch, url),
        "normalize" => Ok(json!({"transactions":collect::normalize_cached(&root)?})),
        "settlement-register" => analyze::settlement_register(&root),
        "complete-cohort" => collect::complete_cohort(&root, epoch, url, jobs),
        "repair" => collect::repair(&root, url, jobs),
        "augment" => collect::augment(&root),
        "priority-control" => collect::priority_control(&root, url, jobs),
        "settlements" => collect::settlements(&root, url, jobs),
        "extra-states" => collect::extra_states(&root, url, jobs),
        "claim-blocks" => collect::claim_blocks(&root, url, jobs),
        "analyze" => analyze::audit(&root, epoch),
        "export-users" => report::export_users(&root, epoch),
        "report" => report::render(&root, epoch),
        "determinism" => {
            if root.join("evidence-manifest.json").exists() {
                sources::manifest(&root, true)?;
            }
            let a = sources::rebuild(&root, epoch)?;
            let b = sources::rebuild(&root, epoch)?;
            ensure!(
                a["ledger_sha256"] == b["ledger_sha256"],
                "historical audit rebuild hash changed"
            );
            if root.join("evidence-manifest.json").exists() {
                let manifest = read(root.join("evidence-manifest.json"))?;
                ensure!(
                    manifest["expected_account_ledger_sha256"] == a["ledger_sha256"],
                    "audit differs from frozen expected ledger hash"
                );
            }
            let v = json!({"identical":true,"ledger_sha256":a["ledger_sha256"],"method":"two fresh temporary directories; derived normalized rows omitted, raw transaction wire/protobuf re-decoded and finalized RPC re-normalized; exact frozen expected hash required"});
            atomic(&root.join("determinism.json"), &v)?;
            Ok(v)
        }
        "archive-probe" => archive::transactions(&root, epoch, jobs, true),
        "archive-transactions" => archive::transactions(&root, epoch, jobs, false),
        "archive" => archive::extract(&root, epoch, url, jobs),
        _ => anyhow::bail!("unknown backtest stage: {stage}"),
    }
}
pub fn atomic(path: &Path, value: &Value) -> Result<()> {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p)?;
    }
    let tmp = path.with_extension("tmp");
    let mut f = fs::File::create(&tmp)?;
    serde_json::to_writer(&mut f, value)?;
    f.sync_all()?;
    fs::rename(tmp, path)?;
    Ok(())
}
pub fn read(path: impl AsRef<Path>) -> Result<Value> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}
pub fn cached_rpc(rpc: &mut Rpc, root: &Path, method: &str, params: Value) -> Result<Value> {
    let key = rewards_core::hash_json(&(method, &params))?;
    let path = root.join("rpc").join(format!("{method}-{key}.json"));
    if path.exists() {
        return Ok(read(path)?["result"].clone());
    }
    let t = Instant::now();
    let result = rpc.call(method, params.clone())?;
    atomic(
        &path,
        &json!({"method":method,"params":params,"result":result,"fetched_at":chrono::Utc::now().to_rfc3339(),"seconds":t.elapsed().as_secs_f64(),"provenance":"finalized_rpc"}),
    )?;
    Ok(result)
}
pub fn select(root: &Path, epoch: u64, count: usize) -> Result<Value> {
    ensure!(count >= 300, "at least 300 users required");
    let path = root.join("selection.json");
    if path.exists() {
        return read(path);
    }
    let mut users = BTreeMap::<String, (u128, usize, BTreeSet<String>)>::new();
    let mut accounts = BTreeMap::new();
    for file in fs::read_dir("data/capture/epoch1084-boundary/snapshots")? {
        let file = file?;
        if !file
            .file_name()
            .to_string_lossy()
            .starts_with("epoch1085-post_start-")
        {
            continue;
        }
        let v = read(file.path())?;
        let staker = text(&v["staker"])?;
        for a in array(&v["accounts"])? {
            let state = decode::stake_state(&decode::bytes(text(&a["data_b64"])?)?)?;
            let user = state.withdrawer.clone();
            let entry = users.entry(user.clone()).or_default();
            entry.0 += u128::from(number(&a["lamports"])?);
            entry.1 += usize::from(staker == rewards_core::EXIT);
            entry.2.insert(text(&a["pubkey"])?.into());
            accounts.insert(text(&a["pubkey"])?.to_owned(),json!({"user":user,"staker":staker,"lamports":number(&a["lamports"])?.to_string(),"state":state}));
        }
    }
    if root.join("epoch-native-accounts.json").exists() {
        let epoch_accounts = read(root.join("epoch-native-accounts.json"))?;
        let eligible: BTreeSet<String> = epoch_accounts
            .as_object()
            .context("epoch accounts")?
            .values()
            .filter_map(|v| v["user"].as_str().map(str::to_owned))
            .collect();
        users.retain(|k, _| eligible.contains(k));
    }
    let mut ranked: Vec<_> = users.keys().cloned().collect();
    ranked.sort_by_key(|u| rewards_core::hash(format!("native-backtest-v1:{epoch}:{u}")));
    let mut balances: Vec<_> = users.iter().map(|(u, x)| (x.0, u.clone())).collect();
    balances.sort_by(|a, b| b.cmp(a));
    let top: BTreeSet<_> = balances
        .iter()
        .take(users.len().div_ceil(10))
        .map(|(_, u)| u.clone())
        .collect();
    let mut selected = BTreeMap::new();
    for (tag, limit) in [
        ("large_balance_decile", 30),
        ("exit_accounts", 40),
        ("random_remainder", count),
    ] {
        let mut added = 0;
        for user in &ranked {
            if selected.len() >= count || added >= limit {
                break;
            }
            if selected.contains_key(user)
                || (tag == "large_balance_decile" && !top.contains(user))
                || (tag == "exit_accounts" && users[user].1 == 0)
            {
                continue;
            }
            selected.insert(user.clone(),json!({"stratum":tag,"balance":users[user].0.to_string(),"exit_accounts":users[user].1,"accounts":users[user].2}));
            added += 1;
        }
    }
    let chosen: BTreeMap<_, _> = accounts
        .into_iter()
        .filter(|(_, v)| v["user"].as_str().is_some_and(|u| selected.contains_key(u)))
        .collect();
    let v = json!({"epoch":epoch,"seed":"native-backtest-v1","universe_users":users.len(),"selected_users":selected.len(),"selected_accounts":chosen.len(),"users":selected,"accounts":chosen,"method":"SHA-256 ranked users; 30 from largest balance decile, 40 with exit accounts, fill remainder without replacement. All their current accounts are included; historical closure/lineage discovery is separate."});
    atomic(&path, &v)?;
    Ok(json!({"selection":path,"users":v["selected_users"],"accounts":v["selected_accounts"]}))
}
pub fn all_accounts(root: &Path) -> Result<BTreeSet<String>> {
    if root.join("cohort.json").exists() {
        let c = read(root.join("cohort.json"))?;
        let mut keys: BTreeSet<String> = c["accounts"]
            .as_object()
            .context("cohort accounts")?
            .keys()
            .cloned()
            .collect();
        if root.join("supplemental-accounts.json").exists() {
            for k in read(root.join("supplemental-accounts.json"))?
                .as_object()
                .context("supplemental accounts")?
                .keys()
            {
                keys.insert(k.clone());
            }
        }
        let p = root.join("discovered-accounts.json");
        if p.exists() {
            for a in array(&read(p)?)? {
                keys.insert(text(a)?.into());
            }
        }
        return Ok(keys);
    }
    let s = read(root.join("selection.json"))?;
    let mut keys: BTreeSet<_> = s["accounts"]
        .as_object()
        .context("selection accounts must be an object")?
        .keys()
        .cloned()
        .collect();
    if root.join("jito-entitlements.json").exists() {
        for r in array(&read(root.join("jito-entitlements.json"))?["selected"])? {
            keys.insert(text(&r["claimant"])?.into());
        }
    }
    let p = root.join("discovered-accounts.json");
    if p.exists() {
        for a in array(&read(p)?)? {
            keys.insert(text(a)?.into());
        }
    }
    Ok(keys)
}
#[allow(dead_code)]
pub fn source_path(root: &Path, name: &str) -> PathBuf {
    root.join("sources").join(name)
}

/// Reuse the historical merkle implementation without the historical sampling/window policy.
pub fn live_jito(root: &Path, epoch: u64, stage: &str, url: &str, jobs: usize) -> Result<Value> {
    match stage {
        "sources" => sources::fetch_jito(root, epoch),
        "reconstruct" => merkle::jito_from_stakes(root, epoch),
        "state" => collect::claim_state(root, url, jobs),
        "verify" => analyze::claims(root, epoch, url),
        "states" => Ok(json!(analyze::states(root)?)),
        _ => anyhow::bail!("unknown live Jito stage: {stage}"),
    }
}
