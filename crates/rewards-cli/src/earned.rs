//! Authenticate live claims without changing the frozen receipt-window projection.
use crate::{backtest, verify::Rpc};
use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use rewards_core::{
    earned::expected_bonds_slot,
    history,
    ledger::Proof,
    model::{Transaction, array, number, text},
    report,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

#[allow(clippy::too_many_arguments)] // One CLI command forwards its explicit evidence/window options.
pub fn run(
    c: &Connection,
    p: &Proof,
    epoch: u64,
    out: &Path,
    stage: &str,
    url: &str,
    jobs: usize,
) -> Result<Value> {
    let root = out.join(format!("epoch-{epoch}"));
    fs::create_dir_all(&root)?;
    let users = p
        .users
        .iter()
        .map(|u| (u.user.clone(), json!({})))
        .collect::<BTreeMap<_, _>>();
    backtest::atomic(
        &root.join("selection.json"),
        &json!({"users":users,"accounts":{}}),
    )?;
    if stage == "verify-manifest" {
        let expected = backtest::read(root.join("evidence-manifest.json"))?;
        let actual = evidence_hashes(&root)?;
        ensure!(
            expected["files"] == json!(actual)
                && expected["sha256"] == rewards_core::hash_json(&actual)?,
            "earned evidence files changed, disappeared or were added"
        );
        return Ok(json!({"status":"passed","files":actual.len(),"sha256":expected["sha256"]}));
    }
    if stage != "all" && stage != "project" {
        if stage == "reconstruct" {
            prepare_jito_config(&root, epoch, url)?;
        }
        return backtest::live_jito(&root, epoch, stage, url, jobs);
    }
    if stage == "all" {
        for s in ["sources", "reconstruct", "state", "reconstruct", "verify"] {
            eprintln!("earned-{epoch}: {s}");
            if s == "reconstruct" {
                prepare_jito_config(&root, epoch, url)?;
            }
            backtest::live_jito(&root, epoch, s, url, jobs)?;
        }
    }
    let mut raw: BTreeMap<String, Value> =
        serde_json::from_value(backtest::live_jito(&root, epoch, "states", url, jobs)?)?;
    let mut txs = BTreeMap::new();
    let mut keys = BTreeSet::new();
    for r in p.receipts.iter().filter(|r| r.rail != "inflation") {
        let signature = r.event.split(':').next().context("receipt signature")?;
        if txs.contains_key(signature) {
            continue;
        }
        let source = rewards_core::ingest::canonical_transaction(c, signature)?;
        let t = Transaction::parse(&source)?;
        ensure!(
            t.slot == r.received_slot && !t.failed,
            "receipt must refer to a successful canonical transaction at its recorded slot"
        );
        for ix in &t.instructions {
            if let Some(claim) = history::claim_proof(ix)? {
                keys.insert(claim.distribution);
                keys.insert(claim.status);
                if ix.program == rewards_core::BONDS {
                    keys.insert(ix.accounts.get(1).context("Bonds bond")?.clone());
                }
            }
        }
        txs.insert(signature.to_owned(), t);
    }
    let keys: Vec<_> = keys.into_iter().filter(|k| !raw.contains_key(k)).collect();
    let mut rpc = Rpc::new(url)?.interval(350);
    for chunk in keys.chunks(100) {
        let params = json!([chunk,{"encoding":"base64","commitment":"finalized"}]);
        let key = rewards_core::hash_json(&params)?;
        let path = root.join("receipt-state").join(format!("{key}.json"));
        let v = if path.exists() {
            backtest::read(&path)?
        } else {
            let result = rpc.call("getMultipleAccounts", params.clone())?;
            let v = json!({"method":"getMultipleAccounts","params":params,"result":result,"endpoint":url,"fetched_at":chrono::Utc::now().to_rfc3339()});
            backtest::atomic(&path, &v)?;
            v
        };
        let values = array(&v["result"]["value"])?;
        ensure!(
            values.len() == chunk.len(),
            "receipt-state RPC length mismatch"
        );
        for (k, v) in chunk.iter().zip(values) {
            raw.insert(k.clone(), v.clone());
        }
    }
    let bytes = |a: &Value| -> Result<Vec<u8>> { Ok(STANDARD.decode(text(&a["data"][0])?)?) };
    let flow_keys = p
        .flows
        .iter()
        .map(|f| {
            (
                f.event.as_str(),
                f.pubkey.as_str(),
                f.user.as_str(),
                f.kind.as_str(),
                f.lamports.as_str(),
            )
        })
        .collect::<BTreeSet<_>>();
    let mut receipts = Vec::new();
    let mut missing = Vec::new();
    let mut totals = BTreeMap::<String, (usize, u128)>::new();
    for r in p.receipts.iter().filter(|r| r.rail != "inflation") {
        let (sig, path) = r.event.split_once(':').context("claim event path")?;
        let t = txs.get(sig).context("cached claim transaction")?;
        let mut matched = None;
        for ix in &t.instructions {
            if let Some(claim) = history::claim_proof(ix)? {
                let identity = if r.rail == "bonds_settlement" {
                    claim.index.is_some_and(|index| {
                        r.key == format!("bonds:{}:{index}", claim.distribution)
                    }) && ix.path.split('.').next() == path.split('.').next()
                } else {
                    ix.path == path
                };
                if identity
                    && claim.rail == r.rail
                    && claim.claimant == r.pubkey
                    && claim.amount == r.lamports
                {
                    ensure!(
                        matched.is_none(),
                        "ambiguous claim instruction for receipt {}",
                        r.key
                    );
                    matched = Some((ix, claim));
                }
            }
        }
        let (ix, claim) = matched
            .context("claim proof matching receipt identity and exact destination/amount")?;
        let mut earned = None;
        let mut vote = None;
        let mut authenticated = claim.amount == r.lamports && claim.claimant == r.pubkey;
        let status = if ix.program == rewards_core::BONDS {
            let bond = ix.accounts.get(1).context("Bonds bond account")?;
            let bond_bytes = bs58::decode(bond).into_vec()?;
            for e in epoch.saturating_sub(10)..=t.slot / rewards_core::MAINNET_SLOTS_PER_EPOCH {
                if history::find_program_address(
                    &[
                        b"settlement_account",
                        &bond_bytes,
                        &claim.computed_root,
                        &e.to_le_bytes(),
                    ],
                    rewards_core::BONDS,
                )?
                .0 == claim.distribution
                {
                    earned = Some(e);
                    break;
                }
            }
            authenticated &= earned.is_some()
                && claim.withdrawer.as_deref() == Some(&r.user)
                && claim.staker.as_deref().is_some_and(rewards_core::native);
            if let Some(a) = raw.get(bond).filter(|a| !a.is_null()) {
                ensure!(a["owner"] == rewards_core::BONDS, "Bonds bond owner");
                let b = bytes(a)?;
                ensure!(
                    b.get(..8) == Some(&history::hashv(&[b"account:Bond"])[..8]),
                    "Bond discriminator"
                );
                vote = Some(rewards_core::decode::pubkey(
                    b.get(40..72).context("Bond vote")?,
                ));
            }
            if let Some(a) = raw.get(&claim.distribution).filter(|a| !a.is_null()) {
                ensure!(a["owner"] == rewards_core::BONDS, "Settlement owner");
                let s = history::settlement_state(&bytes(a)?)?;
                authenticated &= s.root == claim.computed_root && Some(s.earned_epoch) == earned;
            }
            history::find_program_address(
                &[
                    b"claims_account",
                    &bs58::decode(&claim.distribution).into_vec()?,
                ],
                rewards_core::BONDS,
            )?
            .0
        } else {
            if let Some(a) = raw.get(&claim.distribution).filter(|a| !a.is_null()) {
                ensure!(a["owner"] == ix.program, "Jito distribution owner");
                let s = history::distribution_state(&ix.program, &bytes(a)?)?;
                authenticated &= s.root == Some(claim.computed_root);
                earned = Some(s.earned_epoch);
                vote = Some(s.vote);
            } else {
                authenticated = false;
            }
            history::find_program_address(
                &[
                    b"CLAIM_STATUS",
                    &bs58::decode(&claim.claimant).into_vec()?,
                    &bs58::decode(&claim.distribution).into_vec()?,
                ],
                &ix.program,
            )?
            .0
        };
        authenticated &= status == claim.status;
        if let Some(a) = raw.get(&claim.status).filter(|a| !a.is_null()) {
            ensure!(a["owner"] == ix.program, "claim marker owner");
            if ix.program == rewards_core::BONDS {
                authenticated &=
                    history::settlement_claim_bit(&bytes(a)?, claim.index.context("Bonds index")?)?;
            } else {
                let s = history::claim_state(&ix.program, &bytes(a)?)?;
                authenticated &= s.claimed
                    && s.claimant.as_ref().is_none_or(|k| k == &claim.claimant)
                    && s.amount.as_ref().is_none_or(|a| a == &claim.amount)
                    && s.slot.is_none_or(|s| s == r.received_slot);
            }
        }
        let zero_credit = r.lamports == "0"
            && t.keys
                .iter()
                .position(|key| key == &r.pubkey)
                .is_some_and(|i| t.pre[i] == t.post[i]);
        let effect = zero_credit
            || flow_keys.contains(&(
                r.event.as_str(),
                r.pubkey.as_str(),
                r.user.as_str(),
                r.rail.as_str(),
                r.lamports.as_str(),
            ));
        authenticated &= effect;
        let record = json!({"user":r.user,"stake_account":r.pubkey,"rail":r.rail,"earned_epoch":earned,"received_slot":r.received_slot,"lamports":r.lamports,"signature":sig,"instruction":ix.path,"credit_instruction":path,"distribution":claim.distribution,"claim_status":claim.status,"validator_vote":vote,"merkle_root":claim.computed_root,"merkle_proof":claim.proof,"index":claim.index,"staker":claim.staker,"withdrawer":claim.withdrawer,"authenticated":authenticated,"exact_classified_credit":effect,"attribution":"successful submitted proof; root/distribution or Settlement PDA; unique claim marker; exact ledger credit"});
        if authenticated {
            let total = totals
                .entry(format!(
                    "{}:{}",
                    earned.map_or("unknown".into(), |e| e.to_string()),
                    r.rail
                ))
                .or_default();
            total.0 += 1;
            total.1 += r.lamports.parse::<u128>()?;
        } else {
            missing.push(record.clone());
        }
        receipts.push(record);
    }
    backtest::atomic(&root.join("live-receipts.json"), &json!(receipts))?;
    let register = backtest::read(root.join("jito-register.json"))?;
    let summary = backtest::read(root.join("jito-summary.json"))?;
    let roots = backtest::read(root.join("jito-root-verification.json"))?;
    let roots_complete = roots
        .as_object()
        .context("Jito roots object")?
        .values()
        .all(|v| v["verified"] == true)
        && array(&summary["mismatching_roots"])?.is_empty()
        && array(&summary["claim_status_mismatches"])?.is_empty();
    let mut allocations = BTreeMap::<String, (u128, u128, u128, usize)>::new();
    for leaf in array(&register)? {
        if leaf["rail"] != "jito_mev" {
            continue;
        }
        let user = text(&leaf["user"])?;
        let a = allocations.entry(user.into()).or_default();
        let amount = u128::from(number(&leaf["entitled_lamports"])?);
        a.0 += amount;
        if leaf["merkle_root_verified"] != true {
            a.3 += 1;
            continue;
        }
        match text(&leaf["state"])? {
            "received" => {
                if number(&leaf["claim_state"]["slot"])? <= p.end_slot {
                    a.1 += amount;
                } else {
                    a.3 += 1;
                }
            }
            "claimable" => a.2 += amount,
            _ => a.3 += 1,
        }
    }
    let mut grouped_receipts = BTreeMap::<(&str, &str), Vec<&Value>>::new();
    for r in &receipts {
        if r["earned_epoch"] == epoch && r["authenticated"] == true {
            grouped_receipts
                .entry((text(&r["user"])?, text(&r["rail"])?))
                .or_default()
                .push(r);
        }
    }
    let mut by_user = BTreeMap::new();
    let expected = expected_bonds_slot(epoch)?;
    let mut rail_totals = BTreeMap::<String, (u128, u128, u128)>::new();
    let mut statuses = BTreeMap::<String, BTreeMap<String, usize>>::new();
    for user in &p.users {
        let mut rails = BTreeMap::new();
        for (name, rail) in [("jito_mev", "jito_mev"), ("bonds", "bonds_settlement")] {
            let rs = grouped_receipts
                .get(&(user.user.as_str(), rail))
                .cloned()
                .unwrap_or_default();
            let received = rs.iter().try_fold(0u128, |a, r| {
                Ok::<_, anyhow::Error>(a + u128::from(number(&r["lamports"])?))
            })?;
            let (a, claimed, claimable, unknown) =
                allocations.get(&user.user).copied().unwrap_or_default();
            let (status, reason) = if name == "bonds" {
                (if p.end_slot<expected{format!("pending_expected_after_slot_{expected}")}else{"unverifiable_private_tree".into()},"Unsubmitted Bonds leaves are private. Arrival slot is an observation from earlier epochs, not a deadline or proof of zero entitlement.".to_owned())
            } else if !roots_complete || unknown > 0 || claimed != received {
                (
                    "pending_verification".into(),
                    format!(
                        "roots_complete={roots_complete}; unknown leaves={unknown}; claim-marker receipts at checkpoint={claimed}; authenticated live ledger receipts={received}"
                    ),
                )
            } else if claimable > 0 {
                ("claimable".into(),"Published merkle allocation exceeds claimed amount; current finalized ClaimStatus remains absent before expiry.".into())
            } else {
                ("settled".into(),"Every published Native allocation is root-verified and matches an authenticated receipt in this window, or has zero allocation.".into())
            };
            *statuses
                .entry(name.into())
                .or_default()
                .entry(status.clone())
                .or_default() += 1;
            let total = rail_totals.entry(name.into()).or_default();
            total.0 += received;
            if name == "jito_mev" {
                total.1 += a;
                total.2 += claimable;
            }
            rails.insert(name,json!({"received_lamports":received.to_string(),"entitled_lamports":if name=="jito_mev"&&roots_complete{Some(a.to_string())}else{None},"claimable_lamports":if name=="jito_mev"&&roots_complete&&unknown==0{Some(claimable.to_string())}else{None},"status":status,"proven_absent":name=="jito_mev"&&roots_complete&&a==0&&unknown==0,"reason":reason,"receipts":rs,"claim_marker_received_lamports":if name=="jito_mev"{Some(claimed.to_string())}else{None},"claim_state_as_of":"finalized RPC contexts recorded in evidence; after the closing checkpoint","expected_after_slot":if name=="bonds"{Some(expected)}else{None}}));
        }
        by_user.insert(user.user.clone(), rails);
    }
    let manifest = freeze(&root)?;
    let v = json!({"status":if missing.is_empty()&&roots_complete{"verified"}else{"pending"},"earned_epoch":epoch,"ledger_hash":p.ledger_hash,"window":p.window,"users":by_user,"receipts":receipts,"unauthenticated_receipts":missing,"jito":summary,"roots_complete":roots_complete,"receipt_totals_by_earned_epoch":totals.into_iter().map(|(k,(n,a))|(k,json!({"receipts":n,"lamports":a.to_string()}))).collect::<BTreeMap<_,_>>(),"rail_totals":rail_totals.into_iter().map(|(k,(r,e,c))|(k.clone(),json!({"received_lamports":r.to_string(),"entitled_lamports":if k=="jito_mev"{Some(e.to_string())}else{None},"claimable_lamports":if k=="jito_mev"{Some(c.to_string())}else{None}}))).collect::<BTreeMap<_,_>>(),"status_counts":statuses,"evidence_manifest":manifest});
    backtest::atomic(&root.join("earned-epoch.json"), &v)?;
    report::save_verifier(c, &p.window, &format!("earned_{epoch}"), &v)?;
    Ok(
        json!({"status":v["status"],"roots_complete":roots_complete,"jito":summary,"receipt_totals_by_earned_epoch":v["receipt_totals_by_earned_epoch"],"rail_totals":v["rail_totals"],"status_counts":v["status_counts"],"unauthenticated_receipts":v["unauthenticated_receipts"].as_array().map_or(0,Vec::len),"evidence_manifest":manifest}),
    )
}
fn evidence_hashes(root: &Path) -> Result<BTreeMap<String, String>> {
    fn files(root: &Path, dir: &Path, out: &mut BTreeMap<String, String>) -> Result<()> {
        for e in fs::read_dir(dir)? {
            let p = e?.path();
            if p.is_dir() {
                files(root, &p, out)?;
            } else {
                let rel = p.strip_prefix(root)?.to_string_lossy().into_owned();
                if [
                    "evidence-manifest.json",
                    "earned-epoch.json",
                    "selection.json",
                ]
                .contains(&rel.as_str())
                {
                    continue;
                }
                out.insert(rel, rewards_core::hash(fs::read(p)?));
            }
        }
        Ok(())
    }
    let mut hashes = BTreeMap::new();
    files(root, root, &mut hashes)?;
    Ok(hashes)
}
fn freeze(root: &Path) -> Result<Value> {
    let hashes = evidence_hashes(root)?;
    let path = root.join("evidence-manifest.json");
    let v = json!({"files":hashes,"sha256":rewards_core::hash_json(&hashes)?,"note":"Raw RPC responses and public metadata, plus derived registers and submitted proofs; ledger inputs are pinned separately by the capture manifest."});
    backtest::atomic(&path, &v)?;
    Ok(json!({"path":path,"sha256":v["sha256"]}))
}

/// Read only the public first protocol leaf, not the 10 GB generated-tree collection.
/// Its proof and chain root authenticate the epoch-specific claimant and fee candidate.
fn prepare_jito_config(root: &Path, epoch: u64, url: &str) -> Result<Value> {
    use serde::Deserialize;
    use std::io::Read;
    let path = root.join("tree-config.json");
    if path.exists() {
        let v = backtest::read(path)?;
        ensure!(v["epoch"] == epoch, "Jito config epoch");
        return Ok(v);
    }
    let source = format!(
        "https://storage.googleapis.com/jito-mainnet/{epoch}/dublin-mainnet-tip-router-1/{epoch}-merkle-tree-collection.json"
    );
    let prefix_path = root.join("published-tree-prefix.json.fragment");
    let prefix = if prefix_path.exists() {
        fs::read(&prefix_path)?
    } else {
        let client = reqwest::blocking::Client::builder()
            .timeout(std::time::Duration::from_secs(60))
            .gzip(false)
            .build()?;
        let response = client
            .get(&source)
            .header("Range", "bytes=0-32767")
            .send()?
            .error_for_status()?;
        ensure!(
            response.status() == reqwest::StatusCode::PARTIAL_CONTENT,
            "Jito generated tree must honor bounded Range"
        );
        ensure!(
            response
                .headers()
                .get("content-range")
                .and_then(|h| h.to_str().ok())
                .is_some_and(|h| h.starts_with("bytes 0-32767/")),
            "Jito tree prefix Content-Range"
        );
        let mut bytes = Vec::new();
        response.take(32769).read_to_end(&mut bytes)?;
        ensure!(bytes.len() == 32768, "Jito tree prefix length");
        fs::write(&prefix_path, &bytes)?;
        bytes
    };
    let text = std::str::from_utf8(&prefix)?;
    let collection = text
        .find("\"generated_merkle_trees\"")
        .context("generated tree collection header")?;
    let first = collection
        + text[collection..]
            .find('[')
            .context("tree collection array")?
        + 1;
    let first = first + text[first..].find('{').context("first generated tree")?;
    let nodes = first
        + text[first..]
            .find("\"tree_nodes\"")
            .context("first generated tree nodes")?;
    let header: Value =
        serde_json::from_str(&format!("{}\"tree_nodes\":[]}}", &text[first..nodes]))?;
    let array = nodes + text[nodes..].find('[').context("tree nodes array")? + 1;
    let node = Value::deserialize(&mut serde_json::Deserializer::from_str(&text[array..]))?;
    ensure!(
        header["distribution_program"] == rewards_core::JITO,
        "protocol reference must be tip distribution"
    );
    ensure!(
        node["staker_pubkey"] == rewards_core::SYSTEM
            && node["withdrawer_pubkey"] == rewards_core::SYSTEM,
        "protocol leaf must have default authorities"
    );
    let claimant = text_value(&node["claimant"])?;
    let amount = number(&node["amount"])?;
    let proof: Vec<[u8; 32]> = serde_json::from_value(node["proof"].clone())?;
    let hash = history::hashv(&[&bs58::decode(claimant).into_vec()?, &amount.to_le_bytes()]);
    let computed = history::merkle_root(history::hashv(&[&[0], &hash]), &proof);
    ensure!(
        json!(computed) == header["merkle_root"],
        "published protocol leaf proof root mismatch"
    );
    let distribution = text_value(&header["distribution_account"])?;
    let mut rpc = Rpc::new(url)?;
    let params = json!([distribution,{"encoding":"base64","commitment":"finalized"}]);
    let evidence = root.join("protocol-config-chain.json");
    let chain = if evidence.exists() {
        backtest::read(&evidence)?
    } else {
        let result = rpc.call("getAccountInfo", params.clone())?;
        let v = json!({"method":"getAccountInfo","params":params,"result":result,"endpoint":url});
        backtest::atomic(&evidence, &v)?;
        v
    };
    let a = &chain["result"]["value"];
    ensure!(
        a["owner"] == rewards_core::JITO,
        "protocol reference distribution owner"
    );
    let state = history::distribution_state(
        rewards_core::JITO,
        &STANDARD.decode(text_value(&a["data"][0])?)?,
    )?;
    ensure!(
        state.earned_epoch == epoch && state.root == Some(computed),
        "public protocol leaf must match earned epoch chain root"
    );
    let total = state.max_total_claim.parse::<u64>()?;
    let candidates: Vec<_> = (0..=10000u64)
        .filter(|bps| u128::from(total) * u128::from(*bps) / 10000 == u128::from(amount))
        .collect();
    ensure!(
        candidates.len() == 1,
        "protocol fee bps not uniquely determined by authenticated first leaf"
    );
    let v = json!({"epoch":epoch,"protocol_fee_claimant":claimant,"tip_protocol_fee_bps":candidates[0],"protocol_leaf":node,"distribution":distribution,"chain_root":computed,"source":source,"range":"bytes=0-32767","prefix_sha256":rewards_core::hash(&prefix),"evidence":"first published protocol leaf proof equals finalized earned-epoch distribution root; every reconstructed tree must independently equal its own chain root"});
    backtest::atomic(&path, &v)?;
    Ok(v)
}
fn text_value(v: &Value) -> Result<&str> {
    text(v)
}
