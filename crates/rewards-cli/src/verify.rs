use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::blocking::Client;
use rewards_core::{
    ingest,
    ledger::{self, Proof},
    model::{array, number, text},
    report,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

pub const RPC: &str = "https://api.mainnet-beta.solana.com";
pub fn vote_credits(capture: &Path, epoch: u64, url: &str) -> Result<Value> {
    let path = capture
        .join("enrichment")
        .join(format!("epoch-{epoch}-vote-credits.json"));
    if path.exists() {
        return Ok(json!({"status":"already_captured","evidence":path}));
    }
    let mut rpc = Rpc::new(url)?;
    let params = json!([{"commitment":"finalized","keepUnstakedDelinquents":true}]);
    let result = rpc.call("getVoteAccounts", params.clone())?;
    fs::create_dir_all(
        path.parent()
            .expect("joining enrichment and a filename always creates a parent"),
    )?;
    let value = json!({"method":"getVoteAccounts","params":params,"result":result,"endpoint":url,"earned_epoch":epoch,"provenance":"rpc_vote_credits","fetched_at":chrono::Utc::now().to_rfc3339()});
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    serde_json::to_writer(&mut f, &value)?;
    f.sync_all()?;
    Ok(
        json!({"status":"captured","evidence":path,"current":array(&value["result"]["current"])?.len(),"delinquent":array(&value["result"]["delinquent"])?.len()}),
    )
}
pub struct Rpc {
    client: Client,
    url: String,
    last: Option<Instant>,
    interval: Duration,
    gate: Option<Arc<Mutex<Option<Instant>>>>,
}
impl Rpc {
    pub fn new(url: &str) -> Result<Self> {
        Self::with_timeout(url, 40)
    }
    pub fn with_timeout(url: &str, seconds: u64) -> Result<Self> {
        Ok(Self {
            client: Client::builder()
                .user_agent("marinade-rewards-prototype/0.1")
                .timeout(Duration::from_secs(seconds))
                .build()?,
            url: url.into(),
            last: None,
            interval: Duration::from_millis(550),
            gate: None,
        })
    }
    pub fn interval(mut self, ms: u64) -> Self {
        self.interval = Duration::from_millis(ms.max(110));
        self
    }
    pub fn fork_shared(&self, gate: Arc<Mutex<Option<Instant>>>) -> Self {
        Self {
            client: self.client.clone(),
            url: self.url.clone(),
            last: None,
            interval: self.interval,
            gate: Some(gate),
        }
    }
    pub fn call(&mut self, method: &str, params: Value) -> Result<Value> {
        let v = self.request(
            method,
            json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}),
        )?;
        v.get("result").cloned().context("missing RPC result")
    }
    /// JSON-RPC batching keeps each method call within its documented address limit.
    pub fn calls(&mut self, method: &str, params: &[Value]) -> Result<Vec<Value>> {
        let payload: Vec<Value> = params
            .iter()
            .enumerate()
            .map(|(id, p)| json!({"jsonrpc":"2.0","id":id,"method":method,"params":p}))
            .collect();
        let v = self.request(method, json!(payload))?;
        let mut rows = array(&v)?.clone();
        rows.sort_by_key(|r| r["id"].as_u64().unwrap_or(u64::MAX));
        ensure!(
            rows.len() == params.len(),
            "RPC batch response length mismatch"
        );
        rows.into_iter()
            .enumerate()
            .map(|(i, r)| {
                ensure!(
                    r["id"].as_u64() == Some(i as u64),
                    "RPC batch response ID mismatch"
                );
                r.get("result").cloned().context("missing batch result")
            })
            .collect()
    }
    fn request(&mut self, method: &str, payload: Value) -> Result<Value> {
        let mut last_error = String::new();
        for attempt in 0..6 {
            if let Some(gate) = &self.gate {
                let mut last = gate
                    .lock()
                    .map_err(|_| anyhow::anyhow!("RPC request gate poisoned"))?;
                if let Some(t) = *last {
                    thread::sleep(self.interval.saturating_sub(t.elapsed()));
                }
                *last = Some(Instant::now());
            } else if let Some(last) = self.last {
                thread::sleep(self.interval.saturating_sub(last.elapsed()));
            }
            self.last = Some(Instant::now());
            let mut retry_after = 0u64;
            let result = (|| -> Result<Value> {
                let response = self.client.post(&self.url).json(&payload).send()?;
                let status = response.status();
                if !status.is_success() {
                    retry_after = response
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    bail!("HTTP {}", status.as_u16());
                }
                let v: Value = response.json()?;
                if !v["error"].is_null() {
                    bail!("RPC {}", v["error"]);
                }
                if let Some(rows) = v.as_array() {
                    for row in rows {
                        if !row["error"].is_null() {
                            bail!("RPC batch {}", row["error"]);
                        }
                    }
                }
                Ok(v)
            })();
            match result {
                Ok(v) => return Ok(v),
                Err(e) => {
                    last_error = format!("{e:#}");
                    if ["-32600", "-32601", "-32602", "-32015"]
                        .iter()
                        .any(|code| last_error.contains(code))
                    {
                        bail!("{method}: {last_error}");
                    }
                    if attempt < 5 {
                        thread::sleep(Duration::from_secs(
                            (2u64.pow(attempt + 1)).min(30).max(retry_after),
                        ));
                    }
                }
            }
        }
        bail!("{method} failed after 6 throttled attempts: {last_error}")
    }
}

pub fn snapshot(capture: &Path, label: &str, rpc_url: &str) -> Result<()> {
    ensure!(
        !label.contains(['/', '\\']) && !label.is_empty(),
        "invalid label"
    );
    let mut rpc = Rpc::with_timeout(rpc_url, 300)?;
    let folder = capture.join("snapshots");
    fs::create_dir_all(&folder)?;
    for entry in fs::read_dir(&folder)? {
        let entry = entry?;
        ensure!(
            !entry
                .file_name()
                .to_string_lossy()
                .starts_with(&format!("{label}-")),
            "snapshot label already exists; choose a new label"
        );
    }
    for (name, staker) in [
        ("max_yield", rewards_core::MAX_YIELD),
        ("exit", rewards_core::EXIT),
    ] {
        let v=rpc.call("getProgramAccounts",json!([rewards_core::STAKE,{"encoding":"base64","commitment":"confirmed","withContext":true,"filters":[{"memcmp":{"offset":12,"bytes":staker}}]}]))?;
        let slot = number(&v["context"]["slot"])?;
        let accounts=array(&v["value"])?.iter().map(|a|Ok(json!({"pubkey":text(&a["pubkey"])?,"lamports":number(&a["account"]["lamports"])?.to_string(),"data_b64":text(&a["account"]["data"][0])?}))).collect::<Result<Vec<_>>>()?;
        let path = folder.join(format!("{label}-{name}-{slot}.json"));
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        serde_json::to_writer(
            &mut f,
            &json!({"label":label,"staker":staker,"slot":slot,"accounts":accounts}),
        )?;
        f.sync_all()?;
        println!(
            "{}",
            json!({"snapshot":path,"slot":slot,"accounts":accounts.len()})
        );
    }
    Ok(())
}

pub fn determinism(c: &Connection, p: &Proof, capture: &Path) -> Result<Value> {
    let manifest: String =
        c.query_row("SELECT value FROM metadata WHERE key='manifest'", [], |r| {
            r.get(0)
        })?;
    let manifest: ingest::Manifest = serde_json::from_str(&manifest)?;
    let temp = tempfile::tempdir()?;
    let mut rebuilt = ingest::open(temp.path().join("rebuilt.sqlite"))?;
    let stats = ingest::import(&mut rebuilt, capture, &manifest)?;
    let replay = ledger::build(&mut rebuilt, &p.start_label, &p.end_label)?;
    // Reimport frozen bytes as a separate idempotency check. The fresh temp DB is dropped on return.
    let again = ingest::import(&mut rebuilt, capture, &manifest)?;
    let duplicate_insertions: usize = again.inserted.values().sum();
    let repeated = ledger::build(&mut rebuilt, &p.start_label, &p.end_label)?;
    let user_hash = rewards_core::hash_json(&p.users)?;
    let rebuilt_user_hash = rewards_core::hash_json(&replay.users)?;
    let passed = p.ledger_hash == replay.ledger_hash
        && replay.ledger_hash == repeated.ledger_hash
        && user_hash == rebuilt_user_hash
        && duplicate_insertions == 0
        && again.snapshots == 0;
    let v = json!({"status":if passed{"passed"}else{"failed"},"original_hash":p.ledger_hash,"fresh_database_hash":replay.ledger_hash,"idempotent_replay_hash":repeated.ledger_hash,"user_summaries_equal":user_hash==rebuilt_user_hash,"duplicate_insertions":duplicate_insertions,"fresh_raw_rows":stats.inserted,"frozen_manifest":manifest,"method":"new SQLite database rebuilt from frozen raw byte limits and SHA-256 pinned snapshots; temp database dropped"});
    report::save_verifier(c, &p.window, "determinism", &v)?;
    Ok(v)
}

pub fn inflation(
    c: &Connection,
    p: &Proof,
    epoch: u64,
    sample: usize,
    rpc_url: &str,
) -> Result<Value> {
    let mut q=c.prepare("SELECT DISTINCT pubkey FROM snapshot_accounts UNION SELECT pubkey FROM authority_intervals WHERE product='native'")?;
    let universe = q
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    // SHA-256 rank is a reproducible pseudorandom sample, independent of balances/reward size.
    let mut ranked: Vec<_> = universe
        .into_iter()
        .map(|k| {
            (
                rewards_core::hash(format!("marinade-inflation-v1:{epoch}:{k}")),
                k,
            )
        })
        .collect();
    ranked.sort();
    let universe_len = ranked.len();
    if sample > 0 {
        ranked.truncate(sample);
    }
    ensure!(
        sample == 0 || sample >= 2000 || universe_len < 2000,
        "audit sample must contain at least 2000 addresses (or --sample 0 for all)"
    );
    let keys: Vec<String> = ranked.into_iter().map(|(_, k)| k).collect();
    let mut rpc = Rpc::new(rpc_url)?;
    let epoch_info = match rpc.call("getEpochInfo", json!([{"commitment":"finalized"}])) {
        Ok(v) => v,
        Err(e) => {
            let v = json!({"status":"unavailable","endpoint":rpc_url,"error":e.to_string(),"selected":keys.len(),"matched":0});
            report::save_verifier(c, &p.window, "inflation", &v)?;
            return Ok(v);
        }
    };
    if number(&epoch_info["epoch"])? <= epoch
        || p.end_slot < (epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH
    {
        let v = json!({"status":"pending_epoch_boundary","earned_epoch":epoch,"finalized_current_epoch":epoch_info["epoch"],"selected":keys.len(),"queried":0,"matched":0,"nulls":0,"reason":"requested epoch reward receipts are not yet in this checkpoint window; run against a completed post-start checkpoint; null is never zero","endpoint":rpc_url});
        report::save_verifier(c, &p.window, "inflation", &v)?;
        return Ok(v);
    }
    let (reward_rows, _) = rewards_core::inflation::evidence(c, epoch)?;
    let dir = Path::new("data/verifiers");
    fs::create_dir_all(dir)?;
    let cache_path = dir.join(format!("{}-inflation-{epoch}.json", p.window));
    let mut cache = crate::inflation_cache::read(epoch, rpc_url)?;
    let mut new_addresses = 0;
    let mut nulls_without_receipt = 0;
    let mut nulls_with_receipt = Vec::new();
    let mut matched = 0;
    let mut nulls = 0;
    let mut not_captured = 0;
    let mut mismatches = Vec::new();
    let mut errors = Vec::new();
    let mut queried = 0;
    for chunk in keys.chunks(32) {
        match crate::inflation_cache::batch(&mut rpc, epoch, rpc_url, chunk, &mut cache) {
            Ok((v, fetched)) => {
                new_addresses += fetched;
                let rows = array(&v)?;
                ensure!(
                    rows.len() == chunk.len(),
                    "inflation response length mismatch"
                );
                for (key, row) in chunk.iter().zip(rows) {
                    queried += 1;
                    if row.is_null() {
                        nulls += 1;
                        if reward_rows.contains_key(key) {
                            nulls_with_receipt.push(key.clone());
                        } else {
                            nulls_without_receipt += 1;
                        }
                        continue;
                    }
                    let amount = number(&row["amount"])?;
                    let block = number(&row["effectiveSlot"])?;
                    let expected = reward_rows.get(key);
                    if let Some(entries) = expected {
                        let n: i128 = entries.iter().map(|r| r.1).sum();
                        let exact_record = entries.len() == 1
                            && entries[0].0 == block
                            && entries[0].2 == number(&row["postBalance"])?
                            && number(&row["epoch"])? == epoch;
                        // Nonzero blockRevenue is a different source, never silently inflation.
                        let block_reward = row
                            .get("blockRewardAmount")
                            .filter(|v| !v.is_null())
                            .map(number)
                            .transpose()?
                            .unwrap_or(0);
                        if n == i128::from(amount) && block_reward == 0 && exact_record {
                            matched += 1;
                        } else {
                            mismatches.push(json!({"pubkey":key,"captured":n.to_string(),"rpc":amount.to_string(),"block_reward":block_reward.to_string(),"effective_slot":block,"captured_entries":entries,"rpc_post_balance":row["postBalance"],"rpc_epoch":row["epoch"]}));
                        }
                    } else {
                        // No captured entry is unknown, even if the RPC returned zero.
                        not_captured += 1;
                    }
                }
            }
            Err(e) => {
                errors.push(e.to_string());
                break;
            }
        }
    }
    let cache_prefix = fs::read(crate::inflation_cache::path(epoch, rpc_url))?;
    fs::write(
        &cache_path,
        serde_json::to_vec(
            &json!({"epoch":epoch,"endpoint":rpc_url,"sample_seed":"marinade-inflation-v1","addresses":keys,"cache_file":crate::inflation_cache::path(epoch,rpc_url),"cache_prefix_bytes":cache_prefix.len(),"cache_sha256":rewards_core::hash(&cache_prefix)}),
        )?,
    )?;
    let status = if !errors.is_empty() {
        "incomplete_rpc"
    } else if !mismatches.is_empty() {
        "failed"
    } else if matched + nulls_without_receipt == keys.len() && nulls_with_receipt.is_empty() {
        "passed"
    } else {
        "incomplete_null_or_missing_capture"
    };
    let v = json!({"status":status,"ledger_hash":p.ledger_hash,"earned_epoch":epoch,"endpoint":rpc_url,"universe":universe_len,"selected":keys.len(),"queried":queried,"new_addresses_fetched":new_addresses,"matched":matched,"nulls":nulls,"nulls_without_receipt":nulls_without_receipt,"nulls_with_receipt":nulls_with_receipt,"rpc_rewards_missing_from_capture":not_captured,"mismatches":mismatches,"errors":errors,"evidence_file":cache_path,"batch_size":32,"minimum_request_interval_ms":550,"fields_checked":["amount","effectiveSlot","postBalance","epoch","exactly_one_runtime_entry","zero_blockRewardAmount"],"null_policy":"null is preserved, never converted to zero. Null with no runtime receipt means no RPC reward record; null with a captured receipt fails the audit. Active-stake eligibility is audited separately."});
    report::save_verifier(c, &p.window, "inflation", &v)?;
    Ok(v)
}

pub fn epoch_rewards(c: &Connection, p: &Proof, rpc_url: &str, earned_epoch: u64) -> Result<Value> {
    let mut rpc = Rpc::new(rpc_url)?;
    let result = (|| -> Result<Value> {
        let info = rpc.call("getEpochInfo", json!([{"commitment":"finalized"}]))?;
        let v=rpc.call("getAccountInfo",json!(["SysvarEpochRewards1111111111111111111111111",{"commitment":"finalized","encoding":"base64"}]))?;
        let raw = STANDARD.decode(text(&v["value"]["data"][0])?)?;
        ensure!(raw.len() >= 81, "short EpochRewards sysvar");
        let u64_at = |offset: usize| {
            u64::from_le_bytes(
                raw[offset..offset + 8]
                    .try_into()
                    .expect("81-byte length check covers every fixed 8-byte sysvar field"),
            )
        };
        let start_height = u64_at(0);
        let partitions = u64_at(8);
        let total = u64_at(64);
        let distributed = u64_at(72);
        let active = raw[80] != 0;
        let height: Option<u64> = c
            .query_row(
                "SELECT height FROM canonical_blocks WHERE slot=?1",
                [p.end_slot],
                |r| r.get(0),
            )
            .ok();
        let first_parent:Option<String>=c.query_row("SELECT json_extract(raw,'$.blockMeta.parentBlockhash') FROM canonical_blocks WHERE slot>=?1 AND slot<=?2 ORDER BY slot LIMIT 1",rusqlite::params![(earned_epoch+1)*rewards_core::MAINNET_SLOTS_PER_EPOCH,p.end_slot],|r|r.get(0)).ok().flatten();
        let sysvar_parent = rewards_core::decode::pubkey(&raw[16..48]);
        let parent_matches = first_parent.as_deref() == Some(sysvar_parent.as_str());
        let context_slot = number(&v["context"]["slot"])?;
        let complete_at_checkpoint = number(&info["epoch"])? == earned_epoch + 1
            && context_slot / rewards_core::MAINNET_SLOTS_PER_EPOCH == earned_epoch + 1
            && context_slot >= p.end_slot
            && parent_matches
            && !active
            && height.is_some_and(|h| h >= start_height.saturating_add(partitions));
        Ok(
            json!({"ledger_hash":p.ledger_hash,"status":if complete_at_checkpoint{"complete_at_checkpoint"}else{"pending_or_not_proven_at_checkpoint"},"earned_epoch":earned_epoch,"observed_finalized_epoch":info["epoch"],"context_slot":context_slot,"distribution_parent_matches_epoch":parent_matches,"active":active,"distribution_starting_block_height":start_height,"num_partitions":partitions,"total_rewards":total.to_string(),"distributed_rewards":distributed.to_string(),"checkpoint_block_height":height,"raw_base64":v["value"]["data"][0]}),
        )
    })();
    let v = result.unwrap_or_else(|e| json!({"status":"unavailable","error":e.to_string()}));
    report::save_verifier(c, &p.window, "epoch_rewards", &v)?;
    Ok(v)
}

/// A finalized completed partition remains completed in later windows/epochs.
/// Require a matching, independently verified earlier ledger and the same inflation receipts.
pub fn epoch_rewards_from_prior(
    c: &Connection,
    p: &Proof,
    epoch: u64,
    prior_path: &Path,
) -> Result<Value> {
    let prior_c =
        Connection::open_with_flags(prior_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let prior = ledger::proof(&prior_c)?;
    ensure!(
        prior.start_slot >= p.start_slot && prior.end_slot <= p.end_slot,
        "partition witness must be contained in the new window"
    );
    ensure!(
        prior.users.iter().all(|u| u.publishable)
            && rewards_core::earned::inflation_ready(&prior_c, &prior, epoch)?,
        "partition witness requires a publishable prior all-address inflation proof"
    );
    let witness = report::verifier(&prior_c, &prior.window, "epoch_rewards")?
        .context("prior partition witness missing")?;
    ensure!(
        witness["status"] == "complete_at_checkpoint"
            && witness["earned_epoch"] == epoch
            && witness["ledger_hash"] == prior.ledger_hash,
        "prior partition witness must match its ledger and earned epoch"
    );
    ensure!(
        number(&witness["context_slot"])? <= p.end_slot,
        "prior partition observation must precede the new closing slot"
    );
    let receipts = |p: &Proof| {
        p.receipts
            .iter()
            .filter(|r| r.rail == "inflation" && r.earned_epoch == Some(epoch))
            .map(|r| {
                (
                    r.key.clone(),
                    r.pubkey.clone(),
                    r.lamports.clone(),
                    r.received_slot,
                )
            })
            .collect::<std::collections::BTreeSet<_>>()
    };
    ensure!(
        receipts(&prior) == receipts(p),
        "new window inflation receipts differ from the completed prior partition proof"
    );
    let v = json!({"status":"complete_at_checkpoint","earned_epoch":epoch,"ledger_hash":p.ledger_hash,"source_window":prior.window,"source_ledger_hash":prior.ledger_hash,"source_db":prior_path,"context_slot":witness["context_slot"],"prior_witness":witness,"method":"completed finalized prior partition proof contained in this window; exact same earned-epoch inflation receipt identities, amounts and slots; prior all-address inflation, distribution and determinism gates passed"});
    report::save_verifier(c, &p.window, "epoch_rewards", &v)?;
    Ok(v)
}

/// Current account owners qualify counterparties, never change the historical ownership ledger.
pub fn counterparties(c: &Connection, p: &Proof, url: &str) -> Result<Value> {
    let keys = p
        .flows
        .iter()
        .filter(|f| f.kind == "ownership_in")
        .map(|f| f.user.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut rpc = Rpc::new(url)?;
    let root = Path::new("data/verifiers/counterparties");
    fs::create_dir_all(root)?;
    let mut addresses = std::collections::BTreeMap::new();
    for batch in keys.chunks(100) {
        let params = json!([batch,{"encoding":"base64","commitment":"finalized"}]);
        let key = rewards_core::hash_json(&params)?;
        let path = root.join(format!("{key}.json"));
        let raw = if path.exists() {
            crate::backtest::read(&path)?
        } else {
            let raw = json!({"method":"getMultipleAccounts","params":params,"result":rpc.call("getMultipleAccounts",params.clone())?,"endpoint":url,"fetched_at":chrono::Utc::now().to_rfc3339()});
            crate::backtest::atomic(&path, &raw)?;
            raw
        };
        ensure!(
            array(&raw["result"]["value"])?.len() == batch.len(),
            "counterparty RPC address count"
        );
        for (key, a) in batch.iter().zip(array(&raw["result"]["value"])?) {
            let off = rewards_core::identity::off_curve(key)?;
            let owner = a["owner"].as_str();
            addresses.insert(key.clone(),json!({"new_withdrawer":key,"off_curve":off,"owner":owner,"program_owned":owner.is_some_and(|owner|owner!=rewards_core::SYSTEM),"context_slot":raw["result"]["context"]["slot"],"evidence":path,"basis":"current finalized account owner; not a historical account-owner proof","note":"ownership transfer is capital; an off-curve or program-owned receiver is not necessarily a retail user"}));
        }
    }
    let v = json!({"status":"observed","ledger_hash":p.ledger_hash,"addresses":addresses,"program_owned_or_off_curve":addresses.values().filter(|v|v["off_curve"]==true||v["program_owned"]==true).count()});
    report::save_verifier(c, &p.window, "counterparties", &v)?;
    Ok(v)
}
