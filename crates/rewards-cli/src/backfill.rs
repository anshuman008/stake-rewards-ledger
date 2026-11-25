use crate::verify::Rpc;
use anyhow::{Result, ensure};
use rewards_core::{
    model::{Transaction, array, number, text},
    rpc_normalize,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BackfillRun {
    pub provenance: String,
    pub from_slot: u64,
    pub to_slot: u64,
    pub endpoint: String,
    pub commitment: String,
    pub status: String,
    pub produced_slots: Vec<u64>,
    pub completed_slots: BTreeSet<u64>,
    pub skipped_slots: Vec<u64>,
    pub errors: BTreeMap<u64, String>,
    pub selected_transactions: usize,
    pub scanned_transactions: usize,
    pub native_accounts_touched: BTreeSet<String>,
    pub native_balances_changed: BTreeSet<String>,
    pub account_writes_available: bool,
    pub filter_policy: String,
    pub minimum_request_interval_ms: u64,
    pub max_supported_transaction_version: u64,
    pub compatibility_notes: Vec<String>,
}
fn millis() -> Result<u64> {
    Ok(u64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis(),
    )?)
}
fn timestamp() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
fn atomic(path: &Path, v: &impl Serialize) -> Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    serde_json::to_writer_pretty(&mut file, v)?;
    file.sync_all()?;
    fs::rename(tmp, path)?;
    Ok(())
}
fn line(file: &mut BufWriter<File>, row: &Value) -> Result<()> {
    serde_json::to_writer(&mut *file, row)?;
    file.write_all(b"\n")?;
    Ok(())
}
fn append(path: &Path) -> Result<BufWriter<File>> {
    Ok(BufWriter::new(
        OpenOptions::new().create(true).append(true).open(path)?,
    ))
}
pub fn run(capture: &Path, from: u64, to: u64, url: &str, jobs: usize) -> Result<Value> {
    ensure!(
        from <= to && to - from <= 500_000,
        "invalid getBlocks range"
    );
    let folder = capture.join("backfills").join(format!("{from}-{to}"));
    ensure!(
        !folder.is_symlink(),
        "refusing to modify a linked backfill directory; choose a new isolated repair range"
    );
    fs::create_dir_all(&folder)?;
    let manifest_path = folder.join("manifest.json");
    let mut known = BTreeSet::<String>::new();
    for entry in fs::read_dir(capture.join("snapshots"))? {
        let entry = entry?;
        if entry.path().extension().and_then(|s| s.to_str()) == Some("json") {
            let v: Value = serde_json::from_slice(&fs::read(entry.path())?)?;
            for a in array(&v["accounts"])? {
                known.insert(text(&a["pubkey"])?.into());
            }
        }
    }
    let initial_native = known.clone();
    let mut rpc = Rpc::with_timeout(url, 180)?;
    let produced = rpc.call("getBlocks", json!([from,to,{"commitment":"finalized"}]))?;
    let produced_slots: Vec<u64> = array(&produced)?
        .iter()
        .map(number)
        .collect::<Result<_>>()?;
    let produced_set: BTreeSet<_> = produced_slots.iter().copied().collect();
    let finalized = rpc.call("getSlot", json!([{"commitment":"finalized"}]))?;
    ensure!(
        number(&finalized)? >= to,
        "backfill range extends beyond current finalized watermark"
    );
    atomic(
        &folder.join("getBlocks.json"),
        &json!({"method":"getBlocks","params":[from,to,{"commitment":"finalized"}],"result":produced,"endpoint":url,"provenance":"rpc_backfill","observed_finalized_slot":finalized,"createdAt":timestamp()}),
    )?;
    let mut run = if manifest_path.exists() {
        let old: BackfillRun = serde_json::from_slice(&fs::read(&manifest_path)?)?;
        ensure!(
            old.produced_slots == produced_slots,
            "finalized block list changed while resuming backfill"
        );
        old
    } else {
        BackfillRun {provenance:"rpc_backfill".into(),from_slot:from,to_slot:to,endpoint:url.into(),commitment:"finalized".into(),status:"in_progress".into(),produced_slots,completed_slots:BTreeSet::new(),skipped_slots:(from..=to).filter(|s|!produced_set.contains(s)).collect(),errors:BTreeMap::new(),selected_transactions:0,scanned_transactions:0,native_accounts_touched:BTreeSet::new(),native_balances_changed:BTreeSet::new(),account_writes_available:false,filter_policy:"recorder program/staker set PLUS known Native addresses; the extra address watch catches pure System credits absent from the program filter; new Native accounts discovered from Stake instructions".into(),minimum_request_interval_ms:550,max_supported_transaction_version:0,compatibility_notes:Vec::new()}
    };
    if run.endpoint != url {
        run.compatibility_notes.push(format!("resumed with {url}; original provider {} rate limited; finalized getBlocks list verified identical",run.endpoint));
        run.endpoint = url.into();
    }
    // Recover discovered Native children from already normalized rows on resume.
    let tx_path = folder.join("transactions.jsonl");
    if tx_path.exists() {
        use std::io::BufRead;
        for l in std::io::BufReader::new(File::open(&tx_path)?).lines() {
            let v: Value = serde_json::from_str(&l?)?;
            let t = Transaction::parse(&v)?;
            rpc_normalize::observe_native(&t, &mut known)?;
        }
    }
    run.status = "in_progress".into();
    atomic(&manifest_path, &run)?;
    for name in ["blocks_meta", "transactions", "slots"] {
        repair_tail(&folder.join(format!("{name}.jsonl")))?;
    }
    let mut blocks = append(&folder.join("blocks_meta.jsonl"))?;
    let mut transactions = append(&tx_path)?;
    let mut slots = append(&folder.join("slots.jsonl"))?;
    let mut pending: Vec<u64> = run
        .produced_slots
        .iter()
        .filter(|s| !run.completed_slots.contains(s))
        .copied()
        .collect();
    // Boundary receipts are most useful first; canonical replay subsequently sorts by chain order.
    // The filter includes the union of both endpoint snapshots, so later children remain watched.
    if from / rewards_core::MAINNET_SLOTS_PER_EPOCH != to / rewards_core::MAINNET_SLOTS_PER_EPOCH {
        pending.sort_by_key(|s| {
            (
                u8::from(
                    *s / rewards_core::MAINNET_SLOTS_PER_EPOCH
                        == from / rewards_core::MAINNET_SLOTS_PER_EPOCH,
                ),
                *s,
            )
        });
    }
    let gate = std::sync::Arc::new(std::sync::Mutex::new(None));
    let next = std::sync::atomic::AtomicUsize::new(0);
    let committed = std::sync::atomic::AtomicUsize::new(0);
    let stop = std::sync::atomic::AtomicBool::new(false);
    let version = std::sync::atomic::AtomicU64::new(run.max_supported_transaction_version);
    std::thread::scope(|scope| -> Result<()> {
        use std::sync::atomic::Ordering;
        let (tx, rx) = std::sync::mpsc::sync_channel(16);
        for _ in 0..jobs.clamp(1, 8) {
            let tx = tx.clone();
            let next = &next;
            let committed = &committed;
            let stop = &stop;
            let pending = &pending;
            let version = &version;
            let mut worker = rpc.fork_shared(gate.clone());
            scope.spawn(move || {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= pending.len() {
                        break;
                    }
                    while i >= committed.load(Ordering::Relaxed) + 16
                        && !stop.load(Ordering::Relaxed)
                    {
                        std::thread::sleep(std::time::Duration::from_millis(50));
                    }
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let slot = pending[i];
                    let result = fetch_block(&mut worker, slot, version.load(Ordering::Relaxed));
                    if let Ok((_, v, _)) = &result {
                        version.fetch_max(*v, Ordering::Relaxed);
                    }
                    if tx.send((i, slot, result)).is_err() {
                        break;
                    }
                }
            });
        }
        drop(tx);
        let mut buffer = BTreeMap::new();
        let outcome = (|| -> Result<()> {
            for expected in 0..pending.len() {
                while !buffer.contains_key(&expected) {
                    let (i, slot, result) = rx
                        .recv()
                        .map_err(|_| anyhow::anyhow!("RPC workers ended early"))?;
                    buffer.insert(i, (slot, result));
                }
                let (slot, fetched) = buffer
                    .remove(&expected)
                    .expect("buffer contains expected index after contains_key guard");
                let result = (|| -> Result<()> {
                    let (b, version, note) = fetched?;
                    run.max_supported_transaction_version =
                        run.max_supported_transaction_version.max(version);
                    if let Some(note) = note {
                        run.compatibility_notes.push(note);
                    }
                    let mut rows =
                        rpc_normalize::block(slot, &b, &mut known, millis()?, &timestamp())?;
                    rows.block["rpc_endpoint"] = json!(url);
                    for row in &mut rows.transactions {
                        row["rpc_endpoint"] = json!(url);
                    }
                    let mut touched = BTreeSet::new();
                    let mut changed = BTreeSet::new();
                    for row in &rows.transactions {
                        let t = Transaction::parse(row)?;
                        for (index, key) in t.keys.iter().enumerate() {
                            if initial_native.contains(key) || known.contains(key) {
                                touched.insert(key.clone());
                                if t.pre[index] != t.post[index] {
                                    changed.insert(key.clone());
                                }
                            }
                        }
                        line(&mut transactions, row)?;
                    }
                    line(&mut blocks, &rows.block)?;
                    line(
                        &mut slots,
                        &json!({"recv_ms":millis()?,"provenance":"rpc_backfill","filters":["rpc_backfill"],"createdAt":timestamp(),"slot":{"slot":slot.to_string(),"parent":number(&b["parentSlot"])?.to_string(),"status":2}}),
                    )?;
                    for file in [&mut blocks, &mut transactions, &mut slots] {
                        file.flush()?;
                        file.get_ref().sync_data()?;
                    }
                    run.scanned_transactions += rows.all_transactions;
                    run.selected_transactions += rows.transactions.len();
                    run.native_accounts_touched.extend(touched);
                    run.native_balances_changed.extend(changed);
                    run.completed_slots.insert(slot);
                    run.errors.remove(&slot);
                    Ok(())
                })();
                if let Err(e) = result {
                    run.errors.insert(slot, e.to_string());
                }
                atomic(&manifest_path, &run)?;
                if run.completed_slots.len() % 25 == 0 || !run.errors.is_empty() {
                    println!(
                        "{}",
                        json!({"backfill":format!("{from}-{to}"),"completed_blocks":run.completed_slots.len(),"produced_blocks":run.produced_slots.len(),"selected_transactions":run.selected_transactions,"errors":run.errors.len(),"native_accounts_touched":run.native_accounts_touched.len()})
                    );
                }
                committed.store(expected + 1, Ordering::Relaxed);
            }
            Ok(())
        })();
        stop.store(true, Ordering::Relaxed);
        drop(rx);
        outcome
    })?;
    run.status =
        if run.errors.is_empty() && run.completed_slots.len() == run.produced_slots.len() {
            if run.produced_slots.is_empty() {
                "verified_skipped"
            } else {
                "complete"
            }
        } else {
            "incomplete"
        }
        .into();
    atomic(&manifest_path, &run)?;
    Ok(json!({"manifest":manifest_path,"result":run}))
}

type FetchedBlock = (Value, u64, Option<String>);
fn fetch_block(rpc: &mut Rpc, slot: u64, version: u64) -> Result<FetchedBlock> {
    let params = |v| json!([slot,{"commitment":"finalized","encoding":"json","transactionDetails":"full","rewards":true,"maxSupportedTransactionVersion":v}]);
    match rpc.call("getBlock", params(version)) {
        Ok(b) => Ok((b, version, None)),
        Err(e)
            if version == 0
                && e.to_string().contains("-32015")
                && e.to_string().contains("version (1)") =>
        {
            let note = format!(
                "slot {slot}: maxSupportedTransactionVersion=0 rejected by mainnet RPC; explicit error requires version 1: {e}"
            );
            Ok((rpc.call("getBlock", params(1))?, 1, Some(note)))
        }
        Err(e) => Err(e),
    }
}

/// Incomplete trailing records belong to an interrupted RPC helper, never the active recorder.
pub fn repair_tail(path: &Path) -> Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    if !path.exists() {
        return Ok(());
    }
    let mut f = OpenOptions::new().read(true).write(true).open(path)?;
    let len = f.metadata()?.len();
    if len == 0 {
        return Ok(());
    }
    f.seek(SeekFrom::End(-1))?;
    let mut last = [0];
    f.read_exact(&mut last)?;
    if last[0] == b'\n' {
        return Ok(());
    }
    let bytes = fs::read(path)?;
    let cut = bytes.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    if serde_json::from_slice::<Value>(&bytes[cut..]).is_ok() {
        f.seek(SeekFrom::End(0))?;
        f.write_all(b"\n")?;
    } else {
        f.set_len(cut as u64)?;
    }
    f.sync_all()?;
    Ok(())
}

/// Repair program-filter misses through account-write txnSignature, outside the active capture.
/// Sparse repairs never assert complete block coverage or manufacture raw account writes.
pub fn repair_signatures(
    c: &rusqlite::Connection,
    p: &rewards_core::ledger::Proof,
    out: &Path,
    url: &str,
) -> Result<Value> {
    use anyhow::Context;
    ensure!(
        out.join("accounts.jsonl").is_symlink(),
        "repair output must be a separate prepared capture overlay with linked read-only inputs"
    );
    ensure!(
        !out.join("backfills").is_symlink(),
        "repair backfills must be isolated"
    );
    let start = p
        .snapshot_cuts
        .get("opening")
        .and_then(|cuts| cuts.values().min().copied())
        .unwrap_or(p.start_slot);
    let mut q=c.prepare("SELECT DISTINCT a.signature,a.slot FROM raw_accounts a WHERE a.slot>?1 AND a.slot<=?2 AND a.signature IS NOT NULL AND NOT EXISTS(SELECT 1 FROM raw_transactions t WHERE t.signature=a.signature) AND EXISTS(SELECT 1 FROM raw_slots s WHERE s.slot=a.slot AND s.status IN(1,2)) AND NOT EXISTS(SELECT 1 FROM raw_slots s WHERE s.slot=a.slot AND s.status=6) ORDER BY a.slot,a.signature")?;
    let targets = q
        .query_map(rusqlite::params![start, p.end_slot], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut rpc = Rpc::new(url)?;
    let mut repaired = Vec::new();
    let mut errors = Vec::new();
    let cache = out.join("signature-rpc");
    fs::create_dir_all(&cache)?;
    for (signature, slot) in &targets {
        let result = (|| -> Result<Value> {
            let mut get = |method: &str, params: Value| -> Result<Value> {
                let path = cache.join(format!(
                    "{}-{}.json",
                    method,
                    rewards_core::hash_json(&params)?
                ));
                let raw = if path.exists() {
                    serde_json::from_slice(&fs::read(&path)?)?
                } else {
                    let raw = json!({"method":method,"params":params,"endpoint":url,"result":rpc.call(method,params.clone())?,"fetched_at":timestamp()});
                    atomic(&path, &raw)?;
                    raw
                };
                Ok(raw["result"].clone())
            };
            let raw = get(
                "getTransaction",
                json!([signature,{"encoding":"json","commitment":"finalized","maxSupportedTransactionVersion":1}]),
            )?;
            ensure!(
                number(&raw["slot"])? == *slot,
                "account-write/RPC transaction slot mismatch"
            );
            ensure!(
                raw["meta"]["err"].is_null(),
                "failed transaction cannot explain stake write"
            );
            let block = get(
                "getBlock",
                json!([slot,{"transactionDetails":"signatures","rewards":false,"commitment":"finalized","maxSupportedTransactionVersion":1}]),
            )?;
            let index = array(&block["signatures"])?
                .iter()
                .position(|s| s.as_str() == Some(signature))
                .context("repair signature absent from finalized block")?;
            let mut row = rpc_normalize::transaction(&raw, u64::try_from(index)?)?;
            ensure!(
                Transaction::parse(&row)?.signature == *signature,
                "RPC repair signature mismatch"
            );
            row["rpc_endpoint"] = json!(url);
            row["signature_repair"] = json!({"account_write_txn_signature":signature,"finalized_block_index":index,"raw_evidence":cache});
            let folder = out
                .join("backfills")
                .join(format!("signature-{slot}-{signature}"));
            ensure!(!folder.is_symlink(), "refusing linked repair directory");
            fs::create_dir_all(&folder)?;
            // Both files are deterministic and this directory belongs only to the repair overlay.
            let mut tx = File::create(folder.join("transactions.jsonl"))?;
            serde_json::to_writer(&mut tx, &row)?;
            tx.write_all(b"\n")?;
            tx.sync_all()?;
            let status = json!({"provenance":"rpc_signature_repair","slot":{"slot":slot.to_string(),"status":2}});
            let mut statuses = File::create(folder.join("slots.jsonl"))?;
            serde_json::to_writer(&mut statuses, &status)?;
            statuses.write_all(b"\n")?;
            statuses.sync_all()?;
            let manifest = json!({"provenance":"rpc_signature_repair","from_slot":slot,"to_slot":slot,"status":"targeted_transactions_only","signature":signature,"commitment":"finalized","completed_slots":[],"produced_slots":[slot],"account_writes_available":false,"selected_transactions":1,"basis":"getTransaction(finalized), getBlock signatures for exact tx index, matching captured account-write txnSignature; not a full block scan"});
            atomic(&folder.join("manifest.json"), &manifest)?;
            Ok(
                json!({"signature":signature,"slot":slot,"transaction_index":index,"repair":folder,"instructions":Transaction::parse(&row)?.instructions.len()}),
            )
        })();
        match result {
            Ok(v) => repaired.push(v),
            Err(e) => {
                errors.push(json!({"signature":signature,"slot":slot,"reason":format!("{e:#}")}))
            }
        }
    }
    Ok(
        json!({"status":if errors.is_empty(){"repaired"}else{"pending"},"candidates":targets.len(),"repaired":repaired,"errors":errors,"next":"Freeze only these new targeted repair files together with the original byte-limited manifest, then import into a fresh DB and reconcile. Never advance the live cuts implicitly."}),
    )
}

/// Pin finalized status observations missed by the stream, without asserting full block coverage.
pub fn repair_finality(
    c: &rusqlite::Connection,
    p: &rewards_core::ledger::Proof,
    out: &Path,
    url: &str,
) -> Result<Value> {
    ensure!(
        out.join("accounts.jsonl").is_symlink() && !out.join("backfills").is_symlink(),
        "finality repairs require an isolated prepared overlay"
    );
    let start = p
        .snapshot_cuts
        .get("opening")
        .and_then(|cuts| cuts.values().min().copied())
        .unwrap_or(p.start_slot);
    let audit = rewards_core::finality::audit(c, start, p.end_slot)?;
    let mut rpc = Rpc::new(url)?;
    let mut repaired = Vec::new();
    let mut errors = Vec::new();
    for value in array(&audit["missing_finalized_slots"])? {
        let slot = number(value)?;
        let outcome = (|| -> Result<Value> {
            let folder = out.join("backfills").join(format!("finality-{slot}"));
            ensure!(!folder.is_symlink(), "refusing linked finality repair");
            fs::create_dir_all(&folder)?;
            let path = folder.join("getBlock.json");
            let params = json!([slot,{"transactionDetails":"signatures","rewards":false,"commitment":"finalized","maxSupportedTransactionVersion":1}]);
            let evidence = if path.exists() {
                serde_json::from_slice(&fs::read(&path)?)?
            } else {
                let v = json!({"method":"getBlock","params":params,"result":rpc.call("getBlock",params.clone())?,"endpoint":url,"fetched_at":timestamp()});
                atomic(&path, &v)?;
                v
            };
            let block = &evidence["result"];
            ensure!(!block.is_null(), "finalized block unavailable");
            if let Ok(old) = rewards_core::ingest::canonical_block(c, slot) {
                ensure!(
                    old["blockMeta"]["blockhash"] == block["blockhash"],
                    "finalized block hash differs from admitted branch"
                );
            }
            let row = json!({"provenance":"rpc_finality_repair","slot":{"slot":slot.to_string(),"status":2},"finalized_blockhash":block["blockhash"],"evidence_sha256":rewards_core::hash_json(&evidence)?});
            let mut f = File::create(folder.join("slots.jsonl"))?;
            serde_json::to_writer(&mut f, &row)?;
            f.write_all(b"\n")?;
            f.sync_all()?;
            atomic(
                &folder.join("manifest.json"),
                &json!({"status":"targeted_finality_only","provenance":"rpc_finality_repair","from_slot":slot,"to_slot":slot,"produced_slots":[slot],"completed_slots":[],"commitment":"finalized","account_writes_available":false,"evidence_sha256":rewards_core::hash_json(&evidence)?,"basis":"non-null getBlock(finalized), matching captured blockhash when present; not a complete block scan"}),
            )?;
            Ok(json!({"slot":slot,"repair":folder}))
        })();
        match outcome {
            Ok(v) => repaired.push(v),
            Err(e) => errors.push(json!({"slot":slot,"reason":format!("{e:#}")})),
        }
    }
    Ok(
        json!({"status":if errors.is_empty(){"repaired"}else{"pending"},"repaired":repaired,"errors":errors,"next":"augment the frozen manifest with only these new files, import and reconcile a fresh DB"}),
    )
}
