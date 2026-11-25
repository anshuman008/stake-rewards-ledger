//! Independent epoch audit can download while the archive backfill runs. Cached null stays null.
use crate::verify::Rpc;
use anyhow::{Result, ensure};
use rewards_core::model::{array, number, text};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

pub fn path(epoch: u64, url: &str) -> PathBuf {
    PathBuf::from(format!(
        "data/verifiers/inflation-{epoch}-{}.jsonl",
        &rewards_core::hash(url)[..12]
    ))
}
pub fn read(epoch: u64, url: &str) -> Result<BTreeMap<String, Value>> {
    let p = path(epoch, url);
    crate::backfill::repair_tail(&p)?;
    let mut rows = BTreeMap::new();
    if !p.exists() {
        return Ok(rows);
    }
    for line in BufReader::new(File::open(p)?).lines() {
        let line = line?;
        let v: Value = serde_json::from_str(&line)?;
        if number(&v["epoch"])? != epoch || v["endpoint"] != url {
            continue;
        }
        let keys = array(&v["addresses"])?;
        let result = array(&v["result"])?;
        ensure!(keys.len() == result.len(), "corrupt inflation audit batch");
        for (k, r) in keys.iter().zip(result) {
            rows.insert(text(k)?.into(), r.clone());
        }
    }
    Ok(rows)
}
pub fn append(epoch: u64, url: &str, keys: &[String], result: &Value) -> Result<()> {
    let p = path(epoch, url);
    fs::create_dir_all(
        p.parent()
            .expect("cache path is constructed by joining a directory and filename"),
    )?;
    let mut f = OpenOptions::new().create(true).append(true).open(p)?;
    let mut line = serde_json::to_vec(
        &json!({"epoch":epoch,"endpoint":url,"addresses":keys,"result":result,"commitment":"finalized","fetched_at":chrono::Utc::now().to_rfc3339()}),
    )?;
    line.push(b'\n');
    f.write_all(&line)?;
    f.sync_data()?;
    Ok(())
}
pub fn batch(
    rpc: &mut Rpc,
    epoch: u64,
    url: &str,
    keys: &[String],
    cache: &mut BTreeMap<String, Value>,
) -> Result<(Value, usize)> {
    let missing: Vec<String> = keys
        .iter()
        .filter(|k| !cache.contains_key(*k))
        .cloned()
        .collect();
    for chunk in missing.chunks(32) {
        let result = rpc.call(
            "getInflationReward",
            json!([chunk,{"epoch":epoch,"commitment":"finalized"}]),
        )?;
        ensure!(
            array(&result)?.len() == chunk.len(),
            "inflation result length mismatch"
        );
        append(epoch, url, chunk, &result)?;
        for (key, row) in chunk.iter().zip(array(&result)?) {
            cache.insert(key.clone(), row.clone());
        }
    }
    Ok((
        Value::Array(keys.iter().map(|k| cache[k].clone()).collect()),
        missing.len(),
    ))
}
pub fn fetch(capture: &Path, epoch: u64, url: &str) -> Result<Value> {
    let mut keys = BTreeSet::new();
    for entry in fs::read_dir(capture.join("snapshots"))? {
        let entry = entry?;
        if entry.path().extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let v: Value = serde_json::from_slice(&fs::read(entry.path())?)?;
        if !rewards_core::native(text(&v["staker"])?) {
            continue;
        }
        for a in array(&v["accounts"])? {
            keys.insert(text(&a["pubkey"])?.to_owned());
        }
    }
    let mut cache = read(epoch, url)?;
    let before = cache.len();
    let mut rpc = Rpc::new(url)?.interval(2100);
    let info = rpc.call("getEpochInfo", json!([{"commitment":"finalized"}]))?;
    ensure!(
        number(&info["epoch"])? > epoch,
        "inflation not yet paid for requested epoch"
    );
    let keys: Vec<String> = keys.into_iter().collect();
    let pending: Vec<String> = keys
        .iter()
        .filter(|k| !cache.contains_key(*k))
        .cloned()
        .collect();
    let chunks: Vec<&[String]> = pending.chunks(32).collect();
    let groups: Vec<&[&[String]]> = chunks.chunks(16).collect();
    let next = AtomicUsize::new(0);
    let gate = Arc::new(Mutex::new(None));
    std::thread::scope(|scope| -> Result<()> {
        let (tx, rx) = std::sync::mpsc::sync_channel(16);
        for _ in 0..4 {
            let tx = tx.clone();
            let next = &next;
            let groups = &groups;
            let mut worker = rpc.fork_shared(gate.clone());
            scope.spawn(move || {
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= groups.len() {
                        break;
                    }
                    let params: Vec<Value> = groups[i]
                        .iter()
                        .map(|chunk| json!([chunk,{"epoch":epoch,"commitment":"finalized"}]))
                        .collect();
                    let result = worker.calls("getInflationReward", &params);
                    if tx.send((i, result)).is_err() {
                        break;
                    }
                }
            });
        }
        drop(tx);
        for (n, (i, result)) in rx.into_iter().enumerate() {
            let results = result?;
            for (chunk, result) in groups[i].iter().zip(results) {
                ensure!(
                    array(&result)?.len() == chunk.len(),
                    "inflation response length mismatch"
                );
                append(epoch, url, chunk, &result)?;
                for (key, row) in chunk.iter().zip(array(&result)?) {
                    cache.insert(key.clone(), row.clone());
                }
            }
            if (n + 1) % 5 == 0 {
                println!(
                    "{}",
                    json!({"epoch":epoch,"audited_addresses":cache.len(),"total_addresses":keys.len(),"cache":path(epoch,url)})
                );
            }
        }
        Ok(())
    })?;
    Ok(
        json!({"status":"download_complete","epoch":epoch,"addresses":keys.len(),"new_addresses_fetched":cache.len()-before,"nulls":keys.iter().filter(|k|cache[*k].is_null()).count(),"cache":path(epoch,url),"minimum_request_interval_ms":2100,"json_rpc_calls_per_http_batch":16,"addresses_per_method_call":32,"null_policy":"retained as null; never converted to zero"}),
    )
}
