//! Sparse Old Faithful CAR reader. Only index buckets and authenticated block/reward DAG nodes
//! are downloaded; the multi-GB offset indexes and full epoch CAR are never downloaded.
use super::*;
use anyhow::{Context, bail};
use ciborium::Value as Cbor;
use prost::Message;
use std::{
    io::Read,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};
use xxhash_rust::xxh64::xxh64;

#[path = "archive_wire.rs"]
mod wire;

const LIMIT: u64 = 40_000_000_000;
#[derive(Clone)]
struct Remote {
    client: reqwest::blocking::Client,
    root: PathBuf,
    bytes: Arc<AtomicU64>,
    budget: Arc<AtomicU64>,
    requests: Arc<AtomicU64>,
    wall: Arc<Mutex<f64>>,
}
impl Remote {
    fn get(&self, url: &str, start: u64, len: u64) -> Result<Vec<u8>> {
        ensure!(len > 0 && len <= 32_000_000, "oversized archive range");
        let key = rewards_core::hash(format!("{url}:{start}:{len}"));
        let path = self.root.join("ranges").join(format!("{key}.bin"));
        if path.exists() {
            let bytes = fs::read(path)?;
            ensure!(bytes.len() as u64 == len, "truncated cached archive range");
            return Ok(bytes);
        }
        let mut last = String::new();
        for attempt in 0..6 {
            self.budget
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    n.checked_add(len).filter(|n| *n <= LIMIT)
                })
                .map_err(|_| anyhow::anyhow!("40 GB Old Faithful payload budget reached"))?;
            let now = Instant::now();
            self.requests.fetch_add(1, Ordering::Relaxed);
            let result = (|| -> Result<Vec<u8>> {
                let mut r = self
                    .client
                    .get(url)
                    .header("Range", format!("bytes={start}-{}", start + len - 1))
                    .send()?;
                if r.status().as_u16() == 200 {
                    ensure!(
                        start == 0 && r.content_length() == Some(len),
                        "archive ignored Range; refusing unbounded download"
                    );
                } else {
                    ensure!(
                        r.status().as_u16() == 206,
                        "archive HTTP {}; partial content required",
                        r.status()
                    );
                    let range = r
                        .headers()
                        .get("content-range")
                        .context("missing Content-Range")?
                        .to_str()?;
                    ensure!(
                        range.starts_with(&format!("bytes {start}-{}", start + len - 1)),
                        "wrong Content-Range: {range}"
                    );
                }
                let mut out = Vec::with_capacity(len as usize);
                r.by_ref().take(len + 1).read_to_end(&mut out)?;
                self.bytes.fetch_add(out.len() as u64, Ordering::Relaxed);
                ensure!(out.len() as u64 == len, "truncated archive range");
                *self
                    .wall
                    .lock()
                    .map_err(|_| anyhow::anyhow!("archive metrics mutex poisoned"))? +=
                    now.elapsed().as_secs_f64();
                Ok(out)
            })();
            match result {
                Ok(bytes) => {
                    fs::create_dir_all(path.parent().context("ranges parent")?)?;
                    let tmp = path.with_extension(format!(
                        "{}-{:?}.tmp",
                        std::process::id(),
                        std::thread::current().id()
                    ));
                    fs::write(&tmp, &bytes)?;
                    fs::rename(tmp, path)?;
                    return Ok(bytes);
                }
                Err(e) => last = e.to_string(),
            }
            if attempt < 5 {
                thread::sleep(Duration::from_secs((1 << attempt).min(20)));
            }
        }
        bail!("archive range {url} {start}+{len}: {last}")
    }
    fn stats(&self, seconds: f64) -> Result<Value> {
        Ok(
            json!({"successful_payload_bytes_downloaded":self.bytes.load(Ordering::Relaxed),"http_requests":self.requests.load(Ordering::Relaxed),"sum_request_seconds":*self.wall.lock().map_err(|_| anyhow::anyhow!("archive metrics mutex poisoned"))?,"wall_seconds_this_run":seconds,"bandwidth_cap_bytes":LIMIT,"disk_cache_cap_bytes":60_000_000_000u64,"measurement":"response payload bytes, excluding HTTP/TLS overhead; cached ranges do not increment download bytes; aggregate throughput = new payload bytes / run wall time"}),
        )
    }
}
fn le(b: &[u8]) -> u64 {
    let mut a = [0; 8];
    a[..b.len()].copy_from_slice(b);
    u64::from_le_bytes(a)
}
struct Index {
    url: String,
    header: Vec<u8>,
    value: usize,
    buckets: u64,
    head_len: u64,
    remote: Remote,
    local: Option<Vec<u8>>,
}
impl Index {
    fn open(remote: &Remote, url: String, local: bool) -> Result<Self> {
        let header = remote.get(&url, 0, 65536)?;
        ensure!(
            &header[..8] == b"compiszd",
            "unsupported compact index magic"
        );
        let value = le(&header[12..20]) as usize;
        let buckets = le(&header[20..24]);
        let head_len = 12 + le(&header[8..12]);
        ensure!(
            header[24] == 1 && buckets > 0 && value > 0 && value <= 64,
            "invalid compact index header"
        );
        let mut out = Self {
            url,
            header,
            value,
            buckets,
            head_len,
            remote: remote.clone(),
            local: None,
        };
        if local {
            // Slot index is small. Its final bucket extent gives the exact file length.
            let d = out.read(out.head_len + (buckets - 1) * 16, 16)?;
            let end = le(&d[10..16]) + le(&d[4..8]) * (3 + value as u64);
            ensure!(end <= 32_000_000, "slot index unexpectedly large");
            out.local = Some(remote.get(&out.url, 0, end)?);
        }
        Ok(out)
    }
    fn read(&self, offset: u64, len: u64) -> Result<Vec<u8>> {
        if let Some(local) = &self.local {
            return Ok(local
                .get(offset as usize..(offset + len) as usize)
                .context("index bounds")?
                .to_vec());
        }
        if offset + len <= self.header.len() as u64 {
            return Ok(self.header[offset as usize..(offset + len) as usize].to_vec());
        }
        self.remote.get(&self.url, offset, len)
    }
    fn lookup(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut h = xxh64(key, 0);
        let r = self.buckets.wrapping_neg() % self.buckets;
        while h < r {
            h ^= h >> 33;
            h = h.wrapping_mul(0xff51afd7ed558ccd);
            h ^= h >> 33;
            h = h.wrapping_mul(0xc4ceb9fe1a85ec53);
            h ^= h >> 33;
        }
        let d = self.read(self.head_len + (h % self.buckets) * 16, 16)?;
        let domain = &d[..4];
        let entries = le(&d[4..8]) as usize;
        let hash_len = d[8] as usize;
        let offset = le(&d[10..16]);
        ensure!(
            hash_len == 3 && entries <= 1 << 24,
            "unsupported compact bucket"
        );
        let stride = 3 + self.value;
        let mut input = vec![0; 32];
        input[..4].copy_from_slice(domain);
        input.extend_from_slice(key);
        let wanted = xxh64(&input, 0) & 0x00ff_ffff;
        let bucket = self.read(offset, (entries * stride) as u64)?;
        let mut i = 0;
        while i < entries {
            let b = &bucket[i * stride..(i + 1) * stride];
            let got = le(&b[..3]);
            if got == wanted {
                return Ok(Some(b[3..].to_vec()));
            }
            i = i * 2 + 1 + usize::from(got < wanted);
        }
        Ok(None)
    }
}
fn vint(b: &[u8]) -> Result<(usize, usize)> {
    let mut n = 0usize;
    for (i, x) in b.iter().take(10).enumerate() {
        n |= usize::from(x & 127) << (7 * i);
        if x & 128 == 0 {
            return Ok((n, i + 1));
        }
    }
    bail!("bad CAR varint")
}
fn arr(v: &Cbor) -> Result<&Vec<Cbor>> {
    if let Cbor::Array(a) = v {
        Ok(a)
    } else {
        bail!("expected CBOR tuple")
    }
}
fn num(v: &Cbor) -> Result<u64> {
    if let Cbor::Integer(x) = v {
        Ok(u64::try_from(*x)?)
    } else {
        bail!("expected CBOR integer")
    }
}
fn data(v: &Cbor) -> Result<&[u8]> {
    if let Cbor::Bytes(b) = v {
        Ok(b)
    } else {
        bail!("expected CBOR bytes")
    }
}
fn link(v: &Cbor) -> Result<&[u8]> {
    if let Cbor::Tag(42, b) = v {
        let bytes = data(b)?;
        ensure!(bytes.first() == Some(&0), "invalid CID tag");
        Ok(&bytes[1..])
    } else {
        bail!("expected CBOR CID link")
    }
}
struct EpochReader {
    car: String,
    slot: Index,
    offset: Index,
    remote: Remote,
}
impl EpochReader {
    fn node(&self, cid: &[u8]) -> Result<Cbor> {
        ensure!(
            cid.len() == 36 && cid[..4] == [1, 0x71, 0x12, 0x20],
            "unsupported CID codec/hash"
        );
        let value = self
            .offset
            .lookup(cid)?
            .context("CID absent from archive index")?;
        ensure!(value.len() == 9, "offset value ABI");
        let offset = le(&value[..6]);
        let size = le(&value[6..]);
        let raw = self.remote.get(&self.car, offset, size + 10)?;
        let (section, prefix) = vint(&raw)?;
        ensure!(
            section >= 36 && prefix + section <= raw.len(),
            "CAR section bounds"
        );
        ensure!(
            &raw[prefix..prefix + 36] == cid,
            "CID index collision or corrupt CAR pointer"
        );
        let body = &raw[prefix + 36..prefix + section];
        ensure!(
            rewards_core::hash(body)
                == cid[4..]
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>(),
            "CAR CID SHA-256 mismatch"
        );
        Ok(ciborium::from_reader(body)?)
    }
    fn frames(&self, v: &Cbor) -> Result<Vec<u8>> {
        let first = arr(v)?;
        let mut frames = vec![(
            first.get(2).and_then(|v| num(v).ok()).unwrap_or(0),
            data(first.get(4).context("frame payload")?)?.to_vec(),
        )];
        let mut todo = Vec::new();
        if let Some(Cbor::Array(links)) = first.get(5) {
            for l in links {
                todo.push(link(l)?.to_vec());
            }
        }
        while let Some(cid) = todo.pop() {
            let v = self.node(&cid)?;
            let a = arr(&v)?;
            frames.push((num(&a[2])?, data(&a[4])?.to_vec()));
            if let Some(Cbor::Array(links)) = a.get(5) {
                for l in links {
                    todo.push(link(l)?.to_vec());
                }
            }
            ensure!(frames.len() < 10000, "unbounded data-frame chain");
        }
        if let Some(total) = first.get(3).and_then(|v| num(v).ok()) {
            ensure!(total as usize == frames.len(), "missing data frame");
        }
        frames.sort_by_key(|(i, _)| *i);
        for (expected, (index, _)) in frames.iter().enumerate() {
            ensure!(*index == expected as u64, "data frame index gap/duplicate");
        }
        let bytes: Vec<_> = frames.into_iter().flat_map(|(_, b)| b).collect();
        if let Some(Cbor::Integer(hash)) = first.get(1) {
            let expected: i128 = (*hash).into();
            ensure!(
                frame_crc64(&bytes) == expected as u64 || frame_fnv(&bytes) == expected as u64,
                "data frame checksum mismatch"
            );
        }
        Ok(bytes)
    }
    fn block(&self, slot: u64) -> Result<Option<Value>> {
        let Some(cid) = self.slot.lookup(&slot.to_le_bytes())? else {
            return Ok(None);
        };
        let node = self.node(&cid)?;
        let b = arr(&node)?;
        ensure!(num(&b[1])? == slot, "slot index returned another slot");
        let meta = arr(&b[4])?;
        let reward_cid = link(&b[5])?;
        let reward = self.node(reward_cid)?;
        let r = arr(&reward)?;
        ensure!(num(&r[1])? == slot, "rewards slot mismatch");
        let bytes = self.frames(&r[2])?;
        let payload = if bytes.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            zstd::stream::decode_all(bytes.as_slice())?
        } else {
            bytes
        };
        let rewards = Rewards::decode(payload.as_slice())?;
        Ok(Some(
            json!({"provenance":"old_faithful","epoch_car":self.car,"slot":slot,"block_cid":bs58::encode(&cid).into_string(),"rewards_cid":bs58::encode(reward_cid).into_string(),"parent_slot":num(&meta[0])?,"block_height":meta.get(2).and_then(|x|num(x).ok()),"rewards":rewards.rewards.into_iter().map(|r|json!({"pubkey":r.pubkey,"lamports":r.lamports.to_string(),"post_balance":r.post_balance.to_string(),"reward_type":r.reward_type,"commission":r.commission,"commission_bps":r.commission_bps})).collect::<Vec<_>>(),"cid_sha256_verified":true}),
        ))
    }
}
#[derive(Clone, PartialEq, Message)]
struct Rewards {
    #[prost(message, repeated, tag = "1")]
    rewards: Vec<Reward>,
}
#[derive(Clone, PartialEq, Message)]
struct Reward {
    #[prost(string, tag = "1")]
    pubkey: String,
    #[prost(int64, tag = "2")]
    lamports: i64,
    #[prost(uint64, tag = "3")]
    post_balance: u64,
    #[prost(int32, tag = "4")]
    reward_type: i32,
    #[prost(string, tag = "5")]
    commission: String,
    #[prost(string, tag = "6")]
    commission_bps: String,
}

pub fn extract(root: &Path, earned: u64, url: &str, jobs: usize) -> Result<Value> {
    let base = root.join("old-faithful");
    fs::create_dir_all(&base)?;
    let started = Instant::now();
    let (remote, before, _) = remote_for(&base)?;
    let mut rpc = Rpc::new(url)?;
    for epoch in earned + 1..=1083 {
        let epoch_dir = base.join(epoch.to_string());
        fs::create_dir_all(&epoch_dir)?;
        let cid_path = epoch_dir.join("root.cid");
        let cid = if cid_path.exists() {
            fs::read_to_string(&cid_path)?
        } else {
            let text = remote
                .client
                .get(format!(
                    "https://files.old-faithful.net/{epoch}/epoch-{epoch}.cid"
                ))
                .send()?
                .error_for_status()?
                .text()?;
            fs::write(&cid_path, &text)?;
            text
        };
        let cid = cid.trim();
        let prefix = format!("https://files.old-faithful.net/{epoch}/epoch-{epoch}-{cid}-mainnet-");
        let reader = EpochReader {
            car: format!("https://files.old-faithful.net/{epoch}/epoch-{epoch}.car"),
            slot: Index::open(&remote, format!("{prefix}slot-to-cid.index"), true)?,
            offset: Index::open(
                &remote,
                format!("{prefix}cid-to-offset-and-size.index"),
                false,
            )?,
            remote: remote.clone(),
        };
        let first = epoch * rewards_core::MAINNET_SLOTS_PER_EPOCH;
        let blocks = cached_rpc(
            &mut rpc,
            root,
            "getBlocks",
            json!([first,first+799,{"commitment":"finalized"}]),
        )?;
        let slots: Vec<_> = array(&blocks)?.iter().map(number).collect::<Result<_>>()?;
        let pending: Vec<_> = slots
            .iter()
            .copied()
            .filter(|s| !epoch_dir.join(format!("{s}.json")).exists())
            .collect();
        let next = AtomicUsize::new(0);
        std::thread::scope(|scope| -> Result<()> {
            let (tx, rx) = std::sync::mpsc::sync_channel(16);
            for _ in 0..jobs.clamp(1, 16) {
                let reader = &reader;
                let next = &next;
                let pending = &pending;
                let tx = tx.clone();
                scope.spawn(move || {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= pending.len() {
                            break;
                        }
                        let slot = pending[i];
                        if tx.send((slot, reader.block(slot))).is_err() {
                            break;
                        }
                    }
                });
            }
            drop(tx);
            for (n, (slot, result)) in rx.into_iter().enumerate() {
                let v = result?.context("getBlocks slot absent from Old Faithful")?;
                atomic(&epoch_dir.join(format!("{slot}.json")), &v)?;
                if (n + 1) % 50 == 0 {
                    atomic(
                        &base.join("metrics.json"),
                        &remote.stats(started.elapsed().as_secs_f64())?,
                    )?;
                    println!(
                        "{}",
                        json!({"stage":"old_faithful","epoch":epoch,"new_blocks":n+1,"target_blocks":pending.len(),"payload_bytes":remote.bytes.load(Ordering::Relaxed)})
                    );
                }
            }
            Ok(())
        })?;
        atomic(
            &base.join("metrics.json"),
            &remote.stats(started.elapsed().as_secs_f64())?,
        )?;
    }
    let mut stats = remote.stats(started.elapsed().as_secs_f64())?;
    stats["new_bytes_this_run"] = json!(remote.bytes.load(Ordering::Relaxed) - before);
    stats["aggregate_payload_mb_per_second"] = json!(
        (remote.bytes.load(Ordering::Relaxed) - before) as f64
            / started.elapsed().as_secs_f64()
            / 1_000_000.0
    );
    stats["jobs"] = json!(jobs);
    atomic(&base.join("metrics.json"), &stats)?;
    Ok(stats)
}
fn remote_for(base: &Path) -> Result<(Remote, u64, Value)> {
    fs::create_dir_all(base)?;
    let old = if base.join("metrics.json").exists() {
        read(base.join("metrics.json"))?
    } else {
        json!({})
    };
    let tx_stats = if base.join("transaction-metrics.json").exists() {
        read(base.join("transaction-metrics.json"))?
    } else {
        json!({})
    };
    let cached_bytes = if base.join("ranges").exists() {
        fs::read_dir(base.join("ranges"))?
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("bin"))
            .map(|e| e.metadata().map_or(0, |m| m.len()))
            .sum::<u64>()
    } else {
        0
    };
    let before = old["successful_payload_bytes_downloaded"]
        .as_u64()
        .unwrap_or(0)
        .max(cached_bytes);
    let remote = Remote {
        client: reqwest::blocking::Client::builder()
            .user_agent("marinade-rewards-prototype/0.2")
            .timeout(Duration::from_secs(90))
            .build()?,
        root: base.to_owned(),
        bytes: Arc::new(AtomicU64::new(before)),
        budget: Arc::new(AtomicU64::new(before)),
        requests: Arc::new(AtomicU64::new(
            old["http_requests"]
                .as_u64()
                .unwrap_or(0)
                .max(tx_stats["http_requests"].as_u64().unwrap_or(0)),
        )),
        wall: Arc::new(Mutex::new(
            old["sum_request_seconds"]
                .as_f64()
                .unwrap_or(0.0)
                .max(tx_stats["sum_request_seconds"].as_f64().unwrap_or(0.0)),
        )),
    };
    Ok((remote, before, old))
}

impl EpochReader {
    fn transaction(&self, index: &Index, signature: &str, expected_slot: u64) -> Result<Value> {
        let sig = bs58::decode(signature).into_vec()?;
        let cid = index
            .lookup(&sig)?
            .context("signature absent from archive")?;
        let node = self.node(&cid)?;
        let a = arr(&node)?;
        let slot = num(&a[3])?;
        ensure!(
            slot == expected_slot,
            "archive transaction slot differs from finalized signature history"
        );
        let position = a
            .get(4)
            .and_then(|x| num(x).ok())
            .context("archive transaction lacks canonical index")?;
        let raw = self.frames(&a[1])?;
        let compressed = self.frames(&a[2])?;
        let meta = if compressed.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            zstd::stream::decode_all(compressed.as_slice())?
        } else {
            compressed
        };
        let row = wire::decode(&raw, &meta, slot, position, &cid)?;
        ensure!(
            rewards_core::model::Transaction::parse(&row)?.signature == signature,
            "signature index collision"
        );
        Ok(row)
    }
}

pub fn transactions(root: &Path, earned: u64, jobs: usize, probe: bool) -> Result<Value> {
    let base = root.join("old-faithful");
    let started = Instant::now();
    let (remote, before, _) = remote_for(&base)?;
    let mut by_epoch = BTreeMap::<u64, BTreeMap<String, u64>>::new();
    let mut crosschecks = BTreeSet::new();
    // Include independent RPC comparisons, not only missing transactions.
    for entry in fs::read_dir(root.join("transactions"))? {
        let v = read(entry?.path())?;
        let t = &v["result"];
        if t.is_null() {
            continue;
        }
        let slot = number(&t["slot"])?;
        if slot / rewards_core::MAINNET_SLOTS_PER_EPOCH < earned + 1
            || slot / rewards_core::MAINNET_SLOTS_PER_EPOCH > 1083
        {
            continue;
        }
        let sig = text(&t["transaction"]["signatures"][0])?.to_owned();
        if crosschecks.len() < 32 {
            by_epoch
                .entry(slot / rewards_core::MAINNET_SLOTS_PER_EPOCH)
                .or_default()
                .insert(sig.clone(), slot);
            crosschecks.insert(sig);
        }
    }
    if !probe {
        for entry in fs::read_dir(root.join("signatures"))? {
            let v = read(entry?.path())?;
            for row in array(&v["result"])? {
                let slot = number(&row["slot"])?;
                if slot / rewards_core::MAINNET_SLOTS_PER_EPOCH < earned + 1
                    || slot / rewards_core::MAINNET_SLOTS_PER_EPOCH > 1083
                    || !row["err"].is_null()
                {
                    continue;
                }
                let sig = text(&row["signature"])?;
                if !root
                    .join("transactions")
                    .join(format!("{sig}.json"))
                    .exists()
                {
                    by_epoch
                        .entry(slot / rewards_core::MAINNET_SLOTS_PER_EPOCH)
                        .or_default()
                        .insert(sig.into(), slot);
                }
            }
        }
    }
    let mut saved = 0;

    let mut errors = Vec::new();
    for (epoch, tasks) in by_epoch {
        let cid = fs::read_to_string(base.join(epoch.to_string()).join("root.cid"))?;
        let prefix = format!(
            "https://files.old-faithful.net/{epoch}/epoch-{epoch}-{}-mainnet-",
            cid.trim()
        );
        let reader = EpochReader {
            car: format!("https://files.old-faithful.net/{epoch}/epoch-{epoch}.car"),
            slot: Index::open(&remote, format!("{prefix}slot-to-cid.index"), true)?,
            offset: Index::open(
                &remote,
                format!("{prefix}cid-to-offset-and-size.index"),
                false,
            )?,
            remote: remote.clone(),
        };
        let index = Index::open(&remote, format!("{prefix}sig-to-cid.index"), false)?;
        let pending: Vec<_> = tasks
            .into_iter()
            .filter(|(s, _)| {
                !root
                    .join("archive-transactions")
                    .join(format!("{s}.json"))
                    .exists()
            })
            .collect();
        let next = AtomicUsize::new(0);
        std::thread::scope(|scope| -> Result<()> {
            let (tx, rx) = std::sync::mpsc::sync_channel(16);
            for _ in 0..jobs.clamp(1, 16) {
                let tx = tx.clone();
                let pending = &pending;
                let next = &next;
                let reader = &reader;
                let index = &index;
                scope.spawn(move || {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= pending.len() {
                            break;
                        }
                        let (sig, slot) = &pending[i];
                        if tx
                            .send((sig.clone(), reader.transaction(index, sig, *slot)))
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
            drop(tx);
            for (done, (sig, result)) in rx.into_iter().enumerate() {
                let row = match result {
                    Ok(v) => v,
                    Err(e) => {
                        errors.push(json!({"signature":sig,"error":format!("{e:#}")}));
                        continue;
                    }
                };
                if crosschecks.contains(&sig) {
                    let old = rpc_row(root, &sig)?;
                    compare_transactions(&old, &row)?;
                }
                atomic(
                    &root
                        .join("archive-transactions")
                        .join(format!("{sig}.json")),
                    &row,
                )?;
                atomic(&root.join("normalized").join(format!("{sig}.json")), &row)?;
                saved += 1;
                if (done + 1) % 50 == 0 {
                    println!(
                        "{}",
                        json!({"stage":"archive_transactions","epoch":epoch,"completed":done+1,"target":pending.len(),"payload_bytes":remote.bytes.load(Ordering::Relaxed)})
                    );
                }
            }
            Ok(())
        })?;
    }
    let mut comparison_rows = Vec::new();
    for sig in &crosschecks {
        let path = root
            .join("archive-transactions")
            .join(format!("{sig}.json"));
        if path.exists() {
            let row = read(path)?;
            compare_transactions(&rpc_row(root, sig)?, &row)?;
            comparison_rows.push(json!({"signature":sig,"verified":true,"fields":"slot, signature, account keys including ALT, all pre/post balances, fee, error flag, every outer/inner instruction and CPI ancestry"}));
        }
    }
    let compared = comparison_rows.len();
    atomic(
        &base.join("rpc-transaction-comparisons.json"),
        &json!(comparison_rows),
    )?;
    let mut stats = remote.stats(started.elapsed().as_secs_f64())?;
    stats["new_bytes_this_run"] = json!(remote.bytes.load(Ordering::Relaxed) - before);
    stats["jobs"] = json!(jobs);
    stats["transactions_saved"] = json!(saved);
    stats["independent_rpc_transaction_comparisons"] = json!(compared);
    stats["errors"] = json!(errors);
    atomic(&base.join("transaction-metrics.json"), &stats)?;
    use std::io::Write as _;
    let mut log = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(base.join("transaction-runs.jsonl"))?;
    serde_json::to_writer(&mut log, &stats)?;
    log.write_all(b"\n")?;
    log.sync_all()?;
    // Preserve reward run performance; cumulative budget baseline comes from cached range sizes.
    Ok(stats)
}
fn compare_transactions(a: &Value, b: &Value) -> Result<()> {
    let a = rewards_core::model::Transaction::parse(a)?;
    let b = rewards_core::model::Transaction::parse(b)?;
    ensure!(
        a.signature == b.signature
            && a.slot == b.slot
            && a.keys == b.keys
            && a.pre == b.pre
            && a.post == b.post
            && a.fee == b.fee
            && a.failed == b.failed,
        "archive/RPC transaction balances or keys differ"
    );
    ensure!(
        serde_json::to_value(a.instructions)? == serde_json::to_value(b.instructions)?,
        "archive/RPC instruction/CPI mismatch"
    );
    Ok(())
}

fn rpc_row(root: &Path, sig: &str) -> Result<Value> {
    let v = read(root.join("transactions").join(format!("{sig}.json")))?;
    rpc_value(&v["result"])
}
fn rpc_value(t: &Value) -> Result<Value> {
    let slot = number(&t["slot"])?;
    let fake = json!({"blockhash":t["transaction"]["message"]["recentBlockhash"],"previousBlockhash":t["transaction"]["message"]["recentBlockhash"],"parentSlot":slot.saturating_sub(1),"blockHeight":0,"blockTime":t["blockTime"],"rewards":[],"transactions":[{"transaction":t["transaction"],"meta":t["meta"],"version":t["version"]}]});
    let mut known = array(&t["transaction"]["message"]["accountKeys"])?
        .iter()
        .map(|k| text(k).map(str::to_owned))
        .collect::<Result<BTreeSet<_>>>()?;
    rewards_core::rpc_normalize::block(slot, &fake, &mut known, 0, "rpc_comparison")?
        .transactions
        .into_iter()
        .next()
        .context("RPC comparison transaction filtered")
}

fn frame_crc64(bytes: &[u8]) -> u64 {
    static TABLE: std::sync::LazyLock<[u64; 256]> = std::sync::LazyLock::new(|| {
        let mut table = [0; 256];
        for (i, n) in table.iter_mut().enumerate() {
            let mut c = i as u64;
            for _ in 0..8 {
                c = if c & 1 != 0 {
                    (c >> 1) ^ 0xd800000000000000
                } else {
                    c >> 1
                };
            }
            *n = c;
        }
        table
    });
    let mut crc = !0u64;
    for b in bytes {
        crc = TABLE[((crc as u8) ^ b) as usize] ^ (crc >> 8);
    }
    !crc
}
fn frame_fnv(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for b in bytes {
        h = (h ^ u64::from(*b)).wrapping_mul(0x100000001b3);
    }
    h
}

pub(super) fn redecode(row: &Value) -> Result<Value> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    ensure!(
        row["cid_sha256_verified"] == true,
        "archive record lacks validated CID provenance"
    );
    let t = rewards_core::model::Transaction::parse(row)?;
    let raw = STANDARD.decode(text(&row["raw_transaction_b64"])?)?;
    let meta = STANDARD.decode(text(&row["raw_meta_proto_b64"])?)?;
    let cid = bs58::decode(text(&row["transaction_cid_bytes_base58"])?).into_vec()?;
    let decoded = wire::decode(&raw, &meta, t.slot, t.index, &cid)?;
    compare_transactions(row, &decoded)?;
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    #[test]
    fn invalid_or_truncated_cached_index_headers_return_errors() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        fs::create_dir_all(root.join("ranges")).unwrap();
        let remote = Remote {
            client: reqwest::blocking::Client::new(),
            root: root.clone(),
            bytes: Arc::new(AtomicU64::new(0)),
            budget: Arc::new(AtomicU64::new(0)),
            requests: Arc::new(AtomicU64::new(0)),
            wall: Arc::new(Mutex::new(0.0)),
        };
        let url = "fixture://index";
        let path = root.join("ranges").join(format!(
            "{}.bin",
            rewards_core::hash(format!("{url}:0:65536"))
        ));
        let mut header = vec![0; 65536];
        header[..8].copy_from_slice(b"compiszd");
        header[12..20].copy_from_slice(&u64::MAX.to_le_bytes());
        header[20..24].copy_from_slice(&1u32.to_le_bytes());
        header[24] = 1;
        fs::write(&path, &header).unwrap();
        assert!(Index::open(&remote, url.into(), false).is_err());
        header[12..20].copy_from_slice(&36u64.to_le_bytes());
        fs::write(&path, &header).unwrap();
        assert!(Index::open(&remote, url.into(), false).is_ok());
        fs::write(path, &header[..8]).unwrap();
        assert!(Index::open(&remote, url.into(), false).is_err());
        assert_eq!(remote.requests.load(Ordering::Relaxed), 0);
    }
    fn fixtures() -> Value {
        serde_json::from_str(include_str!("fixtures/archive-transactions.json")).unwrap()
    }
    #[test]
    fn real_legacy_and_v0_archive_wire_match_independent_rpc() {
        let f = fixtures();
        assert!(f.as_array().unwrap().len() >= 2);
        for v in f.as_array().unwrap() {
            let a = &v["archive"];
            let raw = STANDARD
                .decode(a["raw_transaction_b64"].as_str().unwrap())
                .unwrap();
            let meta = STANDARD
                .decode(a["raw_meta_proto_b64"].as_str().unwrap())
                .unwrap();
            let t = rewards_core::model::Transaction::parse(a).unwrap();
            let cid = bs58::decode(a["transaction_cid_bytes_base58"].as_str().unwrap())
                .into_vec()
                .unwrap();
            let decoded = wire::decode(&raw, &meta, t.slot, t.index, &cid).unwrap();
            compare_transactions(&rpc_value(&v["rpc_result"]).unwrap(), &decoded).unwrap();
        }
    }
    #[test]
    fn truncated_real_wire_fails_closed() {
        let f = fixtures();
        let a = &f[0]["archive"];
        let mut raw = STANDARD
            .decode(a["raw_transaction_b64"].as_str().unwrap())
            .unwrap();
        let meta = STANDARD
            .decode(a["raw_meta_proto_b64"].as_str().unwrap())
            .unwrap();
        raw.pop();
        assert!(wire::decode(&raw, &meta, 0, 0, &[0; 36]).is_err());
    }
    #[test]
    fn unsupported_wire_version_requires_rpc_fallback() {
        let f = fixtures();
        let a = &f[0]["archive"];
        let mut raw = STANDARD
            .decode(a["raw_transaction_b64"].as_str().unwrap())
            .unwrap();
        let meta = STANDARD
            .decode(a["raw_meta_proto_b64"].as_str().unwrap())
            .unwrap();
        let (n, prefix) = vint(&raw).unwrap();
        raw[prefix + n * 64] = 0x81;
        assert!(
            wire::decode(&raw, &meta, 0, 0, &[0; 36])
                .unwrap_err()
                .to_string()
                .contains("unsupported")
        );
    }
    #[test]
    fn frame_crc64_matches_go_iso_checksum() {
        assert_eq!(frame_crc64(b"123456789"), 0xb90956c775a41001);
    }
    #[test]
    fn empty_frame_checksums_match_supported_algorithms() {
        assert_eq!(frame_crc64(b""), 0);
        assert_eq!(frame_fnv(b""), 0xcbf29ce484222325);
    }
}
