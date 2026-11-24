use anyhow::{Context, Result, ensure};
use clap::Parser;
use fs2::FileExt;
use futures::{SinkExt, StreamExt};
use rewards_recorder::{
    descriptors, encode_update, reconnect_delay_ms, replay_unavailable, subscription,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use yellowstone_grpc_client::{ClientTlsConfig, GeyserGrpcClient};
use yellowstone_grpc_proto::prelude::{
    SubscribeRequest, SubscribeRequestPing, subscribe_update::UpdateOneof,
};

#[derive(Parser)]
#[command(
    about = "Record Native stake account updates, relevant transactions, and slot evidence over Yellowstone"
)]
struct Args {
    /// Dedicated capture directory; only one writer may use it.
    #[arg(long)]
    out: PathBuf,
    /// Yellowstone gRPC endpoint.
    #[arg(
        long,
        default_value = "https://solana-yellowstone-grpc.publicnode.com:443"
    )]
    endpoint: String,
    /// Solana JSON-RPC endpoint for finalized snapshots.
    #[arg(long, default_value = "https://api.mainnet-beta.solana.com")]
    rpc: String,
    /// Credential file to read when X_TOKEN is unset.
    #[arg(long)]
    token_file: Option<PathBuf>,
    /// Stop after this many seconds; 0 records continuously.
    #[arg(long, default_value_t = 0)]
    seconds: u64,
    /// Skip the initial finalized stake snapshots.
    #[arg(long)]
    skip_snapshots: bool,
    /// Resume a stopped capture from its durable cursor.
    #[arg(long)]
    resume: bool,
}
struct Output {
    dir: PathBuf,
    files: BTreeMap<String, BufWriter<File>>,
}
impl Output {
    fn line(&mut self, name: &str, v: &Value) -> Result<()> {
        if !self.files.contains_key(name) {
            self.files.insert(
                name.into(),
                BufWriter::new(
                    OpenOptions::new()
                        .append(true)
                        .create(true)
                        .open(self.dir.join(format!("{name}.jsonl")))?,
                ),
            );
        }
        let f = self
            .files
            .get_mut(name)
            .expect("missing file was inserted immediately above");
        serde_json::to_writer(&mut *f, v)?;
        f.write_all(b"\n")?;
        Ok(())
    }
    fn log(&mut self, event: &str, mut extra: Value) -> Result<()> {
        extra["event"] = json!(event);
        extra["ts"] =
            json!(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true));
        self.line("log", &extra)?;
        self.files
            .get_mut("log")
            .expect("line(\"log\") inserted the log writer before flushing")
            .flush()?;
        // No arbitrary response headers or credentials are ever logged.
        println!("{extra}");
        Ok(())
    }
    fn checkpoint(&mut self, slot: u64) -> Result<()> {
        for f in self.files.values_mut() {
            f.flush()?;
            f.get_ref().sync_data()?;
        }
        let tmp = self.dir.join("cursor.tmp");
        let mut cursor = File::create(&tmp)?;
        serde_json::to_writer(&mut cursor, &json!({"lastSlot":slot.to_string()}))?;
        cursor.sync_all()?;
        fs::rename(tmp, self.dir.join("cursor.json"))?;
        Ok(())
    }
}
fn lock_output(output: &Arc<Mutex<Output>>) -> Result<std::sync::MutexGuard<'_, Output>> {
    output
        .lock()
        .map_err(|_| anyhow::anyhow!("output writer poisoned"))
}
fn scrub(error: impl ToString, token: &str) -> String {
    error.to_string().replace(token, "[redacted]")
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    fs::create_dir_all(args.out.join("snapshots"))?;
    ensure!(
        args.resume || !args.out.join("log.jsonl").exists(),
        "output exists; only use --resume after its previous recorder has stopped"
    );
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(args.out.join("recorder.lock"))?;
    lock.try_lock_exclusive()
        .context("another Rust recorder owns this output directory")?;
    let default_token = PathBuf::from(std::env::var("HOME").context("HOME missing")?)
        .join(".config/marinade-rewards/x_token");
    let x_token = std::env::var("X_TOKEN")
        .or_else(|_| fs::read_to_string(args.token_file.as_deref().unwrap_or(&default_token)))
        .context("read X_TOKEN or token file")?;
    let x_token = x_token.trim().to_owned();
    ensure!(!x_token.is_empty(), "empty token");
    let initial_slot = fs::read(args.out.join("cursor.json"))
        .ok()
        .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
        .and_then(|v| v["lastSlot"].as_str()?.parse::<u64>().ok())
        .unwrap_or(0);
    let last_slot = Arc::new(AtomicU64::new(initial_slot));
    let output = Arc::new(Mutex::new(Output {
        dir: args.out.clone(),
        files: BTreeMap::new(),
    }));
    let pool = descriptors()?;
    let deadline = tokio::time::Instant::now()
        + Duration::from_secs(if args.seconds == 0 {
            315_360_000
        } else {
            args.seconds
        });
    let mut use_from_slot = true;
    let mut attempt = 0u32;
    let mut watcher = None;
    let mut total = 0u64;
    'record: loop {
        let previous = last_slot.load(Ordering::Relaxed);
        let from = if use_from_slot && previous > 0 {
            Some(previous.saturating_sub(64))
        } else {
            None
        };
        let connection = async {
            let mut client = GeyserGrpcClient::build_from_shared(args.endpoint.clone())?
                .x_token(Some(x_token.clone()))
                .map_err(|_| anyhow::anyhow!("invalid x-token metadata"))?
                .tls_config(ClientTlsConfig::new().with_native_roots())?
                .connect_timeout(Duration::from_secs(20))
                .max_decoding_message_size(256 * 1024 * 1024)
                .connect()
                .await?;
            let (mut sink, stream) = client.subscribe().await?;
            sink.send(subscription(from)).await?;
            Ok::<_, anyhow::Error>((sink, stream))
        };
        let connected = tokio::select! {r=connection=>r,_=tokio::time::sleep_until(deadline)=>break 'record,_=tokio::signal::ctrl_c()=>break 'record};
        let started = Instant::now();
        match connected {
            Ok((mut sink, mut stream)) => {
                lock_output(&output)?.log("subscribed",json!({"fromSlot":from.map(|s|s.to_string()),"lastSlot":previous.to_string(),"commitment":"processed"}))?;
                if watcher.is_none() && !args.skip_snapshots {
                    let o = output.clone();
                    let rpc = args.rpc.clone();
                    let dir = args.out.clone();
                    watcher = Some(tokio::spawn(async move {
                        if let Err(e) = watch_snapshots(&dir, &rpc, &o).await
                            && let Ok(mut o) = lock_output(&o)
                        {
                            let _ =
                                o.log("snapshot_watcher_failed", json!({"message":e.to_string()}));
                        }
                    }));
                }
                let mut flush = tokio::time::interval(Duration::from_secs(1));
                let mut last_data = tokio::time::Instant::now();
                loop {
                    let update = tokio::select! {
                        u=stream.next()=>u,
                        _=tokio::time::sleep_until(last_data+Duration::from_secs(20))=>{
                            lock_output(&output)?.log("stream_stalled",json!({"afterSlot":last_slot.load(Ordering::Relaxed).to_string(),"timeout_seconds":20,"action":"reconnect with processed replay"}))?;
                            break;
                        },
                        _=flush.tick()=>{lock_output(&output)?.checkpoint(last_slot.load(Ordering::Relaxed))?;continue;},
                        _=tokio::time::sleep_until(deadline)=>break 'record,
                        _=tokio::signal::ctrl_c()=>break 'record,
                    };
                    match update {
                        Some(Ok(update)) => {
                            if matches!(update.update_oneof, Some(UpdateOneof::Ping(_))) {
                                sink.send(SubscribeRequest {
                                    ping: Some(SubscribeRequestPing { id: 1 }),
                                    ..Default::default()
                                })
                                .await?;
                                continue;
                            }
                            let name = match &update.update_oneof {
                                Some(UpdateOneof::Account(_)) => "accounts",
                                Some(UpdateOneof::Transaction(_)) => "transactions",
                                Some(UpdateOneof::BlockMeta(_)) => "blocks_meta",
                                Some(UpdateOneof::Slot(s)) => {
                                    last_slot.fetch_max(s.slot, Ordering::Relaxed);
                                    "slots"
                                }
                                _ => continue,
                            };
                            let mut v = encode_update(&update, &pool)?;
                            last_data = tokio::time::Instant::now();
                            v["recv_ms"] = json!(chrono::Utc::now().timestamp_millis());
                            lock_output(&output)?.line(name, &v)?;
                            total += 1;
                            use_from_slot = true;
                        }
                        Some(Err(e)) => {
                            let msg = scrub(e, &x_token);
                            if from.is_some() && replay_unavailable(&msg) {
                                use_from_slot = false;
                                lock_output(&output)?.log("gap_possible",json!({"message":msg,"fromSlot":from.map(|s|s.to_string()),"afterSlot":last_slot.load(Ordering::Relaxed).to_string(),"reason":"replay unavailable; resubscribing without from_slot; RPC repair required"}))?;
                            } else {
                                lock_output(&output)?
                                    .log("stream_error", json!({"message":msg}))?;
                            }
                            break;
                        }
                        None => {
                            lock_output(&output)?.log("stream_end", json!({}))?;
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                let msg = scrub(e, &x_token);
                if from.is_some() && replay_unavailable(&msg) {
                    use_from_slot = false;
                    lock_output(&output)?.log("gap_possible",json!({"message":msg,"afterSlot":last_slot.load(Ordering::Relaxed).to_string(),"reason":"replay unavailable; resubscribing without from_slot; RPC repair required"}))?;
                } else {
                    lock_output(&output)?.log(
                        "subscribe_failed",
                        json!({"message":msg,"fromSlot":from.map(|s|s.to_string())}),
                    )?;
                }
            }
        }
        lock_output(&output)?.checkpoint(last_slot.load(Ordering::Relaxed))?;
        if started.elapsed() >= Duration::from_secs(60) {
            attempt = 0;
        }
        let entropy = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64
            ^ u64::from(std::process::id())
            ^ last_slot.load(Ordering::Relaxed).rotate_left(17);
        let delay = reconnect_delay_ms(attempt, entropy);
        attempt = attempt.saturating_add(1).min(10);
        lock_output(&output)?.log("reconnecting",json!({"lastSlot":last_slot.load(Ordering::Relaxed).to_string(),"backoff_ms":delay,"jitter":true}))?;
        tokio::select! {_=tokio::time::sleep(Duration::from_millis(delay))=>{},_=tokio::time::sleep_until(deadline)=>break 'record,_=tokio::signal::ctrl_c()=>break 'record};
    }
    if let Some(w) = watcher {
        w.abort();
        let _ = w.await;
    }
    lock_output(&output)?.checkpoint(last_slot.load(Ordering::Relaxed))?;
    lock_output(&output)?.log(
        "stopped",
        json!({"lastSlot":last_slot.load(Ordering::Relaxed).to_string(),"records":total}),
    )?;
    drop(lock);
    Ok(())
}

async fn rpc(client: &reqwest::Client, url: &str, method: &str, params: Value) -> Result<Value> {
    let mut last = String::new();
    for attempt in 0..6 {
        let result = async {
            let response = client
                .post(url)
                .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
                .send()
                .await?;
            ensure!(
                response.status().is_success(),
                "HTTP {}",
                response.status().as_u16()
            );
            let v: Value = response.json().await?;
            ensure!(v["error"].is_null(), "RPC {}", v["error"]);
            v.get("result").cloned().context("RPC result missing")
        }
        .await;
        match result {
            Ok(v) => return Ok(v),
            Err(e) => last = e.to_string(),
        }
        tokio::time::sleep(Duration::from_secs((2u64.pow(attempt + 1)).min(30))).await;
    }
    anyhow::bail!("{method}: {last}")
}
async fn take_snapshot(
    dir: &Path,
    url: &str,
    client: &reqwest::Client,
    label: &str,
    output: &Arc<Mutex<Output>>,
) -> Result<()> {
    for (role, staker) in [
        ("max_yield", rewards_core::MAX_YIELD),
        ("exit", rewards_core::EXIT),
    ] {
        let v=rpc(client,url,"getProgramAccounts",json!([rewards_core::STAKE,{"encoding":"base64","commitment":"confirmed","withContext":true,"filters":[{"memcmp":{"offset":12,"bytes":staker}}]}])).await?;
        let slot = v["context"]["slot"].as_u64().context("snapshot context")?;
        let accounts=v["value"].as_array().context("snapshot accounts")?.iter().map(|a|Ok(json!({"pubkey":rewards_core::model::text(&a["pubkey"])?,"lamports":rewards_core::model::number(&a["account"]["lamports"])?.to_string(),"data_b64":rewards_core::model::text(&a["account"]["data"][0])?}))).collect::<Result<Vec<_>>>()?;
        let file = dir
            .join("snapshots")
            .join(format!("{label}-{role}-{slot}.json"));
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&file)?;
        serde_json::to_writer(
            &mut f,
            &json!({"label":label,"staker":staker,"slot":slot,"accounts":accounts}),
        )?;
        f.sync_all()?;
        lock_output(output)?.log(
            "snapshot",
            json!({"label":label,"staker":role,"slot":slot,"accounts":accounts.len(),"file":file}),
        )?;
        tokio::time::sleep(Duration::from_millis(600)).await;
    }
    Ok(())
}
async fn watch_snapshots(dir: &Path, url: &str, output: &Arc<Mutex<Output>>) -> Result<()> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(40))
        .build()?;
    let mut taken = BTreeSet::<String>::new();
    // Only skip labels with BOTH authority files; a partial pair is not a completed checkpoint.
    let files = fs::read_dir(dir.join("snapshots"))?
        .map(|e| e.map(|e| e.file_name().to_string_lossy().into_owned()))
        .collect::<std::io::Result<Vec<_>>>()?;
    for file in &files {
        if let Some((label, _)) = file.split_once("-max_yield-")
            && files
                .iter()
                .any(|f| f.starts_with(&format!("{label}-exit-")))
        {
            taken.insert(label.into());
        }
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    if !taken.contains("initial") {
        take_snapshot(dir, url, &client, "initial", output).await?;
        taken.insert("initial".into());
    }
    loop {
        let e = rpc(
            &client,
            url,
            "getEpochInfo",
            json!([{"commitment":"confirmed"}]),
        )
        .await?;
        let epoch = e["epoch"].as_u64().context("epoch")?;
        let index = e["slotIndex"].as_u64().context("epoch index")?;
        let length = e["slotsInEpoch"].as_u64().context("epoch length")?;
        lock_output(output)?.log("epoch",json!({"epoch":epoch,"slotIndex":index,"slotsLeft":length-index,"absoluteSlot":e["absoluteSlot"]}))?;
        let label = if length - index < 2800 {
            Some(format!("epoch{epoch}-pre_end"))
        } else if index > 3400 && index < 20000 {
            Some(format!("epoch{epoch}-post_start"))
        } else {
            None
        };
        if let Some(label) = label
            && !taken.contains(&label)
        {
            match take_snapshot(dir, url, &client, &label, output).await {
                Ok(()) => {
                    taken.insert(label);
                }
                Err(e) => lock_output(output)?.log(
                    "snapshot_failed",
                    json!({"label":label,"message":e.to_string()}),
                )?,
            }
        }
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}
