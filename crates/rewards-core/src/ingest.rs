//! Append-only raw import. Commit byte cursors only after complete JSONL records.
//! Raw fork evidence stays available; all consumers use canonical views.
use crate::{
    decode,
    model::{Account, Transaction, number, text},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufRead, BufReader, Seek, SeekFrom},
    path::Path,
};

pub fn open(path: impl AsRef<Path>) -> Result<Connection> {
    let c = Connection::open(path)?;
    c.execute_batch(include_str!("schema.sql"))?;
    Ok(c)
}
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Manifest {
    pub files: BTreeMap<String, u64>,
    #[serde(default)]
    pub raw_prefix_hashes: BTreeMap<String, String>,
    pub snapshots: BTreeMap<String, String>,
    #[serde(default)]
    pub backfills: BTreeMap<String, String>,
    #[serde(default)]
    pub enrichments: BTreeMap<String, String>,
}
#[derive(Debug, Default, Serialize)]
pub struct ImportStats {
    pub inserted: BTreeMap<String, usize>,
    pub complete_bytes: BTreeMap<String, u64>,
    pub snapshots: usize,
}
pub fn freeze(capture: &Path) -> Result<Manifest> {
    let mut m = Manifest::default();
    for name in ["slots", "blocks_meta", "transactions", "accounts", "log"] {
        let p = capture.join(format!("{name}.jsonl"));
        if p.exists() {
            m.files.insert(name.into(), fs::metadata(p)?.len());
        }
    }
    for e in fs::read_dir(capture.join("snapshots"))? {
        let e = e?;
        if e.path().extension().and_then(|s| s.to_str()) == Some("json") {
            let b = fs::read(e.path())?;
            // Recorder writes snapshots synchronously; refuse partial files.
            serde_json::from_slice::<Value>(&b)
                .context("snapshot is incomplete; retry after recorder finishes writing")?;
            m.snapshots
                .insert(e.file_name().to_string_lossy().into_owned(), crate::hash(b));
        }
    }
    let backfills = capture.join("backfills");
    if backfills.exists() {
        for entry in fs::read_dir(backfills)? {
            let entry = entry?;
            if !entry.path().is_dir() {
                continue;
            }
            let dir = entry.path();
            let label = entry.file_name().to_string_lossy().into_owned();
            let manifest = dir.join("manifest.json");
            if !manifest.exists() {
                continue;
            }
            let raw = fs::read(&manifest)?;
            serde_json::from_slice::<Value>(&raw)?;
            m.backfills
                .insert(format!("backfills/{label}/manifest.json"), crate::hash(raw));
            for kind in ["blocks_meta", "transactions", "slots"] {
                let path = dir.join(format!("{kind}.jsonl"));
                if path.exists() {
                    m.files.insert(
                        format!("backfills/{label}/{kind}"),
                        fs::metadata(path)?.len(),
                    );
                }
            }
        }
    }
    let enrichments = capture.join("enrichment");
    if enrichments.exists() {
        for e in fs::read_dir(enrichments)? {
            let e = e?;
            if e.path().extension().and_then(|s| s.to_str()) == Some("json") {
                let bytes = fs::read(e.path())?;
                serde_json::from_slice::<Value>(&bytes)?;
                m.enrichments.insert(
                    format!("enrichment/{}", e.file_name().to_string_lossy()),
                    crate::hash(bytes),
                );
            }
        }
    }
    for (name, limit) in &m.files {
        m.raw_prefix_hashes.insert(
            name.clone(),
            prefix_hash(&capture.join(format!("{name}.jsonl")), *limit)?,
        );
    }
    Ok(m)
}
fn prefix_hash(path: &Path, limit: u64) -> Result<String> {
    use sha2::{Digest, Sha256};
    use std::io::Read;
    let mut f = File::open(path)?.take(limit);
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 65536];
    loop {
        let n = f.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}
pub fn import(c: &mut Connection, capture: &Path, manifest: &Manifest) -> Result<ImportStats> {
    let tx = c.transaction()?;
    let mut stats = ImportStats::default();
    for (name, limit) in &manifest.files {
        let offset: u64 = tx.query_row(
            "SELECT COALESCE((SELECT offset FROM import_cursors WHERE name=?1),0)",
            [name],
            |r| r.get(0),
        )?;
        ensure!(
            offset <= *limit,
            "frozen manifest predates database cursor for {name}; use a fresh DB"
        );
        let path = capture.join(format!("{name}.jsonl"));
        ensure!(
            fs::metadata(&path)?.len() >= *limit,
            "capture truncated: {name}"
        );
        if let Some(expected) = manifest.raw_prefix_hashes.get(name) {
            ensure!(
                prefix_hash(&path, *limit)? == *expected,
                "frozen raw prefix changed: {name}"
            );
        }
        let mut f = BufReader::new(File::open(path)?);
        f.seek(SeekFrom::Start(offset))?;
        let mut position = offset;
        let mut inserted = 0;
        let mut line = String::new();
        while position < *limit {
            line.clear();
            let n = f.read_line(&mut line)? as u64;
            if n == 0 || position + n > *limit || !line.ends_with('\n') {
                break;
            }
            let v: Value = serde_json::from_str(&line)
                .with_context(|| format!("{name} at byte {position}"))?;
            let raw = line.trim_end();
            inserted += match name.rsplit('/').next().unwrap_or(name) {
                "accounts" => {
                    let a =
                        Account::stream(&v).with_context(|| format!("account at {position}"))?;
                    let fingerprint = crate::hash(serde_json::to_vec(&v["account"])?);
                    tx.execute("INSERT OR IGNORE INTO raw_conflicts SELECT 'account',?1,?2 WHERE EXISTS(SELECT 1 FROM raw_accounts WHERE pubkey=?1 AND slot=?3 AND write_version=?4 AND hash<>?2)",params![a.pubkey,fingerprint,a.slot,a.write_version])?;
                    tx.execute(
                        "INSERT OR IGNORE INTO raw_accounts VALUES (?1,?2,?3,?4,?5,?6)",
                        params![
                            a.pubkey,
                            a.slot,
                            a.write_version,
                            a.signature,
                            raw,
                            fingerprint
                        ],
                    )?
                }
                "transactions" => {
                    let t = Transaction::parse(&v)
                        .with_context(|| format!("transaction at {position}"))?;
                    // Point lookups preserve confirmed_slots semantics without enumerating the entire
                    // stream slot set separately for every transaction.
                    tx.execute("INSERT OR IGNORE INTO raw_conflicts SELECT 'transaction',?1,?2 WHERE EXISTS(SELECT 1 FROM raw_transactions t WHERE signature=?1 AND slot<>?3 AND EXISTS(SELECT 1 FROM raw_slots s WHERE s.slot=t.slot AND s.status IN (1,2)) AND NOT EXISTS(SELECT 1 FROM raw_slots d WHERE d.slot=t.slot AND d.status=6)) AND EXISTS(SELECT 1 FROM raw_slots s WHERE s.slot=?3 AND s.status IN (1,2)) AND NOT EXISTS(SELECT 1 FROM raw_slots d WHERE d.slot=?3 AND d.status=6)",params![t.signature,format!("signature observed at incompatible confirmed slots, including {}",t.slot),t.slot])?;
                    tx.execute("INSERT INTO raw_transactions VALUES (?1,?2,?3,?4) ON CONFLICT(signature) DO UPDATE SET slot=excluded.slot,tx_index=excluded.tx_index,raw=excluded.raw WHERE NOT(EXISTS(SELECT 1 FROM raw_slots s WHERE s.slot=raw_transactions.slot AND s.status IN (1,2)) AND NOT EXISTS(SELECT 1 FROM raw_slots d WHERE d.slot=raw_transactions.slot AND d.status=6)) AND EXISTS(SELECT 1 FROM raw_slots s WHERE s.slot=excluded.slot AND s.status IN (1,2)) AND NOT EXISTS(SELECT 1 FROM raw_slots d WHERE d.slot=excluded.slot AND d.status=6)", params![t.signature,t.slot,t.index,raw])?
                }
                "blocks_meta" => {
                    let b = &v["blockMeta"];
                    let slot = number(&b["slot"])?;
                    tx.execute("INSERT OR IGNORE INTO raw_conflicts SELECT 'block',?1,?2 WHERE EXISTS(SELECT 1 FROM raw_blocks WHERE slot=?1 AND blockhash<>?2)",params![slot,text(&b["blockhash"]) ?])?;
                    tx.execute(
                        "INSERT OR IGNORE INTO raw_blocks VALUES (?1,?2,?3,?4,?5)",
                        params![
                            slot,
                            text(&b["blockhash"])?,
                            number(&b["parentSlot"])?,
                            number(&b["blockHeight"]["blockHeight"])?,
                            raw
                        ],
                    )?
                }
                "slots" => {
                    let s = &v["slot"];
                    tx.execute(
                        "INSERT OR IGNORE INTO raw_slots VALUES (?1,?2,?3)",
                        params![number(&s["slot"])?, number(&s["status"])?, raw],
                    )?
                }
                "log" => tx.execute(
                    "INSERT OR IGNORE INTO raw_log VALUES (?1,?2)",
                    params![crate::hash(raw), raw],
                )?,
                _ => anyhow::bail!("unsupported raw file {name}"),
            };
            position += n;
        }
        tx.execute("INSERT INTO import_cursors VALUES (?1,?2) ON CONFLICT(name) DO UPDATE SET offset=excluded.offset", params![name,position])?;
        stats.inserted.insert(name.clone(), inserted);
        stats.complete_bytes.insert(name.clone(), position);
    }
    for (path, hash) in &manifest.backfills {
        let bytes = fs::read(capture.join(path))?;
        ensure!(
            crate::hash(&bytes) == *hash,
            "backfill manifest changed; finish backfill before freezing a rebuild: {path}"
        );
        let v: Value = serde_json::from_slice(&bytes)?;
        tx.execute(
            "INSERT OR REPLACE INTO backfill_runs VALUES (?1,?2,?3)",
            params![path, hash, serde_json::to_string(&v)?],
        )?;
    }
    for (name, expected) in &manifest.snapshots {
        let raw = fs::read(capture.join("snapshots").join(name))?;
        ensure!(crate::hash(&raw) == *expected, "snapshot changed: {name}");
        let v: Value = serde_json::from_slice(&raw)?;
        let label = text(&v["label"])?;
        let staker = text(&v["staker"])?;
        let slot = number(&v["slot"])?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM snapshots WHERE name=?1)",
            [name],
            |r| r.get(0),
        )?;
        if exists {
            continue;
        }
        tx.execute(
            "INSERT INTO snapshots VALUES (?1,?2,?3,?4,?5)",
            params![name, label, staker, slot, expected],
        )?;
        let mut stmt =
            tx.prepare_cached("INSERT INTO snapshot_accounts VALUES (?1,?2,?3,?4,?5)")?;
        for row in crate::model::array(&v["accounts"])? {
            let a = Account::snapshot(row, slot)?;
            ensure!(
                a.state.staker == staker,
                "snapshot filter disagrees with decoded authority"
            );
            // Validate all keys rather than accidentally treating base64 as base58.
            ensure!(
                bs58::decode(&a.pubkey).into_vec()?.len() == 32,
                "invalid snapshot pubkey"
            );
            stmt.execute(params![
                name,
                a.pubkey,
                a.lamports.to_string(),
                a.data_b64,
                serde_json::to_string(&a.state)?
            ])?;
        }
        stats.snapshots += 1;
    }
    for (path, expected) in &manifest.enrichments {
        let bytes = fs::read(capture.join(path))?;
        ensure!(
            crate::hash(&bytes) == *expected,
            "enrichment changed: {path}"
        );
        let v: Value = serde_json::from_slice(&bytes)?;
        if v["method"] == "getVoteAccounts" {
            let epoch = number(&v["earned_epoch"])?;
            for group in ["current", "delinquent"] {
                for vote in crate::model::array(&v["result"][group])? {
                    for credits in crate::model::array(&vote["epochCredits"])? {
                        if number(&credits[0])? == epoch {
                            tx.execute(
                                "INSERT OR REPLACE INTO epoch_vote_credits VALUES (?1,?2,?3,?4,?5)",
                                params![
                                    text(&vote["votePubkey"])?,
                                    epoch,
                                    number(&credits[1])?.to_string(),
                                    number(&credits[2])?.to_string(),
                                    expected
                                ],
                            )?;
                        }
                    }
                }
            }
        }
    }
    tx.execute(
        "INSERT OR REPLACE INTO metadata VALUES ('manifest',?1)",
        [serde_json::to_string(manifest)?],
    )?;
    tx.commit()?;
    Ok(stats)
}

pub fn raw_values(c: &Connection, table: &str, order: &str) -> Result<Vec<Value>> {
    // Only internal callers supply identifiers, never CLI input.
    let mut s = c.prepare(&format!("SELECT raw FROM {table} ORDER BY {order}"))?;
    s.query_map([], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}

pub fn raw_window(
    c: &Connection,
    table: &str,
    order: &str,
    start: u64,
    end: u64,
) -> Result<Vec<Value>> {
    let mut s = c.prepare(&format!(
        "SELECT raw FROM {table} WHERE slot>?1 AND slot<=?2 ORDER BY {order}"
    ))?;
    s.query_map(params![start, end], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}

/// Keep block reward JSON bounded to one block, even across the full partition distribution.
pub fn visit_window(
    c: &Connection,
    table: &str,
    order: &str,
    start: u64,
    end: u64,
    mut f: impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    let mut s = c.prepare(&format!(
        "SELECT raw FROM {table} WHERE slot>?1 AND slot<=?2 ORDER BY {order}"
    ))?;
    for row in s.query_map(params![start, end], |r| r.get::<_, String>(0))? {
        f(serde_json::from_str(&row?)?)?;
    }
    Ok(())
}

pub fn native_keys(c: &Connection) -> Result<std::collections::BTreeSet<String>> {
    let mut q = c.prepare(
        "SELECT DISTINCT pubkey FROM snapshot_accounts UNION SELECT pubkey FROM canonical_accounts",
    )?;
    Ok(q.query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn snapshot(
    c: &Connection,
    label: &str,
) -> Result<(BTreeMap<String, Account>, BTreeMap<String, u64>)> {
    let mut q = c.prepare("SELECT s.staker,s.slot,a.pubkey,a.lamports,a.data_b64,a.decoded FROM snapshots s JOIN snapshot_accounts a ON s.name=a.snapshot WHERE s.label=?1 ORDER BY a.pubkey")?;
    let mut accounts = BTreeMap::new();
    let mut cuts = BTreeMap::new();
    for row in q.query_map([label], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, u64>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, String>(4)?,
            r.get::<_, String>(5)?,
        ))
    })? {
        let (staker, slot, pubkey, lamports, data_b64, decoded) = row?;
        ensure!(
            !accounts.contains_key(&pubkey),
            "duplicate account across asynchronous snapshot parts: {pubkey}"
        );
        if let Some(previous) = cuts.insert(staker, slot) {
            ensure!(previous == slot, "ambiguous snapshot label {label}");
        }
        accounts.insert(
            pubkey.clone(),
            Account {
                pubkey,
                slot,
                lamports: lamports.parse()?,
                data_b64,
                state: serde_json::from_str(&decoded)?,
                signature: None,
                write_version: 0,
            },
        );
    }
    // Empty authority snapshots are valid and must still define a cut.
    let mut q = c.prepare("SELECT staker,slot FROM snapshots WHERE label=?1")?;
    for row in q.query_map([label], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?))
    })? {
        let (s, cut) = row?;
        if let Some(old) = cuts.insert(s, cut) {
            ensure!(old == cut, "ambiguous snapshot label");
        }
    }
    ensure!(
        cuts.len() == 2 && cuts.contains_key(crate::MAX_YIELD) && cuts.contains_key(crate::EXIT),
        "label {label} requires both staker snapshots"
    );
    Ok((accounts, cuts))
}

pub type RuntimeReward = (u64, String, String, i128, u64);

pub fn staking_rewards(c: &Connection, start: u64, end: u64) -> Result<Vec<RuntimeReward>> {
    let mut out = Vec::new();
    let keys = native_keys(c)?;
    visit_window(c, "canonical_blocks", "slot,blockhash", start, end, |v| {
        let b = &v["blockMeta"];
        let slot = number(&b["slot"])?;
        if slot <= start || slot > end {
            return Ok(());
        }
        for r in crate::model::array(&b["rewards"]["rewards"])? {
            if number(&r["rewardType"])? == 3 && keys.contains(text(&r["pubkey"])?) {
                out.push((
                    slot,
                    text(&b["blockhash"])?.into(),
                    text(&r["pubkey"])?.into(),
                    crate::model::signed(&r["lamports"])?,
                    number(&r["postBalance"])?,
                ));
            }
        }
        Ok(())
    })?;
    Ok(out)
}

pub fn validate_reward_type_mapping() -> [(u32, &'static str); 7] {
    [
        (0, "unspecified"),
        (1, "fee"),
        (2, "rent"),
        (3, "staking"),
        (4, "voting"),
        (5, "deactivated_stake"),
        (6, "vat_debit"),
    ]
}

pub fn base64_key(key: &str) -> Result<String> {
    use base64::Engine;
    Ok(base64::engine::general_purpose::STANDARD.encode(bs58::decode(key).into_vec()?))
}

pub fn decode_snapshot_data(data: &str) -> Result<decode::StakeState> {
    decode::stake_state(&decode::bytes(data)?)
}

/// Indexed canonical point reads avoid materializing confirmed_slots for each receipt.
pub fn canonical_transaction(c: &Connection, signature: &str) -> Result<Value> {
    let raw:String=c.prepare_cached("SELECT t.raw FROM raw_transactions t WHERE t.signature=?1 AND EXISTS(SELECT 1 FROM raw_slots s WHERE s.slot=t.slot AND s.status IN (1,2)) AND NOT EXISTS(SELECT 1 FROM raw_slots d WHERE d.slot=t.slot AND d.status=6)")?.query_row([signature],|r|r.get(0))?;
    Ok(serde_json::from_str(&raw)?)
}
pub fn canonical_block(c: &Connection, slot: u64) -> Result<Value> {
    let raw:String=c.prepare_cached("SELECT b.raw FROM raw_blocks b WHERE b.slot=?1 AND EXISTS(SELECT 1 FROM raw_slots s WHERE s.slot=b.slot AND s.status IN (1,2)) AND NOT EXISTS(SELECT 1 FROM raw_slots d WHERE d.slot=b.slot AND d.status=6)")?.query_row([slot],|r|r.get(0))?;
    Ok(serde_json::from_str(&raw)?)
}
