//! Receipt-basis comparison with the production Portfolio ledger. Never supplies ledger entries.
use crate::backtest;
use anyhow::{Context, Result, ensure};
use reqwest::blocking::Client;
use rewards_core::{
    ledger::Proof,
    model::{array, number, text},
    report,
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    thread,
    time::{Duration, Instant},
};

const ENDPOINT: &str = "https://staking-ledger.marinade.finance/graphql";
const QUERY: &str = "query LedgerReport($withdraw: String!, $stake: [String!], $timeFrom: Int, $timeTo: Int, $interval: Interval!) { report(withdraw: $withdraw, stake: $stake, timeFrom: $timeFrom, timeTo: $timeTo) { status { status toSlot toBlockTime } buckets(interval: $interval) { bucketStart from { slot blockTime } to { slot blockTime } byKind { kind source lamports } } } }";
const CATEGORIES: [&str; 6] = [
    "INFLATION_REWARD/protocol",
    "MEV_REWARD/jito_tip_router",
    "MARINADE_SETTLEMENT/marinade_validator_bonds",
    "DEPOSIT/system_program",
    "WITHDRAW/stake_program",
    "DEPOSIT/stake_program",
];
struct Api {
    client: Client,
    last: Option<Instant>,
}
impl Api {
    fn query(&mut self, root: &Path, variables: &Value) -> Result<Value> {
        ensure!(
            bs58::decode(text(&variables["withdraw"])?)
                .into_vec()?
                .len()
                == 32,
            "withdrawer must decode to 32 bytes before contacting the API"
        );
        let key = rewards_core::hash_json(&(QUERY, variables))?;
        let path = root.join(format!("{key}.json"));
        if path.exists() {
            return backtest::read(path);
        }
        let mut error = String::new();
        for attempt in 0..5 {
            if let Some(last) = self.last {
                thread::sleep(Duration::from_millis(350).saturating_sub(last.elapsed()));
            }
            self.last = Some(Instant::now());
            let result = (|| -> Result<Value> {
                let response = self
                    .client
                    .post(ENDPOINT)
                    .header("Origin", "https://app.marinade.finance")
                    .json(&json!({"query":QUERY,"variables":variables}))
                    .send()?;
                let status = response.status();
                let retry_after = response
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok());
                if status.as_u16() == 429 {
                    thread::sleep(Duration::from_secs(retry_after.unwrap_or(10).min(60)));
                }
                ensure!(status.is_success(), "staking-ledger HTTP {status}");
                let raw: Value = response.json()?;
                ensure!(
                    raw["errors"].is_null(),
                    "staking-ledger GraphQL errors: {}",
                    raw["errors"]
                );
                let report = &raw["data"]["report"];
                ensure!(report.is_object(), "staking-ledger report missing");
                let record = json!({"endpoint":ENDPOINT,"query":QUERY,"variables":variables,"response":raw,"fetched_at":chrono::Utc::now().to_rfc3339(),"minimum_request_interval_ms":350});
                // Only READY responses become successful resumable cache hits.
                ensure!(
                    report["status"]["status"] == "READY",
                    "staking-ledger not ready: {}",
                    report["status"]
                );
                backtest::atomic(&path, &record)?;
                Ok(record)
            })();
            match result {
                Ok(v) => return Ok(v),
                Err(e) => {
                    error = e.to_string();
                    if attempt < 4 {
                        thread::sleep(Duration::from_secs(2u64.pow(attempt + 1).min(30)));
                    }
                }
            }
        }
        anyhow::bail!("{error}")
    }
}
fn block_time(c: &Connection, slot: u64) -> Result<u64> {
    let v = rewards_core::ingest::canonical_block(c, slot)
        .with_context(|| format!("missing block time at slot {slot}"))?;
    number(&v["blockMeta"]["blockTime"]["timestamp"])
}
fn api_totals(record: &Value, epoch: u64) -> Result<BTreeMap<String, i128>> {
    let mut totals = BTreeMap::new();
    for b in array(&record["response"]["data"]["report"]["buckets"])? {
        if number(&b["bucketStart"])? != epoch {
            continue;
        }
        for row in array(&b["byKind"])? {
            *totals
                .entry(format!("{}/{}", text(&row["kind"])?, text(&row["source"])?))
                .or_default() += text(&row["lamports"])?.parse::<i128>()?;
        }
    }
    Ok(totals)
}
pub fn run(
    c: &Connection,
    p: &Proof,
    earned: u64,
    stage: &str,
    perimeter_control: Option<&str>,
) -> Result<Value> {
    ensure!(
        ["all", "fetch", "analyze"].contains(&stage),
        "unknown ledger-compare stage"
    );
    let epoch = earned + 1;
    let start = epoch * rewards_core::MAINNET_SLOTS_PER_EPOCH;
    ensure!(
        p.start_slot <= start && p.end_slot >= start,
        "comparison needs a window including receipt epoch start"
    );
    let root = Path::new("data/verifiers/staking-ledger");
    fs::create_dir_all(root)?;
    let first_slot: u64 = c.query_row(
        "SELECT MIN(slot) FROM canonical_blocks WHERE slot>=?1 AND slot<=?2",
        rusqlite::params![start, p.end_slot],
        |r| r.get(0),
    )?;
    let from = block_time(c, first_slot)?;
    let to = block_time(c, p.end_slot)?;
    let mut api = Api {
        client: Client::builder()
            .user_agent("marinade-rewards-prototype/0.3")
            .timeout(Duration::from_secs(45))
            .build()?,
        last: None,
    };
    let mut stakes = vec![rewards_core::MAX_YIELD, rewards_core::EXIT];
    stakes.sort();
    let mut own = BTreeMap::<String, BTreeMap<String, i128>>::new();
    let mut near = BTreeSet::new();
    let mut times = BTreeMap::new();
    let mut slot_time = |slot| -> Result<u64> {
        if let Some(t) = times.get(&slot) {
            return Ok(*t);
        }
        let t = block_time(c, slot)?;
        times.insert(slot, t);
        Ok(t)
    };
    for r in &p.receipts {
        if r.received_slot < start || r.received_slot > p.end_slot {
            continue;
        }
        let category = match r.rail.as_str() {
            "inflation" => CATEGORIES[0],
            "jito_mev" => CATEGORIES[1],
            "bonds_settlement" => CATEGORIES[2],
            _ => continue,
        };
        *own.entry(r.user.clone())
            .or_default()
            .entry(category.into())
            .or_default() += r.lamports.parse::<i128>()?;
        if slot_time(r.received_slot)?.abs_diff(to) <= 3 {
            near.insert(r.user.clone());
        }
    }
    for f in &p.flows {
        if f.slot < start || f.slot > p.end_slot {
            continue;
        }
        if slot_time(f.slot)?.abs_diff(to) <= 3 {
            near.insert(f.user.clone());
        }
        let category = match f.kind.as_str() {
            "deposit_in" | "sponsor_in" => CATEGORIES[3],
            "withdrawal_out" | "ownership_out" | "product_out" => CATEGORIES[4],
            "ownership_in" | "product_in" => CATEGORIES[5],
            // Same-withdrawer sibling movements cross only our audited account subset,
            // not Marinade management or ownership; omit them from API capital.
            "perimeter_in" | "perimeter_out" => continue,
            _ => continue,
        };
        *own.entry(f.user.clone())
            .or_default()
            .entry(category.into())
            .or_default() += f.lamports.parse::<i128>()?;
    }
    let mut q=c.prepare("SELECT DISTINCT json_extract(a.decoded,'$.withdrawer') FROM snapshot_accounts a JOIN snapshots s ON s.name=a.snapshot WHERE s.staker=?1 AND s.label IN (?2,?3)")?;
    let exit_users = q
        .query_map(
            rusqlite::params![rewards_core::EXIT, p.start_label, p.end_label],
            |r| r.get::<_, String>(0),
        )?
        .collect::<rusqlite::Result<BTreeSet<_>>>()?;
    if let Some(control) = perimeter_control {
        ensure!(
            p.users.iter().any(|u| u.user == control),
            "perimeter control user not in window"
        );
    }
    let control = perimeter_control
        .map(str::to_owned)
        .or_else(|| exit_users.iter().next().cloned());
    let mut perimeter_checks = Vec::new();
    let mut records = Vec::new();
    let mut mismatches = Vec::new();
    let mut errors = Vec::new();
    let mut kind_mismatches = Vec::new();
    for (i, user) in p.users.iter().enumerate() {
        let variables = json!({"withdraw":user.user,"stake":stakes,"timeFrom":from,"timeTo":to+1,"interval":"EPOCH"});
        let cache_key = rewards_core::hash_json(&(QUERY, &variables))?;
        let cache_path = root.join(format!("{cache_key}.json"));
        if stage == "analyze" && !cache_path.exists() {
            errors.push(json!({"user":user.user,"reason":"uncached API response"}));
            continue;
        }
        let result = match api.query(root, &variables) {
            Ok(r) => r,
            Err(e) => {
                errors.push(json!({"user":user.user,"reason":e.to_string()}));
                continue;
            }
        };
        if stage == "fetch" {
            if i % 100 == 0 {
                eprintln!("staking-ledger: {}/{} cached", i + 1, p.users.len());
            }
            continue;
        }
        let actual = api_totals(&result, epoch)?;
        let ours = own.get(&user.user).cloned().unwrap_or_default();
        let status = &result["response"]["data"]["report"]["status"];
        let watermark_ok = number(&status["toSlot"])? >= p.end_slot;
        let boundary = near.contains(&user.user)
            || array(&result["response"]["data"]["report"]["buckets"])?
                .iter()
                .any(|b| {
                    number(&b["bucketStart"]).ok() == Some(epoch)
                        && number(&b["to"]["slot"]).is_ok_and(|s| s > p.end_slot)
                });
        let has_mismatch = CATEGORIES
            .iter()
            .any(|k| ours.get(*k).unwrap_or(&0) != actual.get(*k).unwrap_or(&0));
        let secondary = if (has_mismatch && exit_users.contains(&user.user))
            || control.as_deref() == Some(&user.user)
        {
            let mut v = variables.clone();
            v["stake"] = json!([rewards_core::MAX_YIELD]);
            let key = rewards_core::hash_json(&(QUERY, &v))?;
            if stage == "analyze" && !root.join(format!("{key}.json")).exists() {
                None
            } else {
                match api.query(root, &v) {
                    Ok(r) => Some(api_totals(&r, epoch)?),
                    Err(e) => {
                        errors.push(json!({"user":user.user,"perimeter":"max_yield","reason":e.to_string()}));
                        None
                    }
                }
            }
        } else {
            None
        };
        if let Some(secondary) = &secondary {
            let matches = |totals: &BTreeMap<String, i128>| {
                ours.keys()
                    .chain(totals.keys())
                    .all(|key| ours.get(key).unwrap_or(&0) == totals.get(key).unwrap_or(&0))
            };
            let both_matches = matches(&actual);
            let max_matches = matches(secondary);
            perimeter_checks.push(json!({"user":user.user,"max_yield_plus_exit_matches":both_matches,"max_yield_only_matches":max_matches,"which_perimeter_matches":match (both_matches,max_matches){(true,true)=>"both",(true,false)=>"max_yield_plus_exit",(false,true)=>"max_yield_only",(false,false)=>"neither; inspect timing/classification/coverage"}}));
        }
        let our_kinds = by_kind(&ours);
        let api_kinds = by_kind(&actual);
        let kinds: BTreeSet<_> = CATEGORIES
            .iter()
            .map(|c| c.split('/').next().unwrap_or(c).to_string())
            .chain(our_kinds.keys().cloned())
            .chain(api_kinds.keys().cloned())
            .collect();
        let mut kind_comparisons = BTreeMap::new();
        for kind in kinds {
            let a = *our_kinds.get(&kind).unwrap_or(&0);
            let b = *api_kinds.get(&kind).unwrap_or(&0);
            let row = json!({"ours_lamports":a.to_string(),"marinade_lamports":b.to_string(),"difference_lamports":(a-b).to_string(),"numeric_match":a==b,"exact_away_from_cut":a==b&&watermark_ok&&!boundary});
            if a != b {
                kind_mismatches.push(json!({"user":user.user,"category":kind,"comparison":row,"diagnosis":if boundary{"timing cut"}else if !watermark_ok{"API watermark before cut"}else{"unresolved capture/classification difference; see source rows and user pending reasons"}}));
            }
            kind_comparisons.insert(kind, row);
        }
        let mut comparisons = BTreeMap::new();
        let categories: BTreeSet<_> = CATEGORIES
            .iter()
            .map(|s| s.to_string())
            .chain(actual.keys().cloned())
            .chain(ours.keys().cloned())
            .collect();
        for kind in categories {
            let a = *ours.get(&kind).unwrap_or(&0);
            let b = *actual.get(&kind).unwrap_or(&0);
            let equal = a == b;
            let diagnosis = if !watermark_ok {
                "API ingestion watermark precedes closing slot"
            } else if boundary {
                "timing cut: event within three seconds or API bucket extends beyond closing slot"
            } else if !equal
                && secondary
                    .as_ref()
                    .is_some_and(|m| *m.get(&kind).unwrap_or(&0) == a)
            {
                "perimeter difference: max-yield-only API matches"
            } else if !equal
                && our_kinds
                    .get(kind.split('/').next().unwrap_or(&kind))
                    .unwrap_or(&0)
                    == api_kinds
                        .get(kind.split('/').next().unwrap_or(&kind))
                        .unwrap_or(&0)
            {
                "classification source difference: category total matches after grouping source programs"
            } else if !equal && !user.publishable {
                "capture coverage or unsupported effects pending; inspect user reasons and category events"
            } else if !equal {
                "classification difference; inspect transaction evidence"
            } else {
                "exact integer match"
            };
            let row = json!({"ours_lamports":a.to_string(),"marinade_lamports":b.to_string(),"difference_lamports":(a-b).to_string(),"numeric_match":equal,"exact_away_from_cut":equal&&watermark_ok&&!boundary,"diagnosis":diagnosis,"max_yield_only_lamports":secondary.as_ref().map(|m|m.get(&kind).unwrap_or(&0).to_string())});
            if !equal {
                mismatches.push(json!({"user":user.user,"category":kind,"comparison":row,"window_user_reasons":user.reasons,"our_flows":p.flows.iter().filter(|f|f.user==user.user&&f.slot>=start).collect::<Vec<_>>(),"our_receipts":p.receipts.iter().filter(|r|r.user==user.user&&r.received_slot>=start).collect::<Vec<_>>(),"api_cache":cache_path}));
            }
            comparisons.insert(kind, row);
        }
        records.push(json!({"user":user.user,"comparisons":comparisons,"kind_comparisons":kind_comparisons,"api_watermark":status,"watermark_covers_close":watermark_ok,"timing_cut_flag":boundary,"api_cache":cache_path,"requested_stakers":stakes}));
        if i % 100 == 0 {
            eprintln!(
                "staking-ledger: {}/{} compared, {} mismatching categories",
                i + 1,
                p.users.len(),
                mismatches.len()
            );
        }
    }
    if stage == "fetch" {
        return Ok(json!({"status":"cached","users":p.users.len(),"errors":errors}));
    }
    let (exact, strict, totals) = finish_comparisons(&mut records, "comparisons")?;
    let (kind_exact, kind_strict, kind_totals) =
        finish_comparisons(&mut records, "kind_comparisons")?;
    let summary = json!({"status":if errors.is_empty()&&records.len()==p.users.len(){"compared"}else{"incomplete"},"window":p.window,"ledger_hash":p.ledger_hash,"receipt_epoch":epoch,"receipt_slot_range":[start,p.end_slot],"time_from_inclusive":from,"time_to_exclusive":to+1,"closing_block_time":to,"users":p.users.len(),"queried_users":records.len(),"numeric_exact_matches_by_category":exact,"exact_away_from_cut_by_category":strict,"totals":totals.into_iter().map(|(k,(a,b))|(k,json!({"ours":a.to_string(),"marinade":b.to_string()}))).collect::<BTreeMap<_,_>>(),"mismatching_categories":mismatches.len(),"mismatching_kind_rows":kind_mismatches.len(),"numeric_exact_matches_by_kind":kind_exact,"exact_away_from_cut_by_kind":kind_strict,"kind_totals":kind_totals.into_iter().map(|(k,(a,b))|(k,json!({"ours":a.to_string(),"marinade":b.to_string()}))).collect::<BTreeMap<_,_>>(),"timing_cut_users":records.iter().filter(|r|r["timing_cut_flag"]==true).count(),"errors":errors,"minimum_request_interval_ms":350,"perimeter":stakes,"perimeter_checks":perimeter_checks,"classification_examples":p.flows.iter().filter(|f|f.kind=="sponsor_in").take(5).map(|f|json!({"user":f.user,"stake_account":f.pubkey,"event":f.event,"slot":f.slot,"lamports":f.lamports,"our_kind":f.kind,"api_category":"DEPOSIT/system_program","payer":f.payer,"meaning":"Marinade-operator-funded rent reserve; capital, never earned income","evidence":f.evidence})).collect::<Vec<_>>(),"category_mapping":"receipt rails; DEPOSIT includes deposit_in+sponsor_in and ownership_in+product_in; WITHDRAW includes withdrawal_out+ownership_out+product_out; ownership/product crossings map to stake_program capital and never income; perimeter_in/perimeter_out are excluded because same-withdrawer sibling movements cross only the audited account subset, not Native management or ownership (as is internal); both grouped kinds and kind/source rows are reported","legacy_api":"native-staking v2 is frozen at epoch 773; excluded","details":format!("data/verifiers/staking-ledger/{}-comparison.json",p.window)});
    backtest::atomic(
        &root.join(format!("{}-comparison.json", p.window)),
        &json!({"summary":summary,"users":records,"mismatches":mismatches,"kind_mismatches":kind_mismatches}),
    )?;
    report::save_verifier(c, &p.window, "staking_ledger", &summary)?;
    // Only RPC block-time evidence already in the frozen capture is used; no estimate of slot time.
    Ok(summary)
}

fn by_kind(totals: &BTreeMap<String, i128>) -> BTreeMap<String, i128> {
    let mut kinds = BTreeMap::new();
    for (key, amount) in totals {
        *kinds
            .entry(key.split('/').next().unwrap_or(key).to_owned())
            .or_default() += amount;
    }
    kinds
}
type ComparisonCounts = (
    BTreeMap<String, usize>,
    BTreeMap<String, usize>,
    BTreeMap<String, (i128, i128)>,
);
/// Complete sparse source rows with observed zeros so every category uses the same denominator.
fn finish_comparisons(records: &mut [Value], field: &str) -> Result<ComparisonCounts> {
    let keys: BTreeSet<String> = records
        .iter()
        .flat_map(|r| {
            r[field]
                .as_object()
                .into_iter()
                .flat_map(|m| m.keys().cloned())
        })
        .collect();
    let mut exact = BTreeMap::new();
    let mut strict = BTreeMap::new();
    let mut totals = BTreeMap::<String, (i128, i128)>::new();
    for record in records {
        let eligible =
            record["watermark_covers_close"] == true && record["timing_cut_flag"] != true;
        let rows = record[field]
            .as_object_mut()
            .context("comparison rows object")?;
        for key in &keys {
            let row=rows.entry(key.clone()).or_insert_with(||json!({"ours_lamports":"0","marinade_lamports":"0","difference_lamports":"0","diagnosis":"zero in both scoped results"}));
            let a = text(&row["ours_lamports"])?.parse::<i128>()?;
            let b = text(&row["marinade_lamports"])?.parse::<i128>()?;
            row["numeric_match"] = json!(a == b);
            row["exact_away_from_cut"] = json!(a == b && eligible);
            if a == b {
                *exact.entry(key.clone()).or_default() += 1;
                if eligible {
                    *strict.entry(key.clone()).or_default() += 1;
                }
            }
            let t = totals.entry(key.clone()).or_default();
            t.0 += a;
            t.1 += b;
        }
    }
    Ok((exact, strict, totals))
}

/// Cache independent API responses while the frozen DB is importing. Final comparison uses Proof users.
pub fn prefetch(capture: &Path, start: &str, end: &str, earned: u64, url: &str) -> Result<Value> {
    let mut users = BTreeSet::new();
    let mut closing = 0;
    for entry in fs::read_dir(capture.join("snapshots"))? {
        let path = entry?.path();
        if path.extension().and_then(|s| s.to_str()) != Some("json") {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .context("snapshot filename")?;
        if !name.starts_with(&format!("{start}-")) && !name.starts_with(&format!("{end}-")) {
            continue;
        }
        let v = backtest::read(&path)?;
        if v["label"] != start && v["label"] != end {
            continue;
        }
        let slot = number(&v["slot"])?;
        if v["label"] == end {
            closing = closing.max(slot);
        }
        for a in array(&v["accounts"])? {
            let a = rewards_core::model::Account::snapshot(a, slot)?;
            if let Some(u) = a.user() {
                users.insert(u.to_owned());
            }
        }
    }
    ensure!(
        closing > 0 && !users.is_empty(),
        "prefetch needs both snapshot labels"
    );
    let mut rpc = crate::verify::Rpc::new(url)?;
    let first = (earned + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH;
    let blocks = rpc.call(
        "getBlocks",
        json!([first,first+32,{"commitment":"finalized"}]),
    )?;
    let first = number(
        array(&blocks)?
            .first()
            .context("receipt epoch first block")?,
    )?;
    let from = number(&rpc.call("getBlockTime", json!([first]))?)?;
    let to = number(&rpc.call("getBlockTime", json!([closing]))?)?;
    let root = Path::new("data/verifiers/staking-ledger");
    fs::create_dir_all(root)?;
    let mut api = Api {
        client: Client::builder()
            .user_agent("marinade-rewards-prototype/0.3")
            .timeout(Duration::from_secs(45))
            .build()?,
        last: None,
    };
    let mut stakes = vec![rewards_core::MAX_YIELD, rewards_core::EXIT];
    stakes.sort();
    let mut errors = Vec::new();
    for (i, user) in users.iter().enumerate() {
        let variables = json!({"withdraw":user,"stake":stakes,"timeFrom":from,"timeTo":to+1,"interval":"EPOCH"});
        if let Err(e) = api.query(root, &variables) {
            errors.push(json!({"user":user,"error":e.to_string()}));
        }
        if i % 100 == 0 {
            eprintln!(
                "staking-ledger prefetch: {}/{}; {} errors",
                i + 1,
                users.len(),
                errors.len()
            );
        }
    }
    Ok(
        json!({"prefetched_snapshot_users":users.len(),"closing_slot":closing,"time_from":from,"time_to_exclusive":to+1,"errors":errors}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sparse_categories_use_all_users_and_kind_totals_preserve_capital() {
        let mut records = vec![
            json!({"watermark_covers_close":true,"timing_cut_flag":false,"comparisons":{"DEPOSIT/system_program":{"ours_lamports":"10","marinade_lamports":"0"},"DEPOSIT/stake_program":{"ours_lamports":"0","marinade_lamports":"10"}}}),
            json!({"watermark_covers_close":true,"timing_cut_flag":false,"comparisons":{"DEPOSIT/system_program":{"ours_lamports":"0","marinade_lamports":"0"}}}),
        ];
        let (exact, strict, totals) = finish_comparisons(&mut records, "comparisons").unwrap();
        assert_eq!(exact["DEPOSIT/stake_program"], 1);
        assert_eq!(strict["DEPOSIT/stake_program"], 1);
        assert_eq!(totals["DEPOSIT/stake_program"], (0, 10));
        assert_eq!(
            by_kind(&BTreeMap::from([
                ("DEPOSIT/system_program".into(), 10),
                ("DEPOSIT/stake_program".into(), 5)
            ]))["DEPOSIT"],
            15
        );
        assert_eq!(
            records[1]["comparisons"]["DEPOSIT/stake_program"]["ours_lamports"],
            "0"
        );
    }
    #[test]
    fn compares_signed_integer_receipt_categories_only_in_requested_bucket() {
        let v = json!({"response":{"data":{"report":{"buckets":[
            {"bucketStart":1084,"byKind":[{"kind":"INFLATION_REWARD","source":"protocol","lamports":"999"}]},
            {"bucketStart":1085,"byKind":[{"kind":"INFLATION_REWARD","source":"protocol","lamports":"18446744073709551615"},{"kind":"WITHDRAW","source":"stake_program","lamports":"-55007253193875"},{"kind":"DEPOSIT","source":"system_program","lamports":"1666240"}]}
        ]}}}});
        let t = api_totals(&v, 1085).unwrap();
        assert_eq!(t[CATEGORIES[0]], i128::from(u64::MAX));
        assert_eq!(t[CATEGORIES[4]], -55_007_253_193_875);
        assert_eq!(t[CATEGORIES[3]], 1_666_240);
        assert!(api_totals(&json!({"response":{"data":{"report":{"buckets":[{"bucketStart":1085,"byKind":[{"kind":"DEPOSIT","source":"system_program","lamports":"bad"}]}]}}}}),1085).is_err());
    }
}
