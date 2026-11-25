//! Public immutable evidence and secondary API snapshots; never uses a Google identity.
use super::*;
use std::io::{Read, Write};

pub fn fetch_jito(root: &Path, epoch: u64) -> Result<Value> {
    let client = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(1800))
        .user_agent("marinade-rewards-prototype/0.2")
        .gzip(false)
        .build()?;
    let path = root.join("jito-stake-meta.json");
    if !path.exists() {
        let url = format!(
            "https://storage.googleapis.com/jito-mainnet/{epoch}/dublin-mainnet-tip-router-1/{epoch}-stake-meta-collection.json"
        );
        let start = Instant::now();
        let tmp = path.with_extension("download");
        let resume = fs::metadata(&tmp).map_or(0, |m| m.len());
        let mut request = client.get(&url);
        if resume > 0 {
            request = request.header("Range", format!("bytes={resume}-"));
        }
        let mut r = request.send()?.error_for_status()?;
        let append = resume > 0 && r.status() == reqwest::StatusCode::PARTIAL_CONTENT;
        if append {
            ensure!(
                r.headers()
                    .get("content-range")
                    .and_then(|h| h.to_str().ok())
                    .is_some_and(|h| h.starts_with(&format!("bytes {resume}-"))),
                "Jito metadata resume range mismatch"
            );
        }
        ensure!(
            r.content_length()
                .is_none_or(|n| n.saturating_add(if append { resume } else { 0 }) < 1_000_000_000),
            "stake metadata exceeds 1 GB download budget"
        );
        let mut file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .append(append)
            .truncate(!append)
            .open(&tmp)?;
        let mut bytes = if append { resume } else { 0 };
        let mut buffer = [0u8; 65536];
        loop {
            let n = r.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            bytes += n as u64;
            ensure!(
                bytes <= 1_000_000_000,
                "stake metadata exceeds download budget"
            );
            file.write_all(&buffer[..n])?;
        }
        file.sync_all()?;
        fs::rename(tmp, &path)?;
        atomic(
            &root.join("jito-stake-meta.metrics.json"),
            &json!({"url":url,"bytes":bytes,"wall_seconds":start.elapsed().as_secs_f64(),"mb_per_second":bytes as f64/start.elapsed().as_secs_f64()/1e6}),
        )?;
    }
    Ok(json!({"public_jito_metadata":path}))
}
pub fn fetch(root: &Path, epoch: u64) -> Result<Value> {
    fetch_jito(root, epoch)?;
    let client = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(300))
        .user_agent("marinade-rewards-prototype/0.2")
        .build()?;
    let path = root.join("jito-stake-meta.json");
    for (path, route, query) in [
        ("docs.json.json", "docs.json", String::new()),
        (
            "v1_protected-events.json",
            "v1/protected-events",
            format!("?from_epoch={epoch}"),
        ),
        (
            "protected-events.json",
            "protected-events",
            format!("?from_epoch={epoch}"),
        ),
        (
            "v1_protected-events_allocation.json",
            "v1/protected-events/allocation",
            format!("?from_epoch={epoch}"),
        ),
        ("bonds.json", "bonds", String::new()),
        (
            "v1_validators_stake.json",
            "v1/validators/stake",
            format!("?from_epoch={epoch}"),
        ),
    ] {
        let path = root.join("public-api").join(path);
        if path.exists() {
            continue;
        }
        let url = format!("https://validator-bonds-api.marinade.finance/{route}{query}");
        let v: Value = client.get(&url).send()?.error_for_status()?.json()?;
        atomic(&path, &v)?;
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    Ok(
        json!({"public_jito_metadata":path,"bonds_api":"secondary validator-level reason and aggregate evidence; private per-claimant trees not available"}),
    )
}
fn files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    for e in fs::read_dir(dir)? {
        let p = e?.path();
        if p.is_dir() {
            files(&p, out)?;
        } else {
            out.push(p);
        }
    }
    Ok(())
}
/// Pin only immutable evidence used by the offline audit, not generated projections or HTTP caches.
pub fn manifest(root: &Path, verify: bool) -> Result<Value> {
    let path = root.join("evidence-manifest.json");
    if verify {
        let m = read(&path)?;
        let actual: BTreeSet<_> = evidence_paths(root)?
            .into_iter()
            .map(|p| {
                p.strip_prefix(root)
                    .map(|s| s.to_string_lossy().into_owned())
            })
            .collect::<std::result::Result<_, _>>()?;
        let expected: BTreeSet<_> = array(&m["files"])?
            .iter()
            .map(|v| text(&v["path"]).map(str::to_owned))
            .collect::<Result<_>>()?;
        ensure!(
            actual == expected,
            "evidence inventory changed; finish fetches and refreeze before offline audit"
        );
        let mut checked = 0;
        for f in array(&m["files"])? {
            let p = root.join(text(&f["path"])?);
            let digest = digest(&p)?;
            ensure!(
                digest == f["sha256"],
                "evidence hash changed: {}",
                p.display()
            );
            checked += 1;
        }
        return Ok(
            json!({"verified_files":checked,"manifest_sha256":rewards_core::hash_json(&m)?}),
        );
    }
    let paths = evidence_paths(root)?;
    let mut rows = Vec::new();
    for p in paths {
        rows.push(json!({"path":p.strip_prefix(root)?.to_string_lossy(),"bytes":fs::metadata(&p)?.len(),"sha256":digest(&p)?}));
    }
    let expected = read(root.join("audit-summary.json"))?["ledger_sha256"].clone();
    let m = json!({"schema":1,"expected_account_ledger_sha256":expected,"files":rows,"note":"offline audit inputs; fetch stages may add evidence only before refreezing. Original live capture is outside this data root."});
    atomic(&path, &m)?;
    Ok(json!({"files":rows.len(),"manifest_sha256":rewards_core::hash_json(&m)?}))
}
fn evidence_paths(root: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = Vec::new();
    for file in [
        "cohort.json",
        "discovered-accounts.json",
        "deferred-history-accounts.json",
        "history-summary.json",
        "supplemental-accounts.json",
        "selection.json",
        "epoch-native-accounts.json",
        "jito-entitlements.json",
        "jito-trees.json",
        "jito-stake-meta.json",
        "jito-register.json",
        "jito-summary.json",
        "jito-root-verification.json",
        "control-observations.json",
        "boundary-regression.json",
        "jito-stake-meta.metrics.json",
        "old-faithful/metrics.json",
        "old-faithful/transaction-metrics.json",
        "old-faithful/transaction-runs.jsonl",
        "old-faithful/rpc-transaction-comparisons.json",
    ] {
        let p = root.join(file);
        if p.exists() {
            paths.push(p);
        }
    }
    for folder in [
        "inflation",
        "normalized",
        "signatures",
        "claim-state",
        "extra-state",
        "public-api",
        "transactions",
        "archive-transactions",
        "claim-blocks",
        "settlement-signatures",
        "priority-signatures",
        "rpc",
    ] {
        if root.join(folder).exists() {
            files(&root.join(folder), &mut paths)?;
        }
    }
    for epoch in 1081..=1083 {
        if root.join("old-faithful").join(epoch.to_string()).exists() {
            files(
                &root.join("old-faithful").join(epoch.to_string()),
                &mut paths,
            )?;
        }
    }
    for entry in fs::read_dir(root)? {
        let p = entry?.path();
        if p.file_name()
            .and_then(|x| x.to_str())
            .is_some_and(|n| n.starts_with("lineage-wave-") && n.ends_with(".json"))
        {
            paths.push(p);
        }
    }
    paths.sort();
    Ok(paths)
}
fn digest(p: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    let mut f = fs::File::open(p)?;
    let mut h = Sha256::new();
    let mut b = [0u8; 65536];
    loop {
        let n = f.read(&mut b)?;
        if n == 0 {
            break;
        }
        h.update(&b[..n]);
    }
    Ok(format!("{:x}", h.finalize()))
}

pub fn rebuild(root: &Path, epoch: u64) -> Result<Value> {
    manifest(root, true)?;
    let manifest = read(root.join("evidence-manifest.json"))?;
    let dir = tempfile::Builder::new()
        .prefix("raw-backtest-rebuild-")
        .tempdir_in(root.parent().context("backtest parent")?)?;
    for f in array(&manifest["files"])? {
        let relative = Path::new(text(&f["path"])?);
        ensure!(
            !relative.is_absolute()
                && !relative
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir)),
            "manifest path outside evidence root"
        );
        if relative.starts_with("normalized") {
            continue;
        }
        let dest = dir.path().join(relative);
        fs::create_dir_all(dest.parent().context("rebuild parent")?)?;
        fs::hard_link(root.join(relative), &dest)
            .or_else(|_| fs::copy(root.join(relative), &dest).map(|_| ()))?;
    }
    super::analyze::audit(dir.path(), epoch)
}
