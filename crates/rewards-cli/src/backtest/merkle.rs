use super::*;
use anyhow::Context;
use rewards_core::history::{find_program_address, hashv, merkle_levels, merkle_path};

pub fn jito_from_stakes(root: &Path, epoch: u64) -> Result<Value> {
    let value: Value = serde_json::from_reader(std::io::BufReader::new(fs::File::open(
        root.join("jito-stake-meta.json"),
    )?))?;
    let selection = read(root.join("selection.json"))?;
    let users = selection["users"].as_object().context("users")?;
    let config = if root.join("tree-config.json").exists() {
        Some(read(root.join("tree-config.json"))?)
    } else {
        None
    };
    ensure!(
        config.is_some() || epoch == 1080,
        "epoch-specific protocol claimant evidence is required"
    );
    let base_claimant = if let Some(config) = &config {
        ensure!(config["epoch"] == epoch, "Jito tree config epoch mismatch");
        text(&config["protocol_fee_claimant"])?
    } else {
        "5TBNiPUJ14XtVQ7FwVwbhkqpSSVJMBajC9LJs8GG5Uqs"
    };
    // Inferred from the first published tree's protocol leaf (11,340,737 / 367,014,152),
    // then independently accepted ONLY if every reconstructed root matches the on-chain account.
    let chain = if root.join("claim-state").exists() {
        super::analyze::states(root)?
    } else {
        BTreeMap::new()
    };
    let mut all = Vec::new();
    let mut selected = Vec::new();
    let mut trees = Vec::new();
    let mut native_epoch_accounts = BTreeMap::new();
    for meta in array(&value["stake_metas"])? {
        let vote = text(&meta["validator_vote_account"])?;
        for d in array(&meta["delegations"])? {
            if rewards_core::native(text(&d["staker_pubkey"])?) {
                native_epoch_accounts.insert(text(&d["stake_account_pubkey"])?.to_owned(),json!({"user":d["withdrawer_pubkey"],"staker":d["staker_pubkey"],"vote":vote,"delegated":d["lamports_delegated"]}));
            }
        }
        for (field, rail, program, distribution_field) in [
            (
                "maybe_tip_distribution_meta",
                "jito_mev",
                rewards_core::JITO,
                "tip_distribution_pubkey",
            ),
            (
                "maybe_priority_fee_distribution_meta",
                "jito_priority_fee",
                rewards_core::PRIORITY,
                "priority_fee_distribution_pubkey",
            ),
        ] {
            let m = &meta[field];
            if m.is_null() {
                continue;
            }
            let distribution = text(&m[distribution_field])?;
            let total = number(&m["total_tips"])?;
            let mut protocol_bps = if let Some(config) = &config {
                u128::from(number(&config["tip_protocol_fee_bps"])?)
            } else {
                309
            };
            if rail == "jito_priority_fee"
                && let Some(a) = chain.get(distribution).filter(|v| !v.is_null())
            {
                use base64::Engine as _;
                let state = rewards_core::history::distribution_state(
                    program,
                    &base64::engine::general_purpose::STANDARD.decode(text(&a["data"][0])?)?,
                )?;
                let mut candidates = vec![100u128, 0, 309, 300, 1000];
                candidates.extend(1..=10000);
                for candidate in candidates {
                    if Some(priority_root(meta, total, candidate, base_claimant, vote)?)
                        == state.root
                    {
                        protocol_bps = candidate;
                        break;
                    }
                }
            }
            let fee = (u128::from(total) * protocol_bps / 10000) as u64;
            let validator_fee = if rail == "jito_mev" {
                (u128::from(total) * u128::from(number(&m["validator_fee_bps"])?) / 10000) as u64
            } else {
                0
            };
            let validator_fee = validator_fee.min(total.saturating_sub(fee));
            let remaining = total
                .checked_sub(fee + validator_fee)
                .context("fees exceed tips")?;
            let mut nodes = vec![
                (base_claimant.to_owned(), fee, None),
                (vote.to_owned(), validator_fee, None),
            ];
            let total_delegated = number(&meta["total_delegated"])?;
            for d in array(&meta["delegations"])? {
                let amount = if total_delegated > 0 {
                    u128::from(number(&d["lamports_delegated"])?) * u128::from(remaining)
                        / u128::from(total_delegated)
                } else {
                    0
                };
                nodes.push((
                    text(&d["stake_account_pubkey"])?.to_owned(),
                    u64::try_from(amount)?,
                    Some(d),
                ));
            }
            let hashes = nodes
                .iter()
                .map(|(k, a, _)| Ok(hashv(&[&bs58::decode(k).into_vec()?, &a.to_le_bytes()])))
                .collect::<Result<Vec<_>>>()?;
            let levels = merkle_levels(&hashes);
            let root_hash = *levels
                .last()
                .and_then(|x| x.first())
                .context("empty Jito tree")?;
            for (i, (claimant, amount, d)) in nodes.iter().enumerate() {
                let Some(d) = d else { continue };
                if !rewards_core::native(text(&d["staker_pubkey"])?) {
                    continue;
                }
                let (status, bump) = find_program_address(
                    &[
                        b"CLAIM_STATUS",
                        &bs58::decode(claimant).into_vec()?,
                        &bs58::decode(distribution).into_vec()?,
                    ],
                    program,
                )?;
                let mut row = json!({"epoch":epoch,"claimant":claimant,"amount":amount,"stake_authority":d["staker_pubkey"],"withdraw_authority":d["withdrawer_pubkey"],"validator_vote_account":vote,"distribution":distribution,"program":program,"rail":rail,"claim_status_account":status,"claim_status_bump":bump,"computed_root":root_hash,"merkle_source":"public Jito stake-meta collection, reconstructed with published algorithm; requires chain root equality"});
                all.push(row.clone());
                if d["withdrawer_pubkey"]
                    .as_str()
                    .is_some_and(|u| users.contains_key(u))
                {
                    row["proof"] = json!(merkle_path(&levels, i));
                    selected.push(row);
                }
            }
            trees.push(json!({"distribution":distribution,"rail":rail,"program":program,"vote":vote,"computed_root":root_hash,"max_total_claim":total.to_string(),"leaf_count":nodes.len(),"protocol_fee_bps_candidate":protocol_bps}));
        }
    }
    atomic(&root.join("jito-trees.json"), &json!(trees))?;
    atomic(
        &root.join("epoch-native-accounts.json"),
        &json!(native_epoch_accounts),
    )?;
    let v = json!({"epoch":epoch,"all":all,"selected":selected,"provenance":"official public GCS Jito epoch stake-meta collection; generated roots must match current on-chain distributions before treating reconstructed leaves as authenticated"});
    atomic(&root.join("jito-entitlements.json"), &v)?;
    Ok(
        json!({"native_epoch_accounts":native_epoch_accounts.len(),"native_entitlements":array(&v["all"])?.len(),"selected_entitlements":array(&v["selected"])?.len(),"trees":trees.len()}),
    )
}

pub fn cohort(root: &Path, epoch: u64) -> Result<Value> {
    if root.join("cohort.json").exists() {
        let v = read(root.join("cohort.json"))?;
        return Ok(
            json!({"users":v["users"],"accounts":v["accounts"].as_object().context("cohort")?.len(),"preserved_existing_cohort":true}),
        );
    }
    let s = read(root.join("selection.json"))?;
    let historical = read(root.join("epoch-native-accounts.json"))?;
    let mut anchors = std::collections::BTreeSet::new();
    fs::create_dir_all(root.join("inflation"))?;
    for entry in fs::read_dir(root.join("inflation"))? {
        let v = read(entry?.path())?;
        if number(&v["params"][1]["epoch"])? != epoch && number(&v["params"][1]["epoch"])? != 1083 {
            continue;
        }
        let e = number(&v["params"][1]["epoch"])?;
        for (k, r) in array(&v["params"][0])?.iter().zip(array(&v["result"])?) {
            if !r.is_null() {
                anchors.insert((text(k)?.to_owned(), e));
            }
        }
    }
    let current = s["accounts"].as_object().context("selection accounts")?;
    let mut picked = BTreeMap::new();
    let mut users_with_candidates = 0;
    for (user, meta) in s["users"].as_object().context("users")? {
        let mut candidates: Vec<_> = historical
            .as_object()
            .context("historical")?
            .iter()
            .filter(|(_, a)| a["user"] == *user)
            .collect();
        candidates.sort_by_key(|(key, _)| {
            (
                !anchors.contains(&((*key).clone(), epoch))
                    || !anchors.contains(&((*key).clone(), 1083)),
                !current.contains_key(*key),
                rewards_core::hash(format!("stake-sample-v1:{epoch}:{key}")),
            )
        });
        if let Some((key, a)) = candidates.first() {
            picked.insert((*key).clone(), (*a).clone());
            users_with_candidates += 1;
        }
        if meta["stratum"] == "exit_accounts"
            && let Some((key, a)) = candidates.iter().find(|(key, a)| {
                a["staker"] == rewards_core::EXIT && anchors.contains(&((*key).clone(), epoch))
            })
        {
            picked.insert((*key).clone(), (*a).clone());
        }
    }
    let v = json!({"epoch":epoch,"users":users_with_candidates,"accounts":picked,"method":"one SHA-256 ranked epoch-1080 Native stake account per stratified random user, preferring independent inflation anchors at both boundaries; additional epoch-1080 exit accounts for the exit stratum. Per-account proof only: this is not an assertion about each sampled user's entire wallet. Thirty SHA-ranked withdrawer histories supplement recursive account lineage discovery.","selection_seed":"stake-sample-v1"});
    atomic(&root.join("cohort.json"), &v)?;
    Ok(
        json!({"users":users_with_candidates,"accounts":v["accounts"].as_object().context("cohort")?.len()}),
    )
}

fn priority_root(meta: &Value, total: u64, bps: u128, base: &str, vote: &str) -> Result<[u8; 32]> {
    let fee = (u128::from(total) * bps / 10000) as u64;
    let mut nodes = vec![(base.to_owned(), fee), (vote.to_owned(), 0)];
    let delegated = number(&meta["total_delegated"])?;
    for d in array(&meta["delegations"])? {
        let n = if delegated > 0 {
            u128::from(number(&d["lamports_delegated"])?) * u128::from(total - fee)
                / u128::from(delegated)
        } else {
            0
        };
        nodes.push((
            text(&d["stake_account_pubkey"])?.to_owned(),
            u64::try_from(n)?,
        ));
    }
    let hashes = nodes
        .iter()
        .map(|(k, n)| Ok(hashv(&[&bs58::decode(k).into_vec()?, &n.to_le_bytes()])))
        .collect::<Result<Vec<_>>>()?;
    Ok(*merkle_levels(&hashes)
        .last()
        .and_then(|l| l.first())
        .context("priority tree")?)
}
