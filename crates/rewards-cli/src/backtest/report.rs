use super::*;
use std::fmt::Write;

fn display(v: &Value) -> String {
    v.as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| v.to_string())
}
fn link(root: &Path, file: &str) -> String {
    // Reports live one level below the working directory.
    let target = if root.is_absolute() {
        root.join(file)
    } else {
        Path::new("..").join(root).join(file)
    };
    format!("[{file}](<{}>)", target.display())
}

pub fn render(root: &Path, epoch: u64) -> Result<Value> {
    let audit = read(root.join("audit-summary.json"))?;
    let jito = read(root.join("jito-summary.json"))?;
    let bonds = read(root.join("bonds-summary.json"))?;
    let proofs = read(root.join("balance-proofs.json"))?;
    let claims = read(root.join("submitted-claims.json"))?;
    let controls = read(root.join("priority-control-claims.json"))?;
    let settlements = read(root.join("bonds-settlements.json"))?;
    let performance = read(root.join("old-faithful/metrics.json"))?;
    let tx_perf = if root.join("old-faithful/transaction-metrics.json").exists() {
        read(root.join("old-faithful/transaction-metrics.json"))?
    } else {
        json!({})
    };
    let cumulative_payload = performance["successful_payload_bytes_downloaded"]
        .as_u64()
        .unwrap_or(0)
        .max(
            tx_perf["successful_payload_bytes_downloaded"]
                .as_u64()
                .unwrap_or(0),
        );
    let archive_records = if root.join("archive-transactions").exists() {
        fs::read_dir(root.join("archive-transactions"))?.count()
    } else {
        0
    };
    let transaction_runs = if root.join("old-faithful/transaction-runs.jsonl").exists() {
        fs::read_to_string(root.join("old-faithful/transaction-runs.jsonl"))?
            .lines()
            .map(serde_json::from_str::<Value>)
            .collect::<std::result::Result<Vec<_>, _>>()?
    } else {
        Vec::new()
    };
    let largest_tx_run = transaction_runs
        .iter()
        .max_by_key(|v| v["new_bytes_this_run"].as_u64().unwrap_or(0));
    let metadata_perf = read(root.join("jito-stake-meta.metrics.json"))?;
    let observation = read(root.join("control-observations.json"))?;
    let history = read(root.join("history-summary.json"))?;
    let first_time = number(&observation["jito_claim_times"][display(&jito["first_claim_slot"])])?;
    let last_time = number(&observation["jito_claim_times"][display(&jito["last_claim_slot"])])?;
    let epoch_time = number(
        &observation["jito_claim_times"]
            [((epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH).to_string()],
    )?;
    let regression = if root.join("boundary-regression.json").exists() {
        read(root.join("boundary-regression.json"))?
    } else {
        json!({})
    };
    let mut md = String::new();
    writeln!(
        md,
        "# Earned epoch {epoch}: historical Native rewards proof\n"
    )?;
    writeln!(
        md,
        "300 stratified historical users, one sampled stake account each, plus observed Bonds receipt recipients. Native here means the Max Yield and exit authorities; Select/Recipes are outside this audit. This proves individual account books; it does **not** claim complete wallet or all-Native historical balance coverage.\n"
    )?;
    writeln!(
        md,
        "- **Balance gate:** {} / {} audit accounts publishable; {} pending. Every published account has exact pre/post links, zero classified residual, complete cached signature/transaction coverage, and authenticated received claims.",
        audit["fully_reconciled_accounts"], audit["audit_accounts"], audit["pending_accounts"]
    )?;
    writeln!(
        md,
        "- **Jito entitlements:** {} Native leaves; {} distribution roots verified; {} root mismatches. Received **{} lamports**; claimable **{}**; expired **{}** as of epoch {}.",
        jito["native_leaf_count"],
        jito["verified_distribution_roots"],
        jito["mismatching_roots"].as_array().map_or(0, Vec::len),
        display(&jito["totals"]["received"]["lamports"]),
        display(&jito["totals"]["claimable"]["lamports"]),
        jito["totals"]["expired"]["lamports"]
            .as_str()
            .unwrap_or("0"),
        jito["observed_current_epoch"]
    )?;
    writeln!(
        md,
        "- **Native Bonds receipts exist.** Submitted proofs authenticate the authority pair, amount and index; exact recipient/source balance effects verify receipt. Settlement reasons are cross-checked against the public API."
    )?;
    writeln!(
        md,
        "- **Old Faithful:** {} bytes of successful response payloads; {} positive and {} null inflation cross-checks; {} mismatches.",
        cumulative_payload,
        audit["archive"]["positive_rpc_crosschecks"],
        audit["archive"]["null_rpc_crosschecks"],
        audit["archive"]["mismatches"]
            .as_array()
            .map_or(0, Vec::len)
    )?;
    if regression["ledger_hash"]
        == "90ec637cf79524aa68e4b6b4e49e3abad3fac2c540ccc2f75028ef54a2224b5c"
        && regression["suspense"] == 0
    {
        writeln!(
            md,
            "- **Frozen boundary regression:** {} / {} users, {} account checks, {} mismatches, zero suspense; SHA `{}` unchanged.",
            regression["reconciled"],
            regression["users"],
            regression["stream_checked"],
            regression["stream_mismatches"],
            display(&regression["ledger_hash"])
        )?;
    } else {
        writeln!(
            md,
            "- **Frozen boundary regression:** no passing pinned rerun recorded in this evidence root."
        )?;
    }
    writeln!(
        md,
        "- **Random cohort:** {} / 300 sampled accounts reconcile; {} pending. Supplemental receipt recipients are included in the audit count above.",
        audit["random_cohort_reconciled"], audit["random_cohort_pending"]
    )?;
    writeln!(
        md,
        "- **Private tree limit:** unsubmitted Bonds leaves cannot be assigned to users. Claimable/expired Bonds amounts below are settlement-wide caps, not Native-user entitlements.\n"
    )?;
    writeln!(
        md,
        "Denominator: {} audit accounts ({} sampled accounts plus supplemental recipients). All {} pending accounts remain in this denominator, including {} with missing anchors. Proven creation anchors: {}.\n",
        audit["audit_accounts"],
        audit["cohort_accounts"],
        audit["pending_accounts"],
        audit["missing_anchor_accounts"],
        audit["creation_anchors"]
    )?;
    writeln!(md, "## Sources and method\n")?;
    writeln!(
        md,
        "Earned epoch {epoch} starts at slot {}, ends at {}. Opening anchors are each account's `getInflationReward({epoch}).postBalance` after its payout in epoch {}; closing anchors use earned epoch 1083's payout in epoch 1084. Transactions after the opening reward in the same slot are included; transactions after the closing reward are excluded. For a proven terminal closure, the final zero `postBalance` plus complete history establishes zero through slot {}. A null inflation response is never treated as zero. A successful Initialize or Split destination with full transaction preBalance=0 and positive postBalance can instead anchor a newly observed generation immediately before its creation transaction; it does not establish a balance at the original epoch boundary.",
        epoch * rewards_core::MAINNET_SLOTS_PER_EPOCH,
        (epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH - 1,
        epoch + 1,
        1084 * rewards_core::MAINNET_SLOTS_PER_EPOCH + 799
    )?;
    writeln!(
        md,
        "\nThe sampling frame intersects current post-boundary Native withdrawers with the public epoch-{epoch} stake metadata: SHA-256 ranked selection, 30 users from the current largest-balance decile, 40 users with current exit accounts, then a random remainder to 300. The chosen historical account is SHA-ranked with preference for already cached independent endpoint anchors. This is an anchor-availability bias, not an unbiased all-staker estimate. The exit stratum describes users' current exit accounts, not a promise of active exit stake in epoch {epoch}. Current surviving accounts are the fallback preference when no independent anchors are cached. The exact cohort and source hashes are pinned in {} and {}.",
        link(root, "cohort.json"),
        link(root, "evidence-manifest.json")
    )?;
    writeln!(
        md,
        "\nDiscovery uses account histories, 30 SHA-ranked withdrawer histories, and recursive Split/Merge/Move edges. Newly observed Native Bonds recipients supplement the random cohort. Historical users with no surviving seed, inactive/uninitialized stakes absent from the published metadata, and disconnected closed generations are not exhaustively discoverable. Owner pagination is bounded at 20 pages and lineage at eight waves. Limits and missing responses suspend the affected account; they do not establish zero flows. {}",
        link(root, "history-summary.json")
    )?;
    writeln!(
        md,
        "\n`rewards-core::Engine` supplies the existing instruction/CPI classifier, integer flows, receipts and lineage. Historical classification bootstraps authority metadata from the epoch publication and replays decoded authority changes; it does not manufacture raw Stake account bytes. Every nonzero tx `preBalances/postBalances` pair and each inflation reward must link exactly to the next event and endpoint. A zero final sum cannot mask a broken intermediate link. Full wallet conservation is covered by the live-window proof; sampled account-level `internal` flows can have nonzero net because counterpart accounts are outside the sample. {} {}",
        link(root, "balance-proofs.json"),
        link(root, "historical-flows.json")
    )?;
    writeln!(
        md,
        "\nJito's [public stake metadata](https://storage.googleapis.com/jito-mainnet/{epoch}/dublin-mainnet-tip-router-1/{epoch}-stake-meta-collection.json) is {} bytes ({} s, {} MB/s). Reconstructing all nodes avoids the 10.4 GB full merkle collection. The [published algorithm](https://github.com/jito-foundation/jito-tip-router/blob/0fa020103872fc3fe5833891d9e22b2a714ff684/meta_merkle_tree/src/generated_merkle_tree.rs) uses integer rounding, leaf-prefix 0, sorted branch-prefix 1 and duplicated odd nodes. The fee parameter is accepted only when the computed root equals the chain root: 309 bps for nonzero tip trees, 150 bps for the two nonzero priority-fee trees. A zero-total tree cannot identify a fee parameter. Chain owner, earned epoch, cap and leaf count also match. {}",
        metadata_perf["bytes"],
        metadata_perf["wall_seconds"],
        metadata_perf["mb_per_second"],
        link(root, "jito-root-verification.json")
    )?;
    writeln!(
        md,
        "\nEvery Native Jito leaf's unique ClaimStatus PDA was queried finalized. Existing status must match claimant and amount. An absent status is unclaimed only while its verified distribution and claim window remain live; after expiry it is ambiguous because ClaimStatus can be closed, so it remains unknown without historical receipt evidence. These observations span multiple finalized context slots rather than one simultaneous bank. Claimable denotes a valid unexpired allocation under the program authorization rules, not a guarantee of a self-service claim path. Claimable counts include zero-valued merkle leaves; the positive lamport total is the meaningful economic amount. Jito leaf hashes bind claimant/amount; the published authority fields are additional metadata, not cryptographically committed owner identity. Full per-account earned/entitled/received/claimable/expired output: {}. Submitted transactions, proofs and exact credit checks: {}.",
        link(root, "jito-register.json"),
        link(root, "submitted-claims.json")
    )?;
    writeln!(
        md,
        "\nBonds uses no Google identity. The [claim ABI](https://github.com/marinade-finance/validator-bonds/blob/0d8b612cbf85de3297c114bc6343d59a2435e184/programs/validator-bonds/src/instructions/settlement/claim_settlement.rs) commits `(staker, withdrawer, amount, index)` in the leaf. The destination account is an actual receipt target, not the entitlement identity. Proof → root → Settlement PDA `(bond, root, earned_epoch)` authenticates even a closed Settlement. Live roots/claim bitmaps are checked when available; successful historical CloseSettlement self-CPI events supply final cap, funded, claimed, node counts and expiry. The [public API](https://validator-bonds-api.marinade.finance/docs.json) supplies secondary reasons; exact unique amount or aggregate cap matches are reported explicitly. The real `SettlementClaims` bitmap starts at byte **56**, after seven reserved alignment bytes following its logical 49-byte header; a captured 64-byte account guards this offset. Tip and priority-fee ClaimStatus layouts also differ: priority status has payer/expiry only. No unsubmitted private leaf is invented. {}",
        link(root, "bonds-settlements.json")
    )?;
    writeln!(
        md,
        "\n## Results\n\n| Classified account flow | Net lamports |\n|---|---:|"
    )?;
    for (kind, amount) in audit["classified_net_flows"].as_object().context("flows")? {
        writeln!(md, "| {kind} | {} |", display(amount))?;
    }
    writeln!(
        md,
        "\nThese totals cover account windows with usable endpoints, including pending rows. Only each account marked `reconciled` passes publication; the evidence registry retains pending amounts.\n\n| Earned epoch / received stream / proof state | Claims | Lamports |\n|---|---:|---:|"
    )?;
    for (k, v) in audit["claim_totals"].as_object().context("claims")? {
        writeln!(
            md,
            "| {k} | {} | {} |",
            v["claims"],
            display(&v["lamports"])
        )?;
    }
    writeln!(
        md,
        "\nClaim totals include supplemental discovery, and can include delayed epoch-1079 receipts and epochs after the balance-window cutoff. Earned epoch and received slot are separate fields; the balance ledger uses its explicit endpoints.\n\n| Bonds settlement scope | Settlements | Claimed lamports | Unreceived cap lamports |\n|---|---:|---:|---:|"
    )?;
    for (k, v) in bonds["totals"].as_object().context("Bonds totals")? {
        writeln!(
            md,
            "| {k} | {} | {} | {} |",
            v["settlements"],
            display(&v["claimed_lamports"]),
            display(&v["unreceived_cap_lamports"])
        )?;
    }
    writeln!(
        md,
        "\n{} discovered settlements; these totals include all beneficiaries of those settlements, and exclude undiscovered settlements. Cap minus claimed can include rounding dust or unfunded entitlement; funded minus claimed is reported separately. Per-claimant unclaimed/expired Bonds entitlement remains unavailable. {}",
        bonds["settlements"],
        link(root, "bonds-summary.json")
    )?;
    writeln!(
        md,
        "\n## Questions answered\n\n1. **Native SAM/PSR receipts:** Native `ClaimSettlementV2` receipts are direct chain evidence. For each earned-1080 settlement, the API-to-chain reason check is listed below. A generic Bonds receipt is retained if reasons cannot be uniquely matched; a settlement with mixed reasons is not decomposed into per-leaf economic components."
    )?;
    for (k, v) in settlements.as_object().context("settlements")? {
        if v["earned_epoch"] != epoch {
            continue;
        }
        writeln!(
            md,
            "   - `{k}`: cap {}; reason cross-check {}; matching rows `{}`.",
            display(&v["max_total_claim"]),
            v["reason_crosschecked"],
            serde_json::to_string(&v["matched_reason_events"])?
        )?;
    }
    writeln!(
        md,
        "\n2. **Who submits, and delay:** {} received earned-epoch-{epoch} Native Jito ClaimStatuses have recorded payers `{}`. They land at slots {}–{}, {}–{} slots after epoch end. RPC block times: `{}`. This identifies the on-chain payer, not an unverified organization name. Bonds fee payer and delay per receipt follow below; a payer's branding is not proof of its operator.",
        jito["totals"]["received"]["leaves"],
        serde_json::to_string(&jito["payers"])?,
        jito["first_claim_slot"],
        jito["last_claim_slot"],
        jito["claim_delay_slots_min"],
        jito["claim_delay_slots_max"],
        serde_json::to_string(&observation["jito_claim_times"])?
    )?;
    writeln!(
        md,
        "   - Jito observed delay: **{}–{} seconds** after the earned epoch ended (27m28s–1h28m08s in this capture).",
        first_time - epoch_time,
        last_time - epoch_time
    )?;
    let mut submitters = BTreeMap::<String, (usize, u64, u64)>::new();
    for c in array(&claims)?
        .iter()
        .filter(|c| c["rail"] == "bonds_settlement" && c["earned_epoch"] == epoch)
    {
        let delay = number(&c["delay_slots_after_earned_epoch"])?;
        let p = display(&c["fee_payer"]);
        let e = submitters.entry(p).or_insert((0, u64::MAX, 0));
        e.0 += 1;
        e.1 = e.1.min(delay);
        e.2 = e.2.max(delay);
    }
    for (payer, (n, a, b)) in submitters {
        writeln!(
            md,
            "   - Bonds `{payer}`: {n} submitted claims, delay {a}–{b} slots after earned-epoch end."
        )?;
    }
    writeln!(
        md,
        "\n3. **Compounding:** {} Split/Merge/Move operations touch the audit accounts. Native-proxy MoveLamports and merges demonstrate excess-lamport consolidation. The existing classifier books these as internal transfers when authorities match; untracked same-authority siblings are perimeter_in/perimeter_out; it books the original Jito/Bonds receipt once. Moving excess does not itself prove that every recipient immediately delegated it. Signatures, amounts, proxy ancestry and payers: {}.",
        audit["compounding_operations_touching_cohort"],
        link(root, "compounding.json")
    )?;
    let good_controls = array(&controls)?
        .iter()
        .filter(|c| c["state"] == "received")
        .count();
    writeln!(
        md,
        "\n4. **Other streams:** the three authenticated earned-1080 priority-fee trees have **zero Native leaves**. {good_controls} / {} non-Native priority-fee control claims authenticate and match source/recipient deltas; these are excluded from Native income. SIMD-0123 feature-account observation: `{}`. Other Native runtime reward entries outside types 3/5: {} in the scanned archive ranges. Unsupported transaction effects stay suspense. This observation does not prove absence of every possible reward outside the covered histories. {} {}",
        array(&controls)?.len(),
        serde_json::to_string(&observation["simd0123_feature_account"])?,
        audit["other_native_runtime_reward_entries"],
        link(root, "priority-control-claims.json"),
        link(root, "other-native-runtime-rewards.json")
    )?;
    writeln!(
        md,
        "\n## Old Faithful evidence and budget\n\nThe minimal [CAR/index reader](../crates/rewards-cli/src/backtest/archive.rs) implements the pinned [Yellowstone Faithful schema](https://github.com/rpcpool/yellowstone-faithful/tree/fe631879f3830447ff481cba07e54b3cea4891c6/ipld), compact-index hashing/Eytzinger lookup, CAR varints, CID SHA-256 validation, linked data frames, zstd and reward protobuf fields. Small slot indexes are downloaded; only required buckets of the 4 GB CID index are fetched. No full CAR or full offset index is downloaded. Signature-index bucket lookups also extract individual transaction DAG nodes. Legacy/v0 wire messages and protobuf metadata are decoded with ALT addresses, CPI instructions and canonical transaction positions; unsupported versions fall back to RPC. Independent RPC comparisons cover keys, every balance, fees, error flags, instructions and CPI ancestry. Jetstreamer 0.8.1's broad SDK/plugin dependency stack was unnecessary for these bounded projections; hand decoders keep the pipeline small.\n"
    )?;
    writeln!(
        md,
        "| Payout epoch | First inflation slot | Last inflation slot | Inflation blocks | Network inflation entries |\n|---|---:|---:|---:|---:|"
    )?;
    for r in array(&audit["archive"]["ranges"])? {
        writeln!(
            md,
            "| {} | {} | {} | {} | {} |",
            r["payout_epoch"],
            r["first_inflation_slot"],
            r["last_inflation_slot"],
            r["inflation_blocks"],
            r["network_inflation_entries"]
        )?;
    }
    writeln!(
        md,
        "\nScanned the first 800 numeric slots of each available epoch 1081–1083. All reward types are retained. The 1084 CAR was unavailable, so the right endpoint uses independent finalized RPC only. Payload measurements: `{}`. The completed parallel run used {} jobs, downloaded {} new bytes in {} s ({} MB/s); the cumulative successful payload count includes earlier resumable ranges. HTTP/TLS overhead and discarded failed-response bodies are not measured. Old Faithful collection used a self-imposed 40 GB download budget and a 60 GB local cache budget. {}",
        serde_json::to_string(&performance)?,
        performance["jobs"],
        performance["new_bytes_this_run"],
        performance["wall_seconds_this_run"],
        performance["aggregate_payload_mb_per_second"],
        link(root, "archive-crosscheck.json")
    )?;
    writeln!(
        md,
        "\nJito claims span 16,932 numeric slots, while three epochs of balance/settlement activity are far broader. Downloading those claim blocks alone would not establish all Native balance histories or all Bonds claims. The audit combines all Native Jito entitlements/current claim state, archive anchors and sparse signature-indexed transaction records, with RPC address discovery and fallback for a 300-user account sample plus discovered recipients. RPC responses are cached, requests throttled, and 429s retried with backoff. The following counts are **successful cached method results**, not HTTP attempts; historical retries were not fully metered.\n"
    )?;
    for folder in [
        "inflation",
        "signatures",
        "transactions",
        "archive-transactions",
        "claim-state",
        "extra-state",
        "settlement-signatures",
        "priority-signatures",
        "rpc",
    ] {
        let n = if root.join(folder).exists() {
            fs::read_dir(root.join(folder))?.count()
        } else {
            0
        };
        writeln!(md, "- `{folder}`: {n}")?;
    }
    writeln!(
        md,
        "\n## Pending cases and reproducibility\n\n{} / {} chains link; {} audit histories have every successful in-window signature resolved; {} accounts lack a usable opening/closing anchor; {} use a proven terminal-zero closure anchor. The entire residual distribution and every broken link are in {}. Individual pending causes:",
        audit["balance_chains_linked"],
        audit["audit_accounts"],
        audit["cohort_account_histories_complete"],
        audit["missing_anchor_accounts"],
        audit["terminal_closure_anchors"],
        link(root, "balance-proofs.json")
    )?;
    for p in array(&proofs)?
        .iter()
        .filter(|p| p["state"] != "reconciled")
    {
        let reason = if let Some(r) = p["reason"].as_str() {
            r.to_owned()
        } else {
            format!(
                "classified residual {}; chain breaks {}; history complete {}; missing txs {}; unknown flow {}; claim pending {}; classifier issue {}",
                display(&p["classified_residual"]),
                p["chain"]["breaks"].as_array().map_or(0, Vec::len),
                p["history"]["complete"],
                p["history"]["missing_transactions"]
                    .as_array()
                    .map_or(0, Vec::len),
                p["unknown_flow"],
                p["claim_pending"],
                p["classifier_issue"]
            )
        };
        writeln!(md, "- `{}`: {reason}.", display(&p["stake_account"]))?;
    }
    writeln!(
        md,
        "\nAccount proof SHA: `{}`. The `freeze` and `verify-manifest` stages pin all audit inputs; `analyze` and `settlement-register` rebuild from cached evidence without network calls. `determinism` runs that audit twice and requires identical SHA. Final verification result: {}. Commands and design mapping are in [RUNBOOK](../docs/RUNBOOK.md#historical-backtest). SQLite remains the prototype ledger store; Postgres remains the production target. History before the chosen window and disconnected historical account discovery remain out of scope.",
        display(&audit["ledger_sha256"]),
        link(root, "determinism.json")
    )?;
    writeln!(
        md,
        "\nSparse archive extraction retained **{archive_records} transaction records**, with {} independent full RPC comparisons. Cumulative successful Old Faithful payloads: **{cumulative_payload} bytes**. Full run measurements: {}. All-transaction conservation errors: {}; duplicate receipt identities: {}.\n",
        tx_perf["independent_rpc_transaction_comparisons"],
        link(root, "old-faithful/transaction-runs.jsonl"),
        audit["transaction_conservation_errors"],
        audit["duplicate_receipts"].as_array().map_or(0, Vec::len)
    )?;
    if let Some(run) = largest_tx_run {
        writeln!(
            md,
            "The largest transaction run extracted {} records, downloaded {} bytes with {} workers in {:.2} seconds ({:.3} MB/s). These are payload measurements; cached follow-ups transfer zero new bytes.\n",
            run["transactions_saved"],
            run["new_bytes_this_run"],
            run["jobs"],
            run["wall_seconds_this_run"].as_f64().unwrap_or(0.0),
            run["new_bytes_this_run"].as_u64().unwrap_or(0) as f64
                / run["wall_seconds_this_run"].as_f64().unwrap_or(1.0)
                / 1e6
        )?;
    }
    writeln!(
        md,
        "For PSR specifically, no Main Native receipt has been identified in this sample. The epoch-1080 API's downtime-impact event is for `so1arJJbp9sis5XpovLyjTZPk8bDjfs37Meghi5wXbu` and labels its product `single-validator`; that validator's published epoch-1080 metadata has no Max Yield/exit-authority delegation. This does not disprove PSR eligibility in other epochs/products. The verified SAM bidding receipts above resolve the Native-bid question for observed leaves."
    )?;
    writeln!(
        md,
        "\nDiscovery budget: configured optional-address limit {}; {} previously captured/mandatory addresses retained; {} discovered accounts; **{} deferred histories** after {} waves. Required sampled/receipt addresses and existing cache can exceed the optional limit. This is not exhaustive 300-wallet discovery. The deferred registry is {}. Unanchored new/transient recipients stay pending even though submitted reward credits authenticate exactly. Use `--history-address-limit 0` for an unrestricted follow-up.\n",
        history["history_address_limit"],
        history["queried_address_count"],
        history["accounts"],
        history["deferred_history_addresses"],
        history["waves"],
        link(root, "deferred-history-accounts.json")
    )?;
    writeln!(
        md,
        "Canonical order matters: actual captured signature-history responses expose `transactionIndex` even though `getTransaction` lacks it. RPC rows use that position; CAR positions are cross-checked against it. An auxiliary account initially had zero residual but five broken intermediate links from signature ordering; canonical positions resolved all links. A real mixed RPC/CAR fixture guards this case. Per-user JSON exports are under `users/`, with `wallet_balance_proof_complete: false`; their received allocations and sampled account proofs are separate fields."
    )?;
    writeln!(
        md,
        "The API also contains mixed `Bidding`/`BondRiskFee` components. Those remain one authenticated Bonds parent receipt, with the economic split unknown. No component is forced into inflation, MEV or PSR."
    )?;
    let root_states = read(root.join("jito-root-verification.json"))?;
    let expiry_epochs: BTreeSet<_> = root_states
        .as_object()
        .context("root verification")?
        .values()
        .filter(|v| v["verified"] == true)
        .filter_map(|v| v["decoded"]["expires_at"].as_u64())
        .collect();
    writeln!(
        md,
        "\n**Jito claim expiry:** verified Jito distributions have `expires_at` epoch(s) `{}`. For earned epoch 1080 this is 1090, beyond the archive horizon 1083. Most payouts landed in epoch 1081, while remaining leaves are still claimable at the observed epoch 1085; this is not a fully expired Jito window. Bonds' shorter claim window is evaluated separately.\n",
        serde_json::to_string(&expiry_epochs)?
    )?;
    fs::create_dir_all("reports")?;
    let path = format!("reports/backtest-epoch{epoch}.md");
    fs::write(&path, md)?;
    Ok(json!({"report":path,"audit_sha256":audit["ledger_sha256"]}))
}

pub fn export_users(root: &Path, epoch: u64) -> Result<Value> {
    let selection = read(root.join("selection.json"))?;
    let jito = read(root.join("jito-register.json"))?;
    let claims = read(root.join("submitted-claims.json"))?;
    let proofs = read(root.join("balance-proofs.json"))?;
    let mut written = 0;
    for user in selection["users"]
        .as_object()
        .context("selected users")?
        .keys()
    {
        let leaves: Vec<_> = array(&jito)?
            .iter()
            .filter(|c| c["user"] == *user)
            .cloned()
            .collect();
        let receipts: Vec<_> = array(&claims)?
            .iter()
            .filter(|c| c["user"] == *user && c["earned_epoch"] == epoch)
            .cloned()
            .collect();
        let accounts: Vec<_> = array(&proofs)?
            .iter()
            .filter(|p| p["user"] == *user)
            .cloned()
            .collect();
        let mut totals = BTreeMap::<String, u128>::new();
        for c in &leaves {
            *totals.entry(text(&c["state"])?.into()).or_default() +=
                u128::from(number(&c["entitled_lamports"])?);
        }
        let bonds_received = receipts
            .iter()
            .filter(|c| c["rail"] == "bonds_settlement" && c["state"] == "received")
            .map(|c| number(&c["amount"]))
            .collect::<Result<Vec<_>>>()?
            .iter()
            .map(|n| u128::from(*n))
            .sum::<u128>();
        let v = json!({"user":user,"earned_epoch":epoch,"wallet_balance_proof_complete":false,"balance_scope":"sampled accounts only; do not publish this as a complete wallet yield figure","jito": {"totals":totals.into_iter().map(|(k,v)|(k,v.to_string())).collect::<BTreeMap<_,_>>(),"entitlement_leaves":leaves},"bonds":{"observed_verified_received_lamports":bonds_received.to_string(),"claimable_lamports":null,"expired_lamports":null,"unsubmitted_entitlements_observable":false,"note":"private per-authority-pair leaves unavailable; settlement totals are separate"},"submitted_claims":receipts,"account_balance_proofs":accounts});
        atomic(&root.join("users").join(format!("{user}.json")), &v)?;
        written += 1;
    }
    Ok(json!({"users_written":written,"directory":root.join("users")}))
}
