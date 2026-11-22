use crate::ledger::Proof;
use anyhow::Result;
use rusqlite::Connection;
use serde_json::Value;
use std::{collections::BTreeMap, fmt::Write};

pub fn verifier(c: &Connection, window: &str, kind: &str) -> Result<Option<Value>> {
    use rusqlite::OptionalExtension;
    let raw: Option<String> = c
        .query_row(
            "SELECT json FROM verifier_results WHERE window=?1 AND kind=?2",
            [window, kind],
            |r| r.get(0),
        )
        .optional()?;
    raw.map(|s| Ok(serde_json::from_str(&s)?)).transpose()
}
pub fn save_verifier(c: &Connection, window: &str, kind: &str, result: &Value) -> Result<()> {
    c.execute(
        "INSERT OR REPLACE INTO verifier_results VALUES (?1,?2,?3)",
        rusqlite::params![window, kind, serde_json::to_string(result)?],
    )?;
    Ok(())
}
fn safe(s: &str) -> String {
    s.replace('|', "\\|").replace(['\n', '\r'], " ")
}

#[derive(Debug)]
struct Outage {
    from_slot: u64,
    to_slot: u64,
    missing_blocks: u64,
    intervals: usize,
    before_utc: String,
    after_utc: String,
}

fn outages(blocks: &[(u64, u64, String)]) -> Vec<Outage> {
    // Presentation only: brief reconnects within 1,024 slots belong to one outage period.
    // Counts use block-height discontinuities, never numeric slot distance (skips are normal).
    const RECONNECT_SLOTS: u64 = 1_024;
    let mut result: Vec<Outage> = Vec::new();
    for pair in blocks.windows(2) {
        let (before, after) = (&pair[0], &pair[1]);
        let missing = after.1.saturating_sub(before.1.saturating_add(1));
        if missing == 0 {
            continue;
        }
        let from = before.0 + 1;
        let to = after.0 - 1;
        if let Some(last) = result.last_mut()
            && from <= last.to_slot.saturating_add(RECONNECT_SLOTS)
        {
            last.to_slot = to;
            last.missing_blocks += missing;
            last.intervals += 1;
            last.after_utc = after.2.clone();
        } else {
            result.push(Outage {
                from_slot: from,
                to_slot: to,
                missing_blocks: missing,
                intervals: 1,
                before_utc: before.2.clone(),
                after_utc: after.2.clone(),
            });
        }
    }
    result
}

pub fn markdown(c: &Connection, p: &Proof) -> Result<String> {
    let mut s = String::new();
    let user_count = p
        .users
        .iter()
        .filter(|u| u.address_role != "transit")
        .count();
    let clean = p
        .users
        .iter()
        .filter(|u| u.reconciled && u.address_role != "transit")
        .count();
    let publishable = p.users.iter().filter(|u| u.publishable).count();
    let mut totals = BTreeMap::<String, i128>::new();
    for f in &p.flows {
        *totals.entry(f.kind.clone()).or_default() += f.lamports.parse::<i128>()?;
    }
    let mut q = c.prepare(
        "SELECT slot,height,COALESCE(strftime('%Y-%m-%d %H:%M:%SZ',CAST(json_extract(raw,'$.blockMeta.blockTime.timestamp') AS INTEGER),'unixepoch'),'unknown') FROM canonical_blocks WHERE slot>?1 AND slot<=?2 ORDER BY slot",
    )?;
    let heights = q
        .query_map(rusqlite::params![p.start_slot, p.end_slot], |r| {
            Ok((
                r.get::<_, u64>(0)?,
                r.get::<_, u64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let missing_heights: u64 = heights
        .windows(2)
        .map(|w| w[1].1.saturating_sub(w[0].1.saturating_add(1)))
        .sum();
    let outages = outages(&heights);
    writeln!(s, "# Mainnet lamport proof: {}\n", p.window)?;
    if !outages.is_empty() {
        let ranges = outages
            .iter()
            .map(|o| {
                format!(
                    "{}–{} (UTC {} → {})",
                    o.from_slot, o.to_slot, o.before_utc, o.after_utc
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        writeln!(
            s,
            "**Unpublished by design:** the free stream lost {missing_heights} produced blocks across {} outage periods: {ranges}.",
            outages.len()
        )?;
        if let Some(v) = verifier(c, &p.window, "staking_ledger")?
            && ["INFLATION_REWARD", "MEV_REWARD", "MARINADE_SETTLEMENT"]
                .iter()
                .all(|k| v["numeric_exact_matches_by_kind"][k] == v["users"])
        {
            writeln!(
                s,
                "Received rewards are still audited for all {} withdrawers and match Marinade in all three reward kinds.",
                v["queried_users"]
            )?;
        }
        writeln!(
            s,
            "Capital (DEPOSIT/WITHDRAW) differences are listed and diagnosed below; missing outage transactions remain the main coverage limitation.\n"
        )?;
    }
    writeln!(
        s,
        "Receipt-window proof. All amounts are integer lamports. Earned epoch and receipt epoch are separate.\n"
    )?;
    writeln!(s, "| Check | Result |\n|---|---:|")?;
    for (name, value) in [
        ("Slots", format!("{} → {}", p.start_slot, p.end_slot)),
        (
            "Opening / closing accounts",
            format!("{} / {}", p.opening_accounts, p.closing_accounts),
        ),
        ("Zero-residual users", format!("{clean} / {user_count}")),
        (
            "Publishable receipt-window users",
            format!("{publishable} / {user_count}"),
        ),
        (
            "Exact account replays",
            format!(
                "{} / {}",
                p.stream_accounts_checked - p.stream_mismatches.len(),
                p.stream_accounts_checked
            ),
        ),
        (
            "Suspense / conservation errors",
            format!("{} / {}", p.suspense.len(), p.tx_conservation_errors),
        ),
        (
            "Missing produced block heights",
            missing_heights.to_string(),
        ),
    ] {
        writeln!(s, "| {name} | {value} |")?;
    }
    let transit = p
        .users
        .iter()
        .filter(|u| u.address_role == "transit")
        .count();
    writeln!(
        s,
        "| Transit addresses (excluded from user publication) | {transit} |"
    )?;
    if let Some(v) = verifier(c, &p.window, "finality")? {
        writeln!(
            s,
            "| Admitted slots later finalized | {} / {} |",
            v["finalized_slots"], v["admitted_slots"]
        )?;
    }
    for (kind, amount) in &totals {
        writeln!(s, "| {} | {} |", safe(kind), amount)?;
    }
    if totals.contains_key("unknown") {
        let mut groups = BTreeMap::<String, (usize, i128)>::new();
        for f in p.flows.iter().filter(|f| f.kind == "unknown") {
            let reason = if f.evidence.starts_with("unsupported transaction replay;") {
                "observed post-balance deltas after failed instruction replay and rollback of partial postings"
            } else if f.evidence.starts_with("transaction preBalance differs") {
                "pre-balance corrections with missing preceding evidence"
            } else if f
                .evidence
                .starts_with("Native authorities proven by Bonds claim")
            {
                "principal first attributed through Bonds authority evidence, with entry history missing"
            } else if f
                .evidence
                .starts_with("Native withdrawer first resolved by raw state")
            {
                "principal first attributed through raw authority state, with entry history missing"
            } else {
                &f.evidence
            };
            let group = groups.entry(reason.into()).or_default();
            group.0 += 1;
            group.1 += f.lamports.parse::<i128>()?;
        }
        let split = groups
            .iter()
            .map(|(reason, (count, amount))| format!("{count} {reason} ({amount:+} lamports)"))
            .collect::<Vec<_>>()
            .join("; ");
        writeln!(
            s,
            "\n`unknown` contains pending balance/principal adjustments, never assumed income or withdrawals: {split} ([row-level evidence](evidence/{}-unknown-flows.json)).\n",
            p.window
        )?;
    }
    writeln!(
        s,
        "\nCapital kinds: product_in/product_out mean entry/exit from audited Native management with an unchanged withdrawer; perimeter_in/perimeter_out are own-stake movements across the observed account subset. These are never earned rewards.\n"
    )?;
    writeln!(s, "\nLedger SHA-256: `{}`.\n", p.ledger_hash)?;
    writeln!(
        s,
        "Complete user summaries, flows, receipts, lineage, snapshot cuts, gaps and every suspense case: [full proof JSON](../data/reports/{0}.json) (requires the local data bundle). Submitted [headline and coverage summary](evidence/{0}-summary.json) and [verifier summaries](evidence/{0}-verifiers.json) retain headline checks without that bundle.\n",
        p.window
    )?;
    writeln!(
        s,
        "## Checkpoints and publication gates\n\nEach authority query is atomic at its own context slot. Earlier parts are normalized to the maximum slot using captured evidence.\n\n```json\n{}\n```\n",
        serde_json::to_string_pretty(&p.snapshot_cuts)?
    )?;
    writeln!(s, "| Verifier | Status |\n|---|---|")?;
    let mut earned_epoch = None;
    for kind in [
        "inflation",
        "distribution",
        "determinism",
        "epoch_rewards",
        "staking_ledger",
        "finality",
        "counterparties",
    ] {
        let v = verifier(c, &p.window, kind)?;
        let no_counterparties = kind == "counterparties"
            && !p
                .flows
                .iter()
                .any(|f| matches!(f.kind.as_str(), "ownership_in" | "ownership_out"));
        if kind == "inflation" {
            earned_epoch = v.as_ref().and_then(|v| v["earned_epoch"].as_u64());
        }
        writeln!(
            s,
            "| {kind} | {} |",
            if no_counterparties {
                "not applicable: no counterparty flows"
            } else {
                v.as_ref()
                    .and_then(|v| v["status"].as_str())
                    .unwrap_or("not_run")
            }
        )?;
    }
    writeln!(
        s,
        "\nInflation `source_validator_basis`: pre-credit replay state at receipt; earned-epoch delegation history is not proven. RPC DelegateStake does not reconstruct historical Stake bytes.\n"
    )?;
    if let Some(notes) = verifier(c, &p.window, "counterparties")? {
        writeln!(
            s,
            "Counterparty account notes: {} (current finalized observations, not historical owner proofs).\n",
            notes["program_owned_or_off_curve"]
        )?;
    }
    let inflation_gate = if let Some(epoch) = earned_epoch {
        crate::earned::inflation_ready(c, p, epoch)? && publishable == user_count
    } else {
        false
    };
    writeln!(
        s,
        "\nEarned-epoch inflation publication gate: {}.\n",
        if inflation_gate {
            "passed"
        } else {
            "pending / blocked"
        }
    )?;
    if let Some(epoch) = earned_epoch {
        let inflation = verifier(c, &p.window, "inflation")?.unwrap_or_default();
        let distribution = verifier(c, &p.window, "distribution")?.unwrap_or_default();
        writeln!(
            s,
            "\nEarned-{epoch} inflation audit: {} selected; {} matched positive records; {} null without receipt; {} mismatches. Distribution: {} reward blocks, slots {}–{}.\n",
            inflation["selected"],
            inflation["matched"],
            inflation["nulls_without_receipt"],
            inflation["mismatches"].as_array().map_or(0, Vec::len),
            distribution["staking_reward_blocks"],
            distribution["first_staking_reward_slot"],
            distribution["last_staking_reward_slot"]
        )?;
        if let Some(v) = verifier(c, &p.window, &format!("earned_{epoch}"))? {
            writeln!(
                s,
                "## Earned epoch {epoch}, all reward rails\n\n| Rail | Authenticated received in window | Entitled | Still claimable | Audited address statuses |\n|---|---:|---:|---:|---|"
            )?;
            let inflation_total = p
                .receipts
                .iter()
                .filter(|r| r.rail == "inflation" && r.earned_epoch == Some(epoch))
                .try_fold(0u128, |a, r| {
                    Ok::<_, anyhow::Error>(a + r.lamports.parse::<u128>()?)
                })?;
            writeln!(
                s,
                "| inflation | {inflation_total} | {} | {} | {} |",
                if crate::earned::inflation_ready(c, p, epoch)? {
                    inflation_total.to_string()
                } else {
                    "unknown".into()
                },
                if crate::earned::inflation_ready(c, p, epoch)? {
                    "0"
                } else {
                    "unknown"
                },
                if crate::earned::inflation_ready(c, p, epoch)? {
                    "settled"
                } else {
                    "pending_verification"
                }
            )?;
            for rail in ["jito_mev", "bonds"] {
                let row = &v["rail_totals"][rail];
                writeln!(
                    s,
                    "| {rail} | {} | {} | {} | {} |",
                    row["received_lamports"].as_str().unwrap_or("unknown"),
                    row["entitled_lamports"].as_str().unwrap_or("unknown"),
                    row["claimable_lamports"].as_str().unwrap_or("unknown"),
                    safe(&serde_json::to_string(&v["status_counts"][rail])?)
                )?;
            }
            writeln!(
                s,
                "\nJito roots verified: {}; root mismatches: {}; claim-marker mismatches: {}. Unauthenticated live claim receipts: {}. Full allocations and proofs are pinned by `{}`. Leaf hashes bind stake pubkey and amount; unclaimed per-user attribution uses the published epoch authority metadata, which is not itself committed in the Jito leaf. Received rows also match the live owner ledger.\n",
                v["jito"]["verified_distribution_roots"],
                v["jito"]["mismatching_roots"]
                    .as_array()
                    .map_or(0, Vec::len),
                v["jito"]["claim_status_mismatches"]
                    .as_array()
                    .map_or(0, Vec::len),
                v["unauthenticated_receipts"].as_array().map_or(0, Vec::len),
                v["evidence_manifest"]["path"].as_str().unwrap_or("unknown")
            )?;
            writeln!(
                s,
                "Bonds received for older earned epochs remain in the receipt window, but do not count as earned-{epoch} income. Expected earned-{epoch} arrival is approximately slot {}; this is a historical observation, not a protocol deadline. Claimable Jito amounts are unexpired authenticated allocations; a self-service claim path is not established. Unsubmitted private Bonds leaves keep entitlement and claimable amounts unknown; complete_earned_epoch remains false unless every rail is settled or proven absent.\n\n```json\n{}\n```\n",
                crate::earned::expected_bonds_slot(epoch)?,
                serde_json::to_string_pretty(&v["receipt_totals_by_earned_epoch"])?
            )?;
            let mut examples: Vec<_> = p
                .users
                .iter()
                .filter(|u| {
                    v["users"][&u.user]["jito_mev"]["received_lamports"]
                        .as_str()
                        .is_some_and(|n| n != "0")
                })
                .collect();
            examples.sort_by_key(|u| {
                std::cmp::Reverse(
                    v["users"][&u.user]["jito_mev"]["received_lamports"]
                        .as_str()
                        .and_then(|n| n.parse::<u128>().ok())
                        .unwrap_or(0),
                )
            });
            let mut selected = Vec::new();
            if let Some(u) = examples.first() {
                selected.push(*u);
            }
            if let Some(u) = examples.get(examples.len() / 2)
                && !selected.iter().any(|x| x.user == u.user)
            {
                selected.push(*u);
            }
            if let Some(u) = examples.last()
                && !selected.iter().any(|x| x.user == u.user)
            {
                selected.push(*u);
            }
            writeln!(s, "## Example users\n")?;
            for u in selected {
                let detail = crate::earned::user(c, p, &u.user, epoch)?;
                writeln!(
                    s,
                    "Withdrawer [`{}`](https://explorer.solana.com/address/{}); receipt-window publishable: {}.\n\n| Rail | Received | Entitled | Claimable | Status |\n|---|---:|---:|---:|---|",
                    u.user, u.user, u.publishable
                )?;
                for rail in ["inflation", "jito_mev", "bonds"] {
                    let r = &detail["rails"][rail];
                    writeln!(
                        s,
                        "| {rail} | {} | {} | {} | {} |",
                        r["received_lamports"].as_str().unwrap_or("unknown"),
                        r["entitled_lamports"].as_str().unwrap_or("unknown"),
                        r["claimable_lamports"].as_str().unwrap_or("unknown"),
                        r["status"].as_str().unwrap_or("unknown")
                    )?;
                }
                if let Some(r) = v["receipts"].as_array().and_then(|rs| {
                    rs.iter()
                        .find(|r| r["user"] == u.user && r["earned_epoch"] == epoch)
                }) {
                    let sig = r["signature"].as_str().unwrap_or("");
                    writeln!(
                        s,
                        "\nExample {} receipt: [transaction `{sig}`](https://explorer.solana.com/tx/{sig}), destination `{}`, slot {}, {} lamports.\n",
                        r["rail"].as_str().unwrap_or("claim"),
                        r["stake_account"].as_str().unwrap_or(""),
                        r["received_slot"],
                        r["lamports"].as_str().unwrap_or("")
                    )?;
                }
                writeln!(
                    s,
                    "Inspect with `marinade-rewards user --db <window.sqlite> --user {} --epoch {epoch}`.\n",
                    u.user
                )?;
            }
        }
    }
    if let Some(v) = verifier(c, &p.window, "staking_ledger")? {
        writeln!(
            s,
            "## Production Portfolio ledger comparison\n\n{} / {} withdrawer addresses compared (including transit audit positions); {} differing kind/source rows; {} timing-cut users. Primary perimeter: Max Yield + exit, sorted as in the app. Raw GraphQL responses are resumably cached under `data/verifiers/staking-ledger/`, with at least 350 ms between request starts.\n",
            v["queried_users"], v["users"], v["mismatching_categories"], v["timing_cut_users"]
        )?;
        if let Some(totals) = v["kind_totals"].as_object() {
            writeln!(
                s,
                "\nGrouped API kinds (ownership crossings count as capital):\n\n| Kind | Numeric exact users | Exact away from cut | Ours | Marinade |\n|---|---:|---:|---:|---:|"
            )?;
            for (k, t) in totals {
                writeln!(
                    s,
                    "| {} | {} | {} | {} | {} |",
                    safe(k),
                    v["numeric_exact_matches_by_kind"][k].as_u64().unwrap_or(0),
                    v["exact_away_from_cut_by_kind"][k].as_u64().unwrap_or(0),
                    t["ours"].as_str().unwrap_or("unknown"),
                    t["marinade"].as_str().unwrap_or("unknown")
                )?;
            }
            writeln!(
                s,
                "\nSource-specific detail:\n\n| Kind / source | Numeric exact users | Exact away from cut | Ours | Marinade |\n|---|---:|---:|---:|---:|"
            )?;
        }
        if v["kind_totals"].is_null() {
            writeln!(
                s,
                "| Kind / source | Numeric exact users | Exact away from cut | Ours | Marinade |\n|---|---:|---:|---:|---:|"
            )?;
        }
        if let Some(totals) = v["totals"].as_object() {
            for (k, t) in totals {
                writeln!(
                    s,
                    "| {} | {} | {} | {} | {} |",
                    safe(k),
                    v["numeric_exact_matches_by_category"][k]
                        .as_u64()
                        .unwrap_or(0),
                    v["exact_away_from_cut_by_category"][k]
                        .as_u64()
                        .unwrap_or(0),
                    t["ours"].as_str().unwrap_or("unknown"),
                    t["marinade"].as_str().unwrap_or("unknown")
                )?;
            }
        }
        writeln!(
            s,
            "\nEvery mismatch, both integer values, category events, perimeter check and diagnosis: [submitted comparison evidence](evidence/{0}-ledger-compare.json). Full per-address comparisons and API watermarks remain in the local `data/verifiers/staking-ledger/{0}-comparison.json`. Receipt epoch {1}, slots {2}; timeFrom inclusive {3}, timeTo exclusive {4}. API buckets are by receipt epoch. Events within three seconds of the cut, or an API bucket extending beyond the closing slot, are flagged. The legacy v2 endpoint is frozen at epoch 773 and excluded.\n",
            p.window,
            v["receipt_epoch"],
            v["receipt_slot_range"],
            v["time_from_inclusive"],
            v["time_to_exclusive"]
        )?;
        writeln!(
            s,
            "Category mapping: {}.\n",
            v["category_mapping"].as_str().unwrap_or("not recorded")
        )?;
    }
    if let Some(v) = verifier(c, &p.window, "staking_ledger")?
        && let Some(checks) = v["perimeter_checks"].as_array()
    {
        for check in checks.iter().take(5) {
            writeln!(
                s,
                "Perimeter control `{}` outcome: {} (Max Yield alone versus Max Yield + exit).\n",
                check["user"].as_str().unwrap_or(""),
                check["which_perimeter_matches"]
                    .as_str()
                    .unwrap_or("unresolved")
            )?;
        }
    }
    if let Some(v) = verifier(c, &p.window, "staking_ledger")?
        && let Some(cases) = v["classification_examples"].as_array()
    {
        writeln!(
            s,
            "Capital classification examples: production `DEPOSIT/system_program` includes our `sponsor_in` for a Marinade-operator-funded rent reserve. These amounts are capital and do not enter earned rewards.\n"
        )?;
        for case in cases {
            let event = case["event"].as_str().unwrap_or("");
            let sig = event.split(':').next().unwrap_or("");
            writeln!(
                s,
                "- Withdrawer `{}`, account `{}`: {} lamports at slot {}, classified `{}`; [transaction](https://explorer.solana.com/tx/{sig}).",
                case["user"].as_str().unwrap_or(""),
                case["stake_account"].as_str().unwrap_or(""),
                case["lamports"].as_str().unwrap_or(""),
                case["slot"],
                case["our_kind"].as_str().unwrap_or("")
            )?;
        }
    }
    writeln!(s, "## Coverage and pending reasons\n")?;
    if outages.is_empty() {
        writeln!(
            s,
            "| Original gap | In window | Status | Loaded / produced blocks |\n|---|---|---|---:|"
        )?;
        for g in &p.gap_assessments {
            writeln!(
                s,
                "| {}–{} | {} | {} | {} / {} |",
                g["from_slot"],
                g["to_slot"],
                g["in_window"],
                g["status"].as_str().unwrap_or("unknown"),
                g["loaded_blocks"],
                g["produced_blocks"]
            )?;
        }
    } else {
        writeln!(
            s,
            "| Outage slot range | UTC bounds (adjacent observed blocks) | Missing produced blocks | Missing-height intervals |\n|---|---|---:|---:|"
        )?;
        for o in &outages {
            writeln!(
                s,
                "| {}–{} | {} → {} | {} | {} |",
                o.from_slot, o.to_slot, o.before_utc, o.after_utc, o.missing_blocks, o.intervals
            )?;
        }
        writeln!(
            s,
            "\nBrief reconnects within 1,024 slots are grouped into contiguous outage periods; some blocks inside each period were captured. UTC bounds bracket the missing data rather than assigning invented times to absent blocks. Counts come from canonical block heights, excluding skipped slots and already repaired blocks. All {} original gap assessments remain in the full proof JSON.\n",
            p.gap_assessments.len()
        )?;
    }
    let mut reasons = BTreeMap::<String, usize>::new();
    for u in &p.users {
        for r in &u.reasons {
            *reasons.entry(r.clone()).or_default() += 1;
        }
    }
    if reasons.is_empty() {
        writeln!(s, "\nNo receipt-window pending users.\n")?;
    } else {
        writeln!(s, "\n| Pending reason | Users |\n|---|---:|")?;
        for (r, n) in reasons {
            writeln!(s, "| {} | {n} |", safe(&r))?;
        }
    }
    writeln!(
        s,
        "\nOriginal gaps remain visible after repair. RPC supplies finalized transactions/rewards, not raw account writes. Unsupported raw-state effects remain pending. A zero residual alone does not pass coverage. Confirmed/finalized views exclude dead slots; snapshot finality and account replay are checked separately.\n"
    )?;
    writeln!(
        s,
        "## Reproduce and extend\n\nUse the frozen capture manifest with a **fresh** DB; then reconcile the same opening/closing labels. `determinism` performs another fresh import and an idempotent rebuild. Verifiers must match the ledger hash. Raw integer flows and journal entries are the accounting source; this API comparison never supplies missing ledger entries.\n\nTo include later receipts, take another closing snapshot, freeze the extended capture, and reconcile into a fresh database.\n"
    )?;
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::outages;

    #[test]
    fn outage_counts_exclude_skipped_slots_and_separate_long_recoveries() {
        let blocks = vec![
            (10, 1, "first".into()),
            (15, 2, "skipped leaders".into()),
            (20, 6, "reconnected".into()),
            (21, 7, "brief recovery".into()),
            (30, 10, "end first period".into()),
            (2_000, 11, "long recovery with skipped slots".into()),
            (2_005, 15, "end second period".into()),
        ];
        let result = outages(&blocks);
        assert_eq!(result.len(), 2);
        assert_eq!((result[0].from_slot, result[0].to_slot), (16, 29));
        assert_eq!((result[0].missing_blocks, result[0].intervals), (5, 2));
        assert_eq!(result[0].before_utc, "skipped leaders");
        assert_eq!(result[0].after_utc, "end first period");
        assert_eq!((result[1].from_slot, result[1].to_slot), (2_001, 2_004));
        assert_eq!(result[1].missing_blocks, 3);
    }
}
