use super::*;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserSummary {
    pub user: String,
    pub opening_lamports: String,
    pub closing_lamports: String,
    pub flows: BTreeMap<String, String>,
    pub classified_lamports: String,
    pub residual_lamports: String,
    pub reconciled: bool,
    pub publishable: bool,
    pub reasons: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub address_role: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Proof {
    #[serde(default)]
    pub gap_assessments: Vec<Value>,
    pub window: String,
    pub start_label: String,
    pub end_label: String,
    pub start_slot: u64,
    pub end_slot: u64,
    pub snapshot_cuts: BTreeMap<String, BTreeMap<String, u64>>,
    pub opening_accounts: usize,
    pub closing_accounts: usize,
    pub users: Vec<UserSummary>,
    pub stream_accounts_checked: usize,
    pub stream_mismatches: Vec<Suspense>,
    pub suspense: Vec<Suspense>,
    pub coverage_issues: Vec<String>,
    pub capture_events: Vec<Value>,
    pub ledger_hash: String,
    pub flows: Vec<Flow>,
    pub receipts: Vec<Receipt>,
    pub lineage: Vec<Lineage>,
    pub tx_conservation_errors: usize,
    pub source_status: BTreeMap<String, String>,
}
pub fn build(c: &mut Connection, start_label: &str, end_label: &str) -> Result<Proof> {
    let (a, acuts) = ingest::snapshot(c, start_label)?;
    let (b, bcuts) = ingest::snapshot(c, end_label)?;
    let amin = *acuts.values().min().context("empty opening cuts")?;
    let start = *acuts.values().max().context("empty opening cuts")?;
    let bmin = *bcuts.values().min().context("empty closing cuts")?;
    let end = *bcuts.values().max().context("empty closing cuts")?;
    ensure!(
        start < end,
        "window must have distinct increasing snapshots"
    );
    let evidence = Evidence::load(c, amin, end)?;
    let mut ae = Engine::new(a.clone(), acuts.clone(), &evidence.writes);
    ae.require_stream_writes = true;
    evidence.replay(&mut ae, amin, start)?;
    let an = ae
        .accounts
        .into_iter()
        .filter(|(_, a)| a.user().is_some())
        .collect::<BTreeMap<_, _>>();
    let mut be = Engine::new(b.clone(), bcuts.clone(), &evidence.writes);
    be.require_stream_writes = true;
    evidence.replay(&mut be, bmin, end)?;
    let bn = be
        .accounts
        .into_iter()
        .filter(|(_, a)| a.user().is_some())
        .collect::<BTreeMap<_, _>>();
    let mut opening = an.clone();
    for a in opening.values_mut() {
        a.slot = start;
    }
    let mut e = Engine::new(
        opening.clone(),
        BTreeMap::from([
            (crate::MAX_YIELD.into(), start),
            (crate::EXIT.into(), start),
        ]),
        &evidence.writes,
    );
    e.require_stream_writes = true;
    evidence.replay(&mut e, start, end)?;
    let stream = evidence.stream_end(&opening, &BTreeMap::new(), start, end);
    let keys: BTreeSet<String> = opening
        .keys()
        .chain(stream.keys())
        .chain(bn.keys())
        .cloned()
        .chain(
            e.observations
                .iter()
                .filter(|o| crate::native(&o.account.state.staker))
                .map(|o| o.account.pubkey.clone()),
        )
        .collect();
    let mut stream_mismatches = Vec::new();
    for key in &keys {
        let actual = stream.get(key);
        let expected = bn.get(key);
        let matches = match (actual, expected) {
            (Some(x), Some(y)) => x.lamports == y.lamports && x.data_b64 == y.data_b64,
            (None, None) => true,
            _ => false,
        };
        if !matches {
            let user = expected
                .or(actual)
                .map(|a| a.state.withdrawer.clone())
                .unwrap_or_default();
            stream_mismatches.push(Suspense {
                user,
                pubkey: key.clone(),
                event: "checkpoint-stream".into(),
                reason: match (actual, expected) {
                    (Some(x), Some(y)) if x.lamports == y.lamports => {
                        if x.data_b64.is_empty(){"RPC backfill recovered balance but full Stake data bytes remain unobserved; pending raw-state corroboration"}else{"stream data bytes differ from closing snapshot"}
                    }
                    (Some(_), Some(_)) => "stream lamports differ from closing snapshot",
                    (Some(_), None) => {
                        "account vanished from snapshot without captured exit/closure"
                    }
                    _ => "closing account missing from stream replay",
                }
                .into(),
                lamports: (i128::from(expected.map(|a| a.lamports).unwrap_or(0))
                    - i128::from(actual.map(|a| a.lamports).unwrap_or(0)))
                .to_string(),
            });
        }
    }
    let (mut coverage_issues, capture_events) = coverage(c, amin, end)?;
    let gap_assessments = crate::coverage::gaps(
        c,
        &an,
        &bn,
        &e.observations,
        &evidence.transactions,
        start,
        end,
    )?;
    let anonymous_native: BTreeSet<_> = e
        .observations
        .iter()
        .filter(|o| crate::native(&o.account.state.staker) && o.account.state.withdrawer.is_empty())
        .map(|o| o.account.pubkey.clone())
        .collect();
    if !anonymous_native.is_empty() {
        coverage_issues.push(format!(
            "{} Native account(s) observed without a withdrawer identity; user attribution pending",
            anonymous_native.len()
        ));
    }
    let finality = crate::finality::audit(c, amin, end)?;
    if finality["status"] != "passed" {
        coverage_issues.push(format!(
            "finality pending: {} / {} admitted slots reached captured finalized status",
            finality["finalized_slots"], finality["admitted_slots"]
        ));
    }
    let unfilled_gap = crate::coverage::has_unfilled(&gap_assessments);
    if unfilled_gap {
        coverage_issues.push("unfilled original stream gap overlaps this window; all users potentially affected and pending".into());
    }
    for cut in acuts
        .values()
        .chain(bcuts.values())
        .copied()
        .collect::<BTreeSet<_>>()
    {
        let finalized:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM raw_slots WHERE slot=?1 AND status=2) AND ?1 NOT IN dead_slots",[cut],|r|r.get(0))?;
        if !finalized {
            coverage_issues.push(format!(
                "snapshot part at {cut} lacks captured finalized status"
            ));
        }
    }
    if !ae.suspense.is_empty() || !be.suspense.is_empty() {
        coverage_issues
            .push("asynchronous snapshot normalization encountered unresolved effects".into());
    }
    if e.tx_conservation_errors > 0 {
        coverage_issues.push(format!(
            "{} transactions violate sum(post-pre)=-fee",
            e.tx_conservation_errors
        ));
    }
    let mut totals = BTreeMap::<String, (i128, i128)>::new();
    for a in an.values() {
        totals.entry(a.state.withdrawer.clone()).or_default().0 += i128::from(a.lamports);
    }
    for a in bn.values() {
        totals.entry(a.state.withdrawer.clone()).or_default().1 += i128::from(a.lamports);
    }
    for f in &e.flows {
        totals.entry(f.user.clone()).or_default();
    }
    let mut by_user = BTreeMap::<String, BTreeMap<String, i128>>::new();
    for f in &e.flows {
        *by_user
            .entry(f.user.clone())
            .or_default()
            .entry(f.kind.clone())
            .or_default() += f.lamports.parse::<i128>()?;
    }
    let mut suspense = e.suspense.clone();
    suspense.extend(stream_mismatches.clone());
    let mut users = Vec::new();
    for (user, (a, b)) in totals {
        let flows = by_user.remove(&user).unwrap_or_default();
        let classified: i128 = flows
            .iter()
            .filter(|(k, _)| k.as_str() != "unknown")
            .map(|(_, n)| *n)
            .sum();
        let residual = b - a - classified;
        let mut reasons: Vec<String> = suspense
            .iter()
            .filter(|s| s.user == user)
            .map(|s| s.reason.clone())
            .collect();
        if !coverage_issues.is_empty() {
            let reason = if unfilled_gap {
                "unfilled capture gap: missing transaction/account evidence; user pending"
                    .to_string()
            } else {
                format!(
                    "incomplete source coverage; user pending: {}",
                    coverage_issues.join("; ")
                )
            };
            reasons.push(reason.clone());
            suspense.push(Suspense {
                user: user.clone(),
                pubkey: String::new(),
                event: "coverage-gap".into(),
                reason,
                lamports: "0".into(),
            });
        }
        if residual != 0 {
            reasons.push("nonzero user conservation residual".into());
            suspense.push(Suspense {
                user: user.clone(),
                pubkey: String::new(),
                event: "user-reconciliation".into(),
                reason: "nonzero user conservation residual".into(),
                lamports: residual.to_string(),
            });
        }
        reasons.sort();
        reasons.dedup();
        let reconciled = residual == 0;
        let publishable = reconciled && reasons.is_empty() && coverage_issues.is_empty();
        users.push(UserSummary {
            user,
            opening_lamports: a.to_string(),
            closing_lamports: b.to_string(),
            flows: flows.into_iter().map(|(k, n)| (k, n.to_string())).collect(),
            classified_lamports: classified.to_string(),
            residual_lamports: residual.to_string(),
            reconciled,
            publishable,
            reasons,
            address_role: String::new(),
        });
    }
    for user in &mut users {
        if crate::identity::transit(user, &e.flows) {
            user.address_role = "transit".into();
            user.publishable = false;
        }
    }
    e.flows.sort_by(|a, b| a.key.cmp(&b.key));
    e.receipts.sort_by(|a, b| a.key.cmp(&b.key));
    // Include the 100k-account checkpoints and user positions even when a quiet window has no journals.
    let ledger_hash = crate::hash_json(&(
        start,
        end,
        &an,
        &bn,
        &e.flows,
        &e.receipts,
        &users,
        &e.observations,
    ))?;
    let proof=Proof {gap_assessments,window:format!("{start_label}--{end_label}"),start_label:start_label.into(),end_label:end_label.into(),start_slot:start,end_slot:end,snapshot_cuts:BTreeMap::from([("opening".into(),acuts),("closing".into(),bcuts)]),opening_accounts:an.len(),closing_accounts:bn.len(),users,stream_accounts_checked:keys.len(),stream_mismatches,suspense,coverage_issues,capture_events,ledger_hash,flows:e.flows.clone(),receipts:e.receipts.clone(),lineage:e.lineage.clone(),tx_conservation_errors:e.tx_conservation_errors,source_status:BTreeMap::from([("source_validator_basis".into(),"pre-credit replay state at receipt; earned-epoch delegation history is not proven; RPC DelegateStake does not reconstruct historical Stake bytes".into()),("inflation".into(),"partition completion requires independent EpochRewards evidence; closing timer alone is insufficient".into()),("jito_mev".into(),"receipt basis; earned-check separately authenticates earned epoch, published entitlements and claim markers".into()),("jito_priority_fee".into(),"receipt basis; published epoch metadata and distribution roots establish Native allocations".into()),("bonds_settlement".into(),"generic receipt rail; earned-check authenticates submitted claims; unsubmitted private leaves remain unknown".into())])};
    persist(c, &proof, &e.observations)?;
    let mut finality = finality;
    finality["ledger_hash"] = json!(proof.ledger_hash);
    crate::report::save_verifier(c, &proof.window, "finality", &finality)?;
    Ok(proof)
}

fn coverage(c: &Connection, start: u64, end: u64) -> Result<(Vec<String>, Vec<Value>)> {
    let mut issues = Vec::new();
    let mut events = Vec::new();
    let min: Option<u64> = c.query_row("SELECT MIN(slot) FROM raw_slots", [], |r| r.get(0))?;
    let max: Option<u64> = c.query_row("SELECT MAX(slot) FROM raw_slots", [], |r| r.get(0))?;
    if min.is_none_or(|s| s > start) || max.is_none_or(|s| s < end) {
        issues.push("slot stream does not span both checkpoints".into());
    }
    let mut q = c.prepare(
        "SELECT DISTINCT slot FROM raw_slots WHERE slot BETWEEN ?1 AND ?2 ORDER BY slot",
    )?;
    let slots = q
        .query_map(params![start, end], |r| r.get::<_, u64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut previous = start.saturating_sub(1);
    for slot in slots {
        if slot > previous + 1 {
            let bridged: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM canonical_blocks child JOIN canonical_blocks parent ON parent.slot=child.parent_slot WHERE child.slot=?1 AND child.parent_slot<=?2 AND child.height=parent.height+1)",params![slot,previous],|r|r.get(0))?;
            events.push(json!({"event":"numeric_slot_gap","from":previous+1,"to":slot-1,"classification":if bridged{"skipped_by_canonical_parent_and_consecutive_block_height"}else{"unexplained_missing_statuses"}}));
            if !bridged {
                issues.push(format!("missing slot statuses {}..{}; no canonical parent/height evidence of skipped slots",previous+1,slot-1));
            }
        }
        previous = slot;
    }
    if previous < end {
        issues.push(format!("missing slot statuses {}..{end}", previous + 1));
    }
    for boundary in [start, end] {
        let final_slot:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM raw_slots WHERE slot=?1 AND status=2) AND NOT EXISTS(SELECT 1 FROM dead_slots WHERE slot=?1)",[boundary],|r|r.get(0))?;
        if !final_slot {
            issues.push(format!(
                "snapshot slot {boundary} lacks captured finalized status"
            ));
        }
    }
    let missing_blocks:u64=c.query_row("SELECT COUNT(*) FROM confirmed_slots s WHERE s.slot>?1 AND s.slot<=?2 AND NOT EXISTS(SELECT 1 FROM canonical_blocks b WHERE b.slot=s.slot)",params![start,end],|r|r.get(0))?;
    if missing_blocks > 0 {
        issues.push(format!("{missing_blocks} confirmed slots lack blockMeta"));
    }
    let missing_parents:u64=c.query_row("SELECT COUNT(*) FROM canonical_blocks b WHERE b.slot>?1 AND b.slot<=?2 AND b.parent_slot>?1 AND NOT EXISTS(SELECT 1 FROM canonical_blocks p WHERE p.slot=b.parent_slot)",params![start,end],|r|r.get(0))?;
    if missing_parents > 0 {
        issues.push(format!(
            "{missing_parents} canonical block parent links missing"
        ));
    }
    let bad_parent_hashes:u64=c.query_row("SELECT COUNT(*) FROM canonical_blocks b JOIN canonical_blocks p ON p.slot=b.parent_slot WHERE b.slot>?1 AND b.slot<=?2 AND (b.height<>p.height+1 OR (json_extract(b.raw,'$.blockMeta.parentBlockhash') IS NOT NULL AND json_extract(b.raw,'$.blockMeta.parentBlockhash')<>p.blockhash))",params![start,end],|r|r.get(0))?;
    if bad_parent_hashes > 0 {
        issues.push(format!(
            "{bad_parent_hashes} canonical parent hash/height links disagree"
        ));
    }
    let duplicate_heights:u64=c.query_row("SELECT COUNT(*) FROM (SELECT height FROM canonical_blocks WHERE slot>?1 AND slot<=?2 GROUP BY height HAVING COUNT(*)>1)",params![start,end],|r|r.get(0))?;
    if duplicate_heights > 0 {
        issues.push(format!(
            "{duplicate_heights} competing confirmed block heights; canonical branch unresolved"
        ));
    }
    let conflicts: u64 = c.query_row("SELECT COUNT(*) FROM raw_conflicts", [], |r| r.get(0))?;
    if conflicts > 0 {
        issues.push(format!("{conflicts} conflicting raw identities; fork branch cannot be established from slot status alone"));
    }
    for v in ingest::raw_values(c, "raw_log", "hash")? {
        if matches!(
            v["event"].as_str(),
            Some(
                "stream_error"
                    | "reconnecting"
                    | "subscribe_failed"
                    | "subscribed"
                    | "connected"
                    | "snapshot_failed"
                    | "gap_possible"
                    | "replay_rejected"
            )
        ) {
            events.push(v);
        }
    }
    events.sort_by(|a, b| a["ts"].as_str().cmp(&b["ts"].as_str()));
    // Numeric slot status continuity is only one check. Parent links and confirmed block coverage
    // also constrain replay; the current recorder has no sequence numbers for every account/tx.
    Ok((issues, events))
}
