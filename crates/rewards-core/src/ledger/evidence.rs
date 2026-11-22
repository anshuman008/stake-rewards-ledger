use super::*;

#[derive(Clone)]
enum Event {
    Reward(u64, String, String, i128, u64),
    OtherReward(u64, String, String, u64, i128),
    Credits(u64, u64, String),
    Transaction(Transaction),
    Write(Account),
}
impl Event {
    fn position(&self, index: &BTreeMap<String, u64>) -> (u64, u64, u64, String) {
        match self {
            Self::Reward(slot, block, key, _, _) => (*slot, 0, 0, format!("{block}:{key}")),
            Self::Credits(slot, epoch, key) => (*slot, 0, 0, format!("credits:{epoch}:{key}")),
            Self::OtherReward(slot, block, key, kind, _) => {
                (*slot, 0, *kind, format!("{block}:{key}"))
            }
            Self::Transaction(t) => (t.slot, t.index * 2 + 2, 0, t.signature.clone()),
            Self::Write(a) => (
                a.slot,
                a.signature
                    .as_ref()
                    .and_then(|s| index.get(s))
                    .map(|i| i * 2 + 3)
                    .unwrap_or(if a.signature.is_none() { 1 } else { u64::MAX }),
                a.write_version,
                a.pubkey.clone(),
            ),
        }
    }
}
pub struct Evidence {
    events: Vec<Event>,
    pub writes: Vec<Account>,
    pub transactions: Vec<Transaction>,
    pub rpc_slots: BTreeSet<u64>,
    pub vote_credits: BTreeMap<(u64, String), u64>,
    reward_types: BTreeMap<(u64, String), u64>,
}
impl Evidence {
    pub fn load(c: &Connection, start: u64, end: u64) -> Result<Self> {
        let mut writes: Vec<Account> = ingest::raw_window(
            c,
            "canonical_accounts",
            "slot,write_version,pubkey",
            start,
            end,
        )?
        .iter()
        .map(Account::stream)
        .collect::<Result<_>>()?;
        writes.retain(|a| a.slot > start && a.slot <= end);
        let mut transactions: Vec<Transaction> = ingest::raw_window(
            c,
            "canonical_transactions",
            "slot,tx_index,signature",
            start,
            end,
        )?
        .iter()
        .map(Transaction::parse)
        .collect::<Result<_>>()?;
        transactions.retain(|t| t.slot > start && t.slot <= end);
        let index = transactions
            .iter()
            .map(|t| (t.signature.clone(), t.index))
            .collect();
        let mut known = ingest::native_keys(c)?;
        for t in &transactions {
            crate::rpc_normalize::observe_native(t, &mut known)?;
        }
        let mut events = Vec::new();
        let mut rpc_slots = BTreeSet::new();
        let mut q=c.prepare("SELECT DISTINCT slot FROM raw_slots WHERE json_extract(raw,'$.provenance')='rpc_backfill' AND slot IN confirmed_slots")?;
        rpc_slots.extend(
            q.query_map([], |r| r.get::<_, u64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?,
        );
        for manifest in crate::coverage::manifests(c)? {
            if let Some(slots) = manifest["completed_slots"].as_array() {
                for slot in slots {
                    rpc_slots.insert(number(slot)?);
                }
            }
        }
        let mut reward_types = BTreeMap::new();
        let mut distributions = Vec::new();
        let mut height_slots = BTreeMap::new();
        ingest::visit_window(c, "canonical_blocks", "slot", start, end, |v| {
            let b = &v["blockMeta"];
            let slot = number(&b["slot"])?;
            let height = number(&b["blockHeight"]["blockHeight"])?;
            height_slots.insert(height, slot);
            if let Some(count) = b["rewards"]["numPartitions"]["numPartitions"].as_str() {
                ensure!(
                    slot >= crate::MAINNET_SLOTS_PER_EPOCH,
                    "partition rewards cannot precede the first earned epoch"
                );
                distributions.push((
                    slot / crate::MAINNET_SLOTS_PER_EPOCH - 1,
                    text(&b["parentBlockhash"])?.to_owned(),
                    count.parse::<usize>()?,
                    height,
                ));
            }
            if v["provenance"] == "rpc_backfill" {
                rpc_slots.insert(number(&b["slot"])?);
            }
            for r in array(&b["rewards"]["rewards"])? {
                let key = text(&r["pubkey"])?;
                if !known.contains(key) {
                    continue;
                }
                let kind = number(&r["rewardType"])?;
                if kind == 3 || kind == 5 {
                    ensure!(
                        slot >= crate::MAINNET_SLOTS_PER_EPOCH,
                        "inflation reward slot cannot precede the first earned epoch"
                    );
                    reward_types.insert((slot, key.into()), kind);
                    events.push(Event::Reward(
                        number(&b["slot"])?,
                        text(&b["blockhash"])?.into(),
                        key.into(),
                        signed(&r["lamports"])?,
                        number(&r["postBalance"])?,
                    ));
                } else {
                    events.push(Event::OtherReward(
                        number(&b["slot"])?,
                        text(&b["blockhash"])?.into(),
                        text(&r["pubkey"])?.into(),
                        kind,
                        signed(&r["lamports"])?,
                    ));
                }
            }
            Ok(())
        })?;
        let mut q = c.prepare("SELECT epoch,vote,credits FROM epoch_vote_credits")?;
        let mut vote_credits = BTreeMap::new();
        for row in q.query_map([], |r| {
            Ok((
                r.get::<_, u64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })? {
            let (epoch, vote, credits) = row?;
            vote_credits.insert((epoch, vote), credits.parse()?);
        }
        for (epoch, seed, parts, height) in distributions {
            let paid: BTreeSet<_> = events
                .iter()
                .filter_map(|e| {
                    if let Event::Reward(s, _, k, _, _) = e {
                        (*s / crate::MAINNET_SLOTS_PER_EPOCH == epoch + 1).then_some(k.clone())
                    } else {
                        None
                    }
                })
                .collect();
            for key in known.difference(&paid) {
                let partition = crate::inflation::partition(&seed, parts, key)?;
                if let Some(slot) = height_slots.get(&(height + 1 + partition as u64)) {
                    events.push(Event::Credits(*slot, epoch, key.clone()));
                }
            }
        }
        events.extend(transactions.iter().cloned().map(Event::Transaction));
        events.extend(writes.iter().cloned().map(Event::Write));
        events.sort_by_key(|e| e.position(&index));
        Ok(Self {
            events,
            writes,
            transactions,
            rpc_slots,
            vote_credits,
            reward_types,
        })
    }
    pub fn replay(&self, e: &mut Engine, start: u64, end: u64) -> Result<()> {
        e.rpc_slots = self.rpc_slots.clone();
        for event in &self.events {
            let slot = match event {
                Event::Reward(s, ..) => *s,
                Event::OtherReward(s, ..) => *s,
                Event::Credits(s, ..) => *s,
                Event::Transaction(t) => t.slot,
                Event::Write(a) => a.slot,
            };
            if slot <= start || slot > end {
                continue;
            }
            match event {
                Event::Reward(s, b, k, a, p) => {
                    e.reward_kind(
                        (*s, b, k, *a, *p),
                        *self.reward_types.get(&(*s, k.clone())).unwrap_or(&3),
                    )?;
                    if self.rpc_slots.contains(s)
                        && let Some(account) = e.accounts.get_mut(k)
                    {
                        if let Some(d) = account.state.delegation.as_ref()
                            && let Some(credits) = self
                                .vote_credits
                                .get(&(s / crate::MAINNET_SLOTS_PER_EPOCH - 1, d.voter.clone()))
                            && let Ok(amount) = u64::try_from(*a)
                            && let Ok(data) =
                                decode::inflation_data(&account.data_b64, amount, *credits)
                        {
                            account.state = decode::stake_state(&decode::bytes(&data)?)?;
                            account.data_b64 = data;
                            account.slot = *s;
                            e.observations.push(StateObservation {
                                account: account.clone(),
                                generation: *e.generations.get(k).unwrap_or(&0),
                                position: format!("{s}:runtime:{b}:rpc_reward_reconstruction"),
                                closed: false,
                            });
                        } else {
                            e.issue(&format!("runtime:{b}:{k}:3"),k,"missing independent vote credits or unsupported Stake data for RPC reward state replay",0);
                        }
                    }
                }
                Event::Credits(slot, epoch, key) => {
                    if !e.skip(key, *slot)
                        && let Some(account) = e.accounts.get_mut(key)
                        && self.advance_credits(account, *epoch)?
                    {
                        account.slot = *slot;
                        e.observations.push(StateObservation {
                            account: account.clone(),
                            generation: *e.generations.get(key).unwrap_or(&0),
                            position: format!(
                                "{slot}:credits_only:epoch{epoch}:protocol_reconstruction"
                            ),
                            closed: false,
                        });
                    }
                }
                Event::OtherReward(s, b, k, kind, amount) => {
                    if !e.skip(k, *s) && e.accounts.get(k).and_then(Account::user).is_some() {
                        e.issue(&format!("runtime:{b}:{k}:{kind}"),k,&format!("unsupported runtime rewardType {kind}; never classified as inflation"),*amount);
                    }
                }
                Event::Transaction(t) => e
                    .transaction_or_pending(t)
                    .with_context(|| format!("transaction {} at {}", t.signature, t.slot))?,
                Event::Write(a) => e.write(a),
            }
        }
        Ok(())
    }
    /// Independent stream proof: apply raw writes, and tx-only tombstones / authority exits.
    /// Surviving native accounts MUST have matching raw bytes; tx deltas cannot repair missing writes.
    pub fn stream_end(
        &self,
        opening: &BTreeMap<String, Account>,
        cuts: &BTreeMap<String, u64>,
        start: u64,
        end: u64,
    ) -> BTreeMap<String, Account> {
        let mut result = opening.clone();
        for event in &self.events {
            match event {
                Event::Write(a)
                    if a.slot > start
                        && a.slot <= end
                        && a.slot > *cuts.get(&a.state.staker).unwrap_or(&start) =>
                {
                    result.insert(a.pubkey.clone(), a.clone());
                }
                Event::Transaction(t) if t.slot > start && t.slot <= end => {
                    if t.provenance == "rpc_backfill" {
                        for (i, key) in t.keys.iter().enumerate() {
                            if let Some(a) = result.get_mut(key) {
                                let mutation = t.instructions.iter().any(|ix| {
                                    ix.program == crate::STAKE
                                        && ix.accounts.iter().take(2).any(|k| k == key)
                                        && !matches!(
                                            decode::stake_instruction(&ix.data),
                                            Ok(S::GetMinimumDelegation)
                                        )
                                });
                                a.lamports = t.post[i];
                                if mutation {
                                    a.data_b64.clear();
                                }
                            }
                        }
                    }
                    for (i, key) in t.keys.iter().enumerate() {
                        if t.post[i] == 0 {
                            result.remove(key);
                        }
                    }
                    for ix in &t.instructions {
                        if ix.program == crate::STAKE
                            && let Ok(S::Authorize {
                                authority: Some(new),
                                withdrawer: false,
                                ..
                            }) = decode::stake_instruction(&ix.data)
                            && !crate::native(&new)
                            && let Some(key) = ix.accounts.first()
                        {
                            result.remove(key);
                        }
                        if ix.program == crate::STAKE
                            && let Ok(S::Authorize {
                                authority: None,
                                withdrawer: false,
                                checked: true,
                            }) = decode::stake_instruction(&ix.data)
                        {
                            let i = if ix
                                .accounts
                                .iter()
                                .take(3)
                                .any(|k| k == "SysvarC1ock11111111111111111111111111111111")
                            {
                                3
                            } else {
                                2
                            };
                            if let (Some(key), Some(new)) =
                                (ix.accounts.first(), ix.accounts.get(i))
                                && !crate::native(new)
                            {
                                result.remove(key);
                            }
                        }
                    }
                }
                Event::Reward(slot, _, key, amount, post)
                    if *slot > start && *slot <= end && self.rpc_slots.contains(slot) =>
                {
                    if let Some(a) = result.get_mut(key) {
                        let expected = i128::from(a.lamports) + amount;
                        if let Ok(amount) = u64::try_from(i128::from(a.lamports) + amount) {
                            a.lamports = amount;
                        }
                        let credits = a
                            .state
                            .delegation
                            .as_ref()
                            .and_then(|d| {
                                self.vote_credits.get(&(
                                    slot / crate::MAINNET_SLOTS_PER_EPOCH - 1,
                                    d.voter.clone(),
                                ))
                            })
                            .copied();
                        if expected == i128::from(*post)
                            && let (Some(credits), Ok(amount)) = (credits, u64::try_from(*amount))
                            && let Ok(data) = decode::inflation_data(&a.data_b64, amount, credits)
                        {
                            a.state = decode::stake_state(
                                &decode::bytes(&data).expect("inflation_data returns base64 encoded bytes"),
                            )
                            .expect("inflation_data validated the Stake state before patching fixed fields");
                            a.data_b64 = data;
                        } else {
                            a.data_b64.clear();
                        }
                    }
                }
                Event::Credits(slot, epoch, key) if *slot > start && *slot <= end => {
                    if let Some(a) = result.get_mut(key) {
                        let _ = self.advance_credits(a, *epoch);
                    }
                }
                _ => {}
            }
        }
        result.retain(|_, a| a.user().is_some());
        result
    }

    fn advance_credits(&self, a: &mut Account, epoch: u64) -> Result<bool> {
        if let Some(d) = a.state.delegation.as_ref()
            && d.stake > 0
            && d.activation_epoch <= epoch
            && d.deactivation_epoch >= epoch
            && let Some(credits) = self.vote_credits.get(&(epoch, d.voter.clone()))
            && *credits > d.credits_observed
        {
            let data = decode::inflation_data(&a.data_b64, 0, *credits)?;
            a.state = decode::stake_state(&decode::bytes(&data)?)?;
            a.data_b64 = data;
            return Ok(true);
        }
        Ok(false)
    }
    /// Validate the protocol byte patch against captured writes, independently of checkpoint B.
    pub fn reward_byte_validation(
        &self,
        opening: &BTreeMap<String, Account>,
        start: u64,
        end: u64,
    ) -> Result<Value> {
        let mut states = opening.clone();
        let mut predicted = BTreeMap::new();
        let mut checked = 0usize;
        let mut positive = 0usize;
        let mut zero_updates = 0usize;
        let mut positive_writes = 0usize;
        let mut credits_writes = 0usize;
        let mut mismatches = Vec::new();
        let mut missing = 0usize;
        let mut unchanged = 0usize;
        let mut unpredicted = Vec::new();
        for event in &self.events {
            match event {
                Event::Reward(slot, _, key, amount, post) if *slot > start && *slot <= end => {
                    positive += 1;
                    if let Some(a) = states.get_mut(key)
                        && let Some(d) = a.state.delegation.as_ref()
                        && let Some(credits) = self
                            .vote_credits
                            .get(&(slot / crate::MAINNET_SLOTS_PER_EPOCH - 1, d.voter.clone()))
                        && let Ok(amount) = u64::try_from(*amount)
                        && let Ok(data) = decode::inflation_data(&a.data_b64, amount, *credits)
                    {
                        predicted.insert((*slot, key.clone()), (data.clone(), *post));
                        a.state = decode::stake_state(&decode::bytes(&data)?)?;
                        a.data_b64 = data;
                        a.lamports = *post;
                    } else {
                        missing += 1;
                    }
                }
                Event::Credits(slot, epoch, key) if *slot > start && *slot <= end => {
                    if let Some(a) = states.get_mut(key)
                        && self.advance_credits(a, *epoch)?
                    {
                        zero_updates += 1;
                        predicted.insert((*slot, key.clone()), (a.data_b64.clone(), a.lamports));
                    }
                }
                Event::Write(a) if a.slot > start && a.slot <= end => {
                    if a.signature.is_none() {
                        if let Some((data, post)) = predicted.get(&(a.slot, a.pubkey.clone())) {
                            checked += 1;
                            if self.reward_types.contains_key(&(a.slot, a.pubkey.clone())) {
                                positive_writes += 1;
                            } else {
                                credits_writes += 1;
                            }
                            if *data != a.data_b64 || *post != a.lamports {
                                mismatches.push(json!({"pubkey":a.pubkey,"slot":a.slot,"data_equal":*data==a.data_b64,"balance_equal":*post==a.lamports}));
                            }
                        } else if states.get(&a.pubkey).is_some_and(|before| {
                            before.data_b64 == a.data_b64 && before.lamports == a.lamports
                        }) {
                            unchanged += 1;
                            checked += 1;
                        } else {
                            unpredicted.push(json!({"pubkey":a.pubkey,"slot":a.slot}));
                        }
                    }
                    states.insert(a.pubkey.clone(), a.clone());
                }
                _ => {}
            }
        }
        Ok(
            json!({"captured_no_signature_writes_checked":checked,"byte_or_balance_mismatches":mismatches,"reward_predictions_without_independent_credits_or_state":missing,"predicted_positive_or_credits_only_states":predicted.len(),"positive_reward_states":positive,"credits_only_state_updates":zero_updates,"captured_positive_reward_writes":positive_writes,"captured_credits_only_writes":credits_writes,"positive_states_without_captured_writes":positive.saturating_sub(positive_writes),"credits_only_states_without_captured_writes":zero_updates.saturating_sub(credits_writes),"unchanged_no_signature_writes":unchanged,"unpredicted_no_signature_writes":unpredicted,"method":"patch pre-reward StakeStateV2 delegation.stake += reward lamports, credits_observed = independent finalized vote epochCredits; compare all bytes against captured no-signature writes. Checkpoint B never supplies the patch."}),
        )
    }
}
