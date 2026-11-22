use super::*;

struct Funding {
    source: Option<String>,
    lamports: i128,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Flow {
    pub key: String,
    pub event: String,
    pub slot: u64,
    pub user: String,
    pub pubkey: String,
    pub kind: String,
    pub lamports: String,
    pub evidence: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payer: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Suspense {
    pub user: String,
    pub pubkey: String,
    pub event: String,
    pub reason: String,
    pub lamports: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub key: String,
    pub event: String,
    pub user: String,
    pub pubkey: String,
    pub rail: String,
    pub source_validator: Option<String>,
    pub earned_epoch: Option<u64>,
    pub received_slot: u64,
    pub lamports: String,
    pub attribution: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lineage {
    pub event: String,
    pub kind: String,
    pub src: String,
    pub src_generation: u64,
    pub dst: String,
    pub dst_generation: u64,
    pub lamports: String,
    pub slot: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateObservation {
    pub account: Account,
    pub generation: u64,
    pub position: String,
    pub closed: bool,
}
#[derive(Default)]
pub struct Engine {
    pub accounts: BTreeMap<String, Account>,
    pub flows: Vec<Flow>,
    pub suspense: Vec<Suspense>,
    pub receipts: Vec<Receipt>,
    pub lineage: Vec<Lineage>,
    pub observations: Vec<StateObservation>,
    pub generations: BTreeMap<String, u64>,
    pub tx_conservation_errors: usize,
    pub require_stream_writes: bool,
    // Fixed bootstrap positions: never use an account's last write to skip a later tx in the same slot.
    cuts: BTreeMap<String, u64>,
    group_cuts: BTreeMap<String, u64>,
    post_states: BTreeMap<(String, String), Account>,
    receipt_keys: BTreeSet<String>,
    last_closed: BTreeMap<String, bool>,
    historical_owners: BTreeMap<String, String>,
    runtime_writes: BTreeSet<(u64, String)>,
    pub rpc_slots: BTreeSet<u64>,
    current_rpc: bool,
}
impl Engine {
    pub fn new(
        accounts: BTreeMap<String, Account>,
        group_cuts: BTreeMap<String, u64>,
        writes: &[Account],
    ) -> Self {
        let cuts = accounts.iter().map(|(k, a)| (k.clone(), a.slot)).collect();
        let mut e = Self {
            accounts,
            cuts,
            group_cuts,
            ..Self::default()
        };
        for a in writes {
            if let Some(sig) = &a.signature {
                // Last write in a transaction is the final state.
                e.post_states
                    .insert((sig.clone(), a.pubkey.clone()), a.clone());
            }
            if a.signature.is_none() {
                e.runtime_writes.insert((a.slot, a.pubkey.clone()));
            }
        }
        for a in e.accounts.values() {
            if let Some(user) = a.user() {
                e.historical_owners.insert(a.pubkey.clone(), user.into());
            }
            e.observations.push(StateObservation {
                account: a.clone(),
                generation: 0,
                position: format!("{}:snapshot", a.slot),
                closed: false,
            });
        }
        e
    }
    pub(super) fn skip(&self, key: &str, slot: u64) -> bool {
        self.cuts.get(key).is_some_and(|s| slot <= *s)
    }
    #[allow(clippy::too_many_arguments)] // Each evidence-backed posting carries an explicit position and owner.
    fn emit(
        &mut self,
        key: &str,
        user: &str,
        pubkey: &str,
        kind: &str,
        amount: i128,
        slot: u64,
        evidence: &str,
    ) {
        if amount == 0 {
            return;
        }
        self.flows.push(Flow {
            key: format!("{key}:{pubkey}:{user}:{kind}"),
            event: key.into(),
            slot,
            user: user.into(),
            pubkey: pubkey.into(),
            kind: kind.into(),
            lamports: amount.to_string(),
            payer: None,
            evidence: if self.current_rpc
                || (key.starts_with("runtime:") && self.rpc_slots.contains(&slot))
            {
                format!("rpc_backfill: {evidence}; no account-write data is available from RPC")
            } else {
                evidence.into()
            },
        });
    }
    pub(super) fn issue(&mut self, key: &str, pubkey: &str, reason: &str, amount: i128) {
        let user = self
            .accounts
            .get(pubkey)
            .map(|a| a.state.withdrawer.clone())
            .filter(|s| !s.is_empty())
            .or_else(|| self.historical_owners.get(pubkey).cloned())
            .unwrap_or_default();
        self.suspense.push(Suspense {
            user,
            pubkey: pubkey.into(),
            event: key.into(),
            reason: reason.into(),
            lamports: amount.to_string(),
        });
    }
    fn unknown(&mut self, key: &str, pubkey: &str, amount: i128, slot: u64, reason: &str) {
        if let Some(user) = self
            .accounts
            .get(pubkey)
            .and_then(|a| a.user())
            .map(str::to_owned)
        {
            self.emit(key, &user, pubkey, "unknown", amount, slot, reason);
            self.issue(key, pubkey, reason, amount);
        }
    }
    #[allow(clippy::too_many_arguments)] // Entry cause distinguishes authority changes from initialization/prefunding.
    fn boundary(
        &mut self,
        key: &str,
        before: Option<Account>,
        after: &Account,
        funding: Option<&Funding>,
        product_entry: bool,
        slot: u64,
    ) {
        let old = before.as_ref().and_then(Account::user);
        let new = after.user();
        if after.lamports > 0 {
            let mut a = after.clone();
            a.slot = slot;
            self.observe(a, format!("{slot}:{key}:authority"));
        }
        if old == new {
            return;
        }
        let rotated = before.as_ref().is_some_and(|a| {
            !a.state.withdrawer.is_empty() && a.state.withdrawer != after.state.withdrawer
        });
        if let Some(user) = old {
            self.emit(
                key,
                user,
                &after.pubkey,
                if rotated {
                    "ownership_out"
                } else {
                    "product_out"
                },
                -i128::from(after.lamports),
                slot,
                "decoded authority/product boundary at contemporaneous tx balance",
            );
        }
        if let Some(user) = new {
            let kind = if rotated {
                "ownership_in"
            } else if product_entry
                && before.as_ref().is_some_and(|a| {
                    !a.state.withdrawer.is_empty() && a.state.withdrawer == after.state.withdrawer
                })
            {
                "product_in"
            } else if funding.is_some_and(|f| {
                f.source.is_none()
                    || f.lamports > i128::from(after.lamports)
                    || (f.source.as_deref() != Some(user)
                        && f.lamports != i128::from(after.lamports))
            }) {
                self.issue(key,&after.pubkey,"ambiguous prefunding before Native entry; capital/sponsorship attribution pending",i128::from(after.lamports));
                "unknown"
            } else if funding.is_some_and(|f| {
                f.source
                    .as_deref()
                    .is_some_and(|payer| payer != user && crate::operators::sponsor(payer))
            }) {
                "sponsor_in"
            } else {
                "deposit_in"
            };
            self.emit(
                key,
                user,
                &after.pubkey,
                kind,
                i128::from(after.lamports),
                slot,
                "decoded authority/product boundary at contemporaneous tx balance",
            );
            if matches!(kind, "deposit_in" | "sponsor_in")
                && let Some(payer) = funding.and_then(|f| f.source.clone())
                && let Some(flow) = self
                    .flows
                    .last_mut()
                    .filter(|f| f.event == key && f.pubkey == after.pubkey && f.kind == kind)
            {
                flow.payer = Some(payer);
            }
        }
    }
    fn observe(&mut self, a: Account, position: String) {
        if let Some(user) = a.user() {
            self.historical_owners.insert(a.pubkey.clone(), user.into());
        }
        let was_closed = self.last_closed.get(&a.pubkey).copied().unwrap_or(false);
        if was_closed && a.lamports > 0 {
            *self.generations.entry(a.pubkey.clone()).or_default() += 1;
        }
        let generation = *self.generations.entry(a.pubkey.clone()).or_default();
        self.last_closed.insert(a.pubkey.clone(), a.lamports == 0);
        self.observations.push(StateObservation {
            closed: a.lamports == 0,
            account: a.clone(),
            generation,
            position,
        });
        self.accounts.insert(a.pubkey.clone(), a);
    }
    fn ensure_account(
        &mut self,
        key: &str,
        t: &Transaction,
        balances: &BTreeMap<String, u64>,
        infer_post: bool,
    ) {
        if self.accounts.contains_key(key) {
            return;
        }
        let mut a = if infer_post {
            self.post_states
                .get(&(t.signature.clone(), key.into()))
                .cloned()
                .unwrap_or_else(|| blank(key, t.slot))
        } else {
            blank(key, t.slot)
        };
        // A post-write can prove the withdrawer, but cannot prove old product membership.
        a.state.staker.clear();
        a.state.delegation = None;
        a.lamports = *balances.get(key).unwrap_or(&0);
        self.accounts.insert(key.into(), a);
    }
    /// A successful Bonds claim authenticates the destination authority pair. A matching
    /// raw post-write corroborates it even if creation happened in a capture gap.
    /// Bootstrap only attribution metadata; pre-state bytes and principal remain unknown.
    fn bootstrap_bond_recipient(
        &mut self,
        t: &Transaction,
        claim_ix: &Instruction,
        recipient: &str,
        balances: &BTreeMap<String, u64>,
    ) -> Result<()> {
        if self.accounts.contains_key(recipient) || self.skip(recipient, t.slot) {
            return Ok(());
        }
        let Some(post) = self
            .post_states
            .get(&(t.signature.clone(), recipient.into()))
        else {
            return Ok(());
        };
        let claim = crate::history::claim_proof(claim_ix)?
            .context("Bonds claim proof for first-seen destination")?;
        if claim.rail != "bonds_settlement"
            || claim.claimant != recipient
            || claim.staker.as_deref() != Some(&post.state.staker)
            || claim.withdrawer.as_deref() != Some(&post.state.withdrawer)
            || !crate::native(&post.state.staker)
        {
            return Ok(());
        }
        let index = t
            .keys
            .iter()
            .position(|key| key == recipient)
            .context("Bonds destination in transaction keys")?;
        if i128::from(t.post[index]) - i128::from(t.pre[index]) != claim.amount.parse::<i128>()? {
            return Ok(());
        }
        let mut before = blank(recipient, t.slot);
        before.lamports = *balances
            .get(recipient)
            .context("first-seen Bonds destination pre-balance")?;
        before.state.staker = post.state.staker.clone();
        before.state.withdrawer = post.state.withdrawer.clone();
        before.state.variant = 1;
        self.observe(
            before,
            format!("{}:{}:inferred_bonds_authorities", t.slot, t.signature),
        );
        let event = format!("{}:{}:unknown_prior_principal", t.signature, claim_ix.path);
        self.unknown(&event,recipient,i128::from(t.pre[index]),t.slot,"Native authorities proven by Bonds claim and matching raw post-write; creation/authorization history and prior principal remain unknown");
        self.issue(&event,recipient,"first-seen Bonds destination has no observed full pre-state or creation history; only the reward credit is classified",0);
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn transfer(
        &mut self,
        event: &str,
        src: &str,
        dst: &str,
        amount: u64,
        rail: Option<&str>,
        sibling: bool,
        slot: u64,
        balances: &mut BTreeMap<String, u64>,
    ) -> Result<()> {
        let source = *balances
            .get(src)
            .context("transfer source missing from transaction")?;
        let destination = *balances
            .get(dst)
            .context("transfer destination missing from transaction")?;
        // System self-transfers are legal no-ops, including real captured transactions.
        if src == dst {
            ensure!(source >= amount, "self transfer exceeds source balance");
            return Ok(());
        }
        let new_src = source
            .checked_sub(amount)
            .context("instruction exceeds source balance")?;
        let new_dst = destination
            .checked_add(amount)
            .context("destination balance overflow")?;
        let old_user = self
            .accounts
            .get(src)
            .and_then(Account::user)
            .map(str::to_owned);
        let new_user = self
            .accounts
            .get(dst)
            .filter(|a| crate::native(&a.state.staker) && !a.state.withdrawer.is_empty())
            .map(|a| a.state.withdrawer.clone());
        ensure!(
            !sibling || old_user.is_none() || new_user.is_none() || old_user == new_user,
            "successful sibling stake instruction conflicts with tracked authority metadata"
        );
        let internal = old_user.is_some() && old_user == new_user;
        if !self.skip(src, slot)
            && let Some(user) = &old_user
        {
            self.emit(
                event,
                user,
                src,
                if internal {
                    "internal"
                } else if sibling {
                    "perimeter_out"
                } else {
                    "withdrawal_out"
                },
                -i128::from(amount),
                slot,
                "decoded instruction; constrained by transaction pre/post balances",
            );
        }
        if !self.skip(dst, slot)
            && let Some(user) = &new_user
        {
            let kind = if internal {
                "internal"
            } else if sibling {
                "perimeter_in"
            } else if let Some(rail) = rail {
                rail
            } else if src != user && crate::operators::sponsor(src) {
                "sponsor_in"
            } else {
                "deposit_in"
            };
            self.emit(
                event,
                user,
                dst,
                kind,
                i128::from(amount),
                slot,
                "decoded instruction; constrained by transaction pre/post balances",
            );
            if matches!(kind, "deposit_in" | "sponsor_in")
                && let Some(flow) = self
                    .flows
                    .last_mut()
                    .filter(|f| f.event == event && f.pubkey == dst && f.kind == kind)
            {
                flow.payer = Some(src.into());
            }
        }
        balances.insert(src.into(), new_src);
        balances.insert(dst.into(), new_dst);
        for (key, amount) in [(src, new_src), (dst, new_dst)] {
            if !self.skip(key, slot)
                && let Some(a) = self.accounts.get_mut(key)
            {
                a.lamports = amount;
            }
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn receipt(
        &mut self,
        key: String,
        event: &str,
        recipient: &str,
        rail: &str,
        amount: u64,
        slot: u64,
        earned_epoch: Option<u64>,
    ) {
        if self.skip(recipient, slot) {
            return;
        }
        if let Some(a) = self.accounts.get(recipient)
            && let Some(user) = a.user()
        {
            if !self.receipt_keys.insert(key.clone()) {
                self.issue(
                    event,
                    recipient,
                    "duplicate financial receipt identity",
                    i128::from(amount),
                );
                return;
            }
            self.receipts.push(Receipt {key,event:event.into(),user:user.into(),pubkey:recipient.into(),rail:rail.into(),source_validator:if rail=="inflation" {a.state.delegation.as_ref().map(|d|d.voter.clone())} else {None},earned_epoch,received_slot:slot,lamports:amount.to_string(),attribution:if rail=="inflation" {"validator observed at receipt; capture does not prove pre-capture delegation history"} else {"rail proven; earned epoch and source validator unresolved without distribution/settlement account evidence"}.into()});
        } else if self.historical_owners.contains_key(recipient) {
            self.issue(event,recipient,"claim credited a historical closed/non-native address; outside the stake perimeter, recovery review required",i128::from(amount));
        }
    }
    pub fn reward(
        &mut self,
        slot: u64,
        block: &str,
        key: &str,
        amount: i128,
        post: u64,
    ) -> Result<()> {
        self.reward_kind((slot, block, key, amount, post), 3)
    }
    pub(super) fn reward_kind(
        &mut self,
        input: (u64, &str, &str, i128, u64),
        kind: u64,
    ) -> Result<()> {
        let (slot, block, key, amount, post) = input;
        if self.skip(key, slot) {
            return Ok(());
        }
        if let Some(a) = self.accounts.get(key).cloned() {
            if let Some(user) = a.user() {
                let event = format!("runtime:{block}:{key}:{kind}");
                if self.require_stream_writes
                    && !self.rpc_slots.contains(&slot)
                    && !self.runtime_writes.contains(&(slot, key.into()))
                {
                    self.issue(
                        &event,
                        key,
                        "runtime inflation credit lacks matching no-signature raw account write",
                        amount,
                    );
                }
                self.emit(
                    &event,
                    user,
                    key,
                    "inflation",
                    amount,
                    slot,
                    "blockMeta inflation rewardType=3 (Staking) or 5 (DeactivatedStake); original type retained in event identity",
                );
                if amount >= 0 {
                    self.receipt(
                        event.clone(),
                        &event,
                        key,
                        "inflation",
                        u64::try_from(amount)?,
                        slot,
                        (slot / crate::MAINNET_SLOTS_PER_EPOCH).checked_sub(1),
                    );
                }
                let expected = i128::from(a.lamports) + amount;
                if expected != i128::from(post) {
                    self.issue(
                        &event,
                        key,
                        "runtime reward postBalance disagrees with predicted pre-credit balance",
                        i128::from(post) - expected,
                    );
                }
            }
            let mut a = a;
            a.lamports = u64::try_from(i128::from(a.lamports) + amount)?;
            self.accounts.insert(key.into(), a);
        }
        Ok(())
    }
    pub fn write(&mut self, a: &Account) {
        if self.skip(&a.pubkey, a.slot)
            || (!self.accounts.contains_key(&a.pubkey)
                && self
                    .group_cuts
                    .get(&a.state.staker)
                    .is_some_and(|s| a.slot <= *s))
        {
            return;
        }
        let event = format!("write:{}:{}:{}", a.pubkey, a.slot, a.write_version);
        if let Some(old) = self.accounts.get(&a.pubkey).cloned() {
            if old.lamports != a.lamports {
                self.unknown(
                    &event,
                    &a.pubkey,
                    i128::from(a.lamports) - i128::from(old.lamports),
                    a.slot,
                    "account write lacks matching decoded transaction/reward balance effect",
                );
            }
            if old.user() != a.user() && a.lamports > 0 {
                if old.user().is_none() && a.user().is_some() {
                    self.accounts.insert(a.pubkey.clone(), a.clone());
                    self.unknown(&event,&a.pubkey,i128::from(a.lamports),a.slot,"Native withdrawer first resolved by raw state; entry history and principal attribution remain unknown");
                }
                self.issue(
                    &event,
                    &a.pubkey,
                    "authority/product transition missing decoded instruction",
                    0,
                );
            }
        } else if a.user().is_some() {
            self.accounts.insert(a.pubkey.clone(), a.clone());
            self.unknown(
                &event,
                &a.pubkey,
                i128::from(a.lamports),
                a.slot,
                "account entered stream without captured creation/authorization history",
            );
        }
        self.observe(a.clone(), event);
    }
    /// Keep an unsupported live transaction pending, without retaining partially booked flows.
    /// Only its touched keys are checkpointed; a whole-perimeter clone per transaction is avoided.
    pub fn transaction_or_pending(&mut self, t: &Transaction) -> Result<()> {
        let states = t
            .keys
            .iter()
            .map(|k| {
                (
                    k.clone(),
                    (
                        self.accounts.get(k).cloned(),
                        self.generations.get(k).copied(),
                        self.last_closed.get(k).copied(),
                        self.historical_owners.get(k).cloned(),
                    ),
                )
            })
            .collect::<Vec<_>>();
        let lengths = (
            self.flows.len(),
            self.suspense.len(),
            self.receipts.len(),
            self.lineage.len(),
            self.observations.len(),
        );
        if let Err(error) = self.transaction(t) {
            fn restore<T>(map: &mut BTreeMap<String, T>, key: &str, value: Option<T>) {
                if let Some(value) = value {
                    map.insert(key.into(), value);
                } else {
                    map.remove(key);
                }
            }
            for receipt in self.receipts.drain(lengths.2..) {
                self.receipt_keys.remove(&receipt.key);
            }
            self.flows.truncate(lengths.0);
            self.suspense.truncate(lengths.1);
            self.lineage.truncate(lengths.3);
            self.observations.truncate(lengths.4);
            for (key, (account, generation, closed, owner)) in states {
                restore(&mut self.accounts, &key, account);
                restore(&mut self.generations, &key, generation);
                restore(&mut self.last_closed, &key, closed);
                restore(&mut self.historical_owners, &key, owner);
            }
            self.current_rpc = t.provenance == "rpc_backfill";
            let reason =
                format!("unsupported transaction replay; partial postings rolled back: {error:#}");
            for (i, key) in t.keys.iter().enumerate() {
                if self.skip(key, t.slot) {
                    continue;
                }
                let previous = self.accounts.get(key).cloned();
                let after = self
                    .post_states
                    .get(&(t.signature.clone(), key.clone()))
                    .cloned();
                if previous.as_ref().and_then(Account::user).is_none()
                    && after.as_ref().and_then(Account::user).is_none()
                {
                    continue;
                }
                // The observed postBalance anchors the next transaction; its delta remains unknown.
                if let Some(before) = previous.as_ref() {
                    self.unknown(
                        &format!("{}:unsupported:{key}", t.signature),
                        key,
                        i128::from(t.post[i]) - i128::from(before.lamports),
                        t.slot,
                        &reason,
                    );
                }
                let mut account = after
                    .or(previous)
                    .context("touched Native account has a before or after state")?;
                self.accounts.insert(key.clone(), account.clone());
                self.issue(&format!("{}:unsupported", t.signature), key, &reason, 0);
                account.lamports = t.post[i];
                account.slot = t.slot;
                if account.lamports == 0 {
                    account.state = decode::StakeState::default();
                    account.data_b64.clear();
                }
                self.observe(account, format!("{}:{}:unsupported_post", t.slot, t.index));
            }
            self.current_rpc = false;
        }
        Ok(())
    }
    pub fn transaction(&mut self, t: &Transaction) -> Result<()> {
        if t.failed {
            return Ok(());
        }
        let observed_sum: i128 = t
            .pre
            .iter()
            .zip(&t.post)
            .map(|(a, b)| i128::from(*b) - i128::from(*a))
            .sum();
        if observed_sum != -i128::from(t.fee) {
            self.tx_conservation_errors += 1;
        }
        // The subscription includes every mainnet Stake tx. Only simulate lifecycle state for
        // this perimeter; unrelated application programs can directly mutate arbitrary lamports.
        let relevant = t.keys.iter().any(|key| {
            self.accounts.get(key).and_then(Account::user).is_some()
                || self.historical_owners.contains_key(key)
                || crate::native(key)
                || self
                    .post_states
                    .get(&(t.signature.clone(), key.clone()))
                    .and_then(Account::user)
                    .is_some()
        }) || t.instructions.iter().any(|ix| {
            ix.program == crate::STAKE
                && match decode::stake_instruction(&ix.data) {
                    Ok(S::Initialize { staker, .. }) => crate::native(&staker),
                    Ok(S::Authorize {
                        authority: Some(key),
                        withdrawer: false,
                        ..
                    }) => crate::native(&key),
                    _ => false,
                }
        });
        if !relevant {
            return Ok(());
        }
        self.current_rpc = t.provenance == "rpc_backfill";
        let mut balances: BTreeMap<String, u64> =
            t.keys.iter().cloned().zip(t.pre.iter().copied()).collect();
        for (key, pre) in &balances {
            if !self.skip(key, t.slot)
                && let Some(a) = self.accounts.get(key).cloned()
            {
                if a.lamports != *pre {
                    self.unknown(
                        &format!("{}:pre:{key}", t.signature),
                        key,
                        i128::from(*pre) - i128::from(a.lamports),
                        t.slot,
                        "transaction preBalance differs from replay; missing preceding evidence",
                    );
                }
                self.accounts
                    .get_mut(key)
                    .expect("account was found above and unknown() never removes accounts")
                    .lamports = *pre;
            }
        }
        // Fees are part of transaction conservation, but wallet-side fees do not enter the stake book.
        if let Some(payer) = t.keys.first() {
            let bal = balances.get_mut(payer).context("missing fee payer")?;
            *bal = bal
                .checked_sub(t.fee)
                .context("fee exceeds payer balance")?;
        }
        let mut funding = BTreeMap::<String, Funding>::new();
        let mut claims: Vec<(&Instruction, Claim)> = Vec::new();
        for ix in &t.instructions {
            if let Some(c) = decode::claim(&ix.program, &ix.data)? {
                claims.push((ix, c));
            }
        }
        for ix in &t.instructions {
            let event = format!("{}:{}", t.signature, ix.path);
            if ix.program == crate::SYSTEM {
                let (amount, src, dst) = match decode::system_instruction(&ix.data)? {
                    Y::Create(n) | Y::CreateWithSeed(n) | Y::Transfer(n) => (n, 0, 1),
                    Y::TransferWithSeed(n) => (n, 0, 2),
                    Y::Other => continue,
                };
                ensure!(ix.accounts.len() > dst, "short system account list");
                if amount > 0
                    && ix.accounts[src] != ix.accounts[dst]
                    && self
                        .accounts
                        .get(&ix.accounts[dst])
                        .and_then(Account::user)
                        .is_none()
                {
                    funding
                        .entry(ix.accounts[dst].clone())
                        .and_modify(|f| {
                            if f.source.as_deref() != Some(ix.accounts[src].as_str()) {
                                f.source = None;
                            }
                            f.lamports += i128::from(amount);
                        })
                        .or_insert(Funding {
                            source: Some(ix.accounts[src].clone()),
                            lamports: i128::from(amount),
                        });
                }
                let unknown_reward_context = ix
                    .ancestors
                    .iter()
                    .any(|p| p == crate::BONDS || p == crate::JITO || p == crate::PRIORITY)
                    || t.instructions.iter().any(|parent| {
                        matches!(
                            parent.program.as_str(),
                            crate::BONDS | crate::JITO | crate::PRIORITY
                        ) && parent.path.split('.').next() == ix.path.split('.').next()
                    });
                if unknown_reward_context
                    && self
                        .accounts
                        .get(&ix.accounts[dst])
                        .and_then(Account::user)
                        .is_some()
                {
                    self.issue(&event,&ix.accounts[dst],"System transfer under a reward program cannot be classified as sponsorship without a supported claim",i128::from(amount));
                }
                self.transfer(
                    &event,
                    &ix.accounts[src],
                    &ix.accounts[dst],
                    amount,
                    unknown_reward_context.then_some("unknown"),
                    false,
                    t.slot,
                    &mut balances,
                )?;
                continue;
            }
            if ix.program != crate::STAKE {
                continue;
            }
            let op = decode::stake_instruction(&ix.data)?;
            if matches!(op, S::GetMinimumDelegation) {
                continue;
            }
            let key = ix
                .accounts
                .first()
                .context("stake instruction missing account")?
                .clone();
            self.ensure_account(&key, t, &balances, true);
            if self.skip(&key, t.slot) {
                continue;
            }
            match op {
                S::Initialize {
                    staker,
                    withdrawer,
                    lockup,
                } => {
                    let old = self.accounts.get(&key).cloned();
                    let a = self
                        .accounts
                        .get_mut(&key)
                        .expect("ensure_account inserted this key before matching the instruction");
                    a.state.staker = staker;
                    a.state.withdrawer = withdrawer;
                    a.state.lockup = lockup;
                    a.state.variant = 1;
                    a.lamports = *balances.get(&key).context("init balance")?;
                    let a = a.clone();
                    self.boundary(
                        &event,
                        old,
                        &a,
                        funding.remove(&key).as_ref(),
                        false,
                        t.slot,
                    );
                }
                S::InitializeChecked => {
                    let keys: Vec<&String> = ix
                        .accounts
                        .iter()
                        .filter(|k| !k.starts_with("Sysvar"))
                        .collect();
                    ensure!(keys.len() >= 3, "short InitializeChecked account list");
                    let old = self.accounts.get(&key).cloned();
                    let a = self
                        .accounts
                        .get_mut(&key)
                        .expect("ensure_account inserted this key before matching the instruction");
                    a.state.staker = keys[1].clone();
                    a.state.withdrawer = keys[2].clone();
                    a.state.variant = 1;
                    let a = a.clone();
                    self.boundary(
                        &event,
                        old,
                        &a,
                        funding.remove(&key).as_ref(),
                        false,
                        t.slot,
                    );
                }
                S::Authorize {
                    authority,
                    withdrawer,
                    checked,
                } => {
                    let new = if checked {
                        let index = if ix
                            .accounts
                            .iter()
                            .take(3)
                            .any(|k| k == "SysvarC1ock11111111111111111111111111111111")
                        {
                            3
                        } else {
                            2
                        };
                        ix.accounts
                            .get(index)
                            .context("short AuthorizeChecked account list")?
                            .clone()
                    } else {
                        authority.context("missing authority")?
                    };
                    let old = self.accounts.get(&key).cloned();
                    let a = self
                        .accounts
                        .get_mut(&key)
                        .expect("ensure_account inserted this key before matching the instruction");
                    if withdrawer {
                        a.state.withdrawer = new;
                    } else {
                        a.state.staker = new;
                    }
                    let a = a.clone();
                    self.boundary(&event, old, &a, None, !withdrawer, t.slot);
                }
                S::Split(amount) | S::MoveStake(amount) | S::MoveLamports(amount) => {
                    let dst = ix
                        .accounts
                        .get(1)
                        .context("missing move destination")?
                        .clone();
                    let kind = match op {
                        S::Split(_) => "split",
                        S::MoveStake(_) => "move_stake",
                        _ => "move_lamports",
                    };
                    if matches!(op, S::Split(_)) {
                        self.ensure_account(&dst, t, &balances, false);
                        let old = self.accounts.get(&dst).cloned();
                        let mut a = self.accounts[&dst].clone();
                        if !self.accounts[&key].state.staker.is_empty()
                            && !self.accounts[&key].state.withdrawer.is_empty()
                        {
                            a.state = self.accounts[&key].state.clone();
                        }
                        self.accounts.insert(dst.clone(), a.clone());
                        self.boundary(
                            &format!("{event}:prefund"),
                            old,
                            &a,
                            funding.remove(&dst).as_ref(),
                            false,
                            t.slot,
                        );
                    }
                    self.transfer(
                        &event,
                        &key,
                        &dst,
                        amount,
                        None,
                        true,
                        t.slot,
                        &mut balances,
                    )?;
                    self.lineage.push(Lineage {
                        event,
                        kind: kind.into(),
                        src: key.clone(),
                        src_generation: *self.generations.get(&key).unwrap_or(&0),
                        dst: dst.clone(),
                        dst_generation: *self.generations.get(&dst).unwrap_or(&0),
                        lamports: amount.to_string(),
                        slot: t.slot,
                    });
                }
                S::Merge => {
                    let src = ix.accounts.get(1).context("missing merge source")?.clone();
                    let amount = *balances.get(&src).context("merge source balance")?;
                    self.transfer(
                        &event,
                        &src,
                        &key,
                        amount,
                        None,
                        true,
                        t.slot,
                        &mut balances,
                    )?;
                    self.lineage.push(Lineage {
                        event,
                        kind: "merge".into(),
                        src: src.clone(),
                        src_generation: *self.generations.get(&src).unwrap_or(&0),
                        dst: key.clone(),
                        dst_generation: *self.generations.get(&key).unwrap_or(&0),
                        lamports: amount.to_string(),
                        slot: t.slot,
                    });
                }
                S::Withdraw(amount) => {
                    let dst = ix.accounts.get(1).context("withdraw destination")?;
                    let bond = claims.iter().find(|(c, claim)| {
                        matches!(claim, Claim::Bonds { .. })
                            && ix.ancestors.iter().any(|p| p == crate::BONDS)
                            && c.path.split('.').next() == ix.path.split('.').next()
                            && c.accounts.get(4) == Some(&key)
                            && c.accounts.get(5) == Some(dst)
                    });
                    if let Some((claim_ix, Claim::Bonds { .. })) = bond {
                        self.bootstrap_bond_recipient(t, claim_ix, dst, &balances)?;
                    }
                    let unknown_bonds = bond.is_none()
                        && (ix.ancestors.iter().any(|p| p == crate::BONDS)
                            || t.instructions.iter().any(|parent| {
                                parent.program == crate::BONDS
                                    && parent.path.split('.').next() == ix.path.split('.').next()
                            }));
                    let rail = if bond.is_some() {
                        Some("bonds_settlement")
                    } else {
                        unknown_bonds.then_some("unknown")
                    };
                    if unknown_bonds && self.accounts.get(dst).and_then(Account::user).is_some() {
                        self.issue(&event,dst,"Stake Withdraw under Bonds lacks a supported ClaimSettlementV2 context",i128::from(amount));
                    }
                    self.transfer(
                        &event,
                        &key,
                        dst,
                        amount,
                        rail,
                        false,
                        t.slot,
                        &mut balances,
                    )?;
                    if let Some((claim_ix, Claim::Bonds { declared, index })) = bond {
                        let recipient_index = t
                            .keys
                            .iter()
                            .position(|k| k == dst)
                            .context("bond recipient index")?;
                        let actual = i128::from(t.post[recipient_index])
                            - i128::from(t.pre[recipient_index]);
                        if *declared == amount && actual == i128::from(amount) {
                            let settlement = claim_ix.accounts.get(2).context("settlement")?;
                            self.receipt(
                                format!("bonds:{settlement}:{index}"),
                                &event,
                                dst,
                                "bonds_settlement",
                                amount,
                                t.slot,
                                None,
                            );
                        } else {
                            self.issue(&event,dst,"bond claim has additional recipient movements; cannot isolate receipt from net balance delta",actual);
                        }
                    }
                }
                S::Unknown(n) => self.issue(
                    &event,
                    &key,
                    &format!("unknown StakeInstruction variant {n}"),
                    0,
                ),
                S::Redelegate => self.issue(
                    &event,
                    &key,
                    "Redelegate is decoded but its balance effects are unsupported",
                    0,
                ),
                S::DelegateStake
                | S::Deactivate
                | S::DeactivateDelinquent
                | S::SetLockup
                | S::GetMinimumDelegation => {}
            }
        }
        self.jito(t, &claims, &mut balances)?;
        for (i, key) in t.keys.iter().enumerate() {
            if self.skip(key, t.slot) {
                continue;
            }
            if let Some(a) = self.accounts.get(key).cloned() {
                let state_mutation = t.instructions.iter().any(|ix| {
                    ix.program == crate::STAKE
                        && ix.accounts.first() == Some(key)
                        && !matches!(
                            decode::stake_instruction(&ix.data),
                            Ok(S::GetMinimumDelegation)
                        )
                });
                if self.require_stream_writes
                    && t.provenance != "rpc_backfill"
                    && a.user().is_some()
                    && t.post[i] > 0
                    && (t.pre[i] != t.post[i] || state_mutation)
                    && !self
                        .post_states
                        .contains_key(&(t.signature.clone(), key.clone()))
                {
                    self.issue(&format!("{}:missing-write",t.signature),key,"surviving Native account mutated by tx lacks its matching raw account write",i128::from(t.post[i])-i128::from(t.pre[i]));
                }
                let predicted = *balances.get(key).context("post balance missing")?;
                if predicted != t.post[i] {
                    self.unknown(
                        &format!("{}:post:{key}", t.signature),
                        key,
                        i128::from(t.post[i]) - i128::from(predicted),
                        t.slot,
                        "transaction postBalance has an unsupported/unknown balance effect",
                    );
                }
                let mut a = a;
                a.lamports = t.post[i];
                a.slot = t.slot;
                if a.lamports == 0 {
                    a.state = decode::StakeState::default();
                    a.data_b64.clear();
                }
                self.observe(a, format!("{}:{}:post", t.slot, t.index));
            }
        }
        self.current_rpc = false;
        Ok(())
    }
    fn jito(
        &mut self,
        t: &Transaction,
        claims: &[(&Instruction, Claim)],
        balances: &mut BTreeMap<String, u64>,
    ) -> Result<()> {
        let mut candidates = Vec::new();
        let mut counts = BTreeMap::<String, usize>::new();
        let mut source_totals = BTreeMap::<String, i128>::new();
        for (ix, c) in claims {
            if let Claim::Jito { declared } = c {
                // Current authenticated ABI has seven accounts; older permissionless ABI has six.
                ensure!(
                    ix.accounts.len() == 6 || ix.accounts.len() == 7,
                    "unsupported Jito claim account ABI"
                );
                let index = if ix.accounts.len() == 7 { 4 } else { 3 };
                let dst = &ix.accounts[index];
                let src = &ix.accounts[1];
                let status = &ix.accounts[index - 1];
                let i = t
                    .keys
                    .iter()
                    .position(|k| k == dst)
                    .context("Jito recipient missing")?;
                let actual = i128::from(t.post[i]) - i128::from(balances[dst]);
                *counts.entry(dst.clone()).or_default() += 1;
                *source_totals.entry(src.clone()).or_default() += actual;
                candidates.push((ix, *declared, actual, src, dst, status));
            }
        }
        let source_actuals: BTreeMap<String, i128> = source_totals
            .keys()
            .map(|src| {
                let i = t
                    .keys
                    .iter()
                    .position(|k| k == src)
                    .context("Jito source missing")?;
                Ok((
                    src.clone(),
                    i128::from(t.post[i]) - i128::from(balances[src]),
                ))
            })
            .collect::<Result<_>>()?;
        for (ix, declared, actual, src, dst, status) in candidates {
            let source_actual = source_actuals[src];
            let event = format!("{}:{}", t.signature, ix.path);
            if counts[dst] != 1
                || actual < 0
                || actual != i128::from(declared)
                || source_actual != -source_totals[src]
            {
                self.issue(
                    &event,
                    dst,
                    "Jito claim cannot be isolated exactly in source/recipient balance deltas",
                    actual,
                );
                continue;
            }
            let rail = if ix.program == crate::JITO {
                "jito_mev"
            } else {
                "jito_priority_fee"
            };
            self.transfer(
                &event,
                src,
                dst,
                u64::try_from(actual)?,
                Some(rail),
                false,
                t.slot,
                balances,
            )?;
            self.receipt(
                format!("jito:{}:{status}", ix.program),
                &event,
                dst,
                rail,
                u64::try_from(actual)?,
                t.slot,
                None,
            );
        }
        Ok(())
    }
}
fn blank(key: &str, slot: u64) -> Account {
    Account {
        pubkey: key.into(),
        lamports: 0,
        data_b64: String::new(),
        state: decode::StakeState::default(),
        slot,
        signature: None,
        write_version: 0,
    }
}
