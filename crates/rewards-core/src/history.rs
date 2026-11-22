//! Historical proofs use explicit, account-specific anchors. Missing links stay in suspense.
use crate::{
    decode,
    model::{Instruction, Transaction},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BalanceEvent {
    pub pubkey: String,
    pub slot: u64,
    pub position: u64,
    pub signature: Option<String>,
    pub kind: String,
    pub pre: String,
    pub post: String,
    pub delta: String,
    pub evidence: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Anchor {
    pub slot: u64,
    pub post: String,
    pub earned_epoch: u64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub position: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChainProof {
    pub pubkey: String,
    pub opening: Anchor,
    pub closing: Anchor,
    pub events: usize,
    pub linked: bool,
    pub residual: String,
    pub breaks: Vec<String>,
    pub classified: BTreeMap<String, String>,
}
fn is_zero(n: &u64) -> bool {
    *n == 0
}
pub fn balance_chain(
    pubkey: &str,
    a: Anchor,
    b: Anchor,
    events: &[BalanceEvent],
) -> Result<ChainProof> {
    ensure!(a.slot <= b.slot, "anchors reversed");
    let mut rows: Vec<_> = events
        .iter()
        .filter(|e| {
            e.pubkey == pubkey
                && (e.slot, e.position) > (a.slot, a.position)
                && (e.slot, e.position) <= (b.slot, b.position)
        })
        .collect();
    rows.sort_by_key(|e| (e.slot, e.position, e.signature.clone()));
    let mut balance = a.post.parse::<i128>()?;
    let mut sum = 0i128;
    let mut breaks = Vec::new();
    let mut kinds = BTreeMap::<String, i128>::new();
    for e in &rows {
        let pre = e.pre.parse::<i128>()?;
        let post = e.post.parse::<i128>()?;
        let delta = e.delta.parse::<i128>()?;
        ensure!(post - pre == delta, "event arithmetic inconsistent");
        if pre != balance {
            breaks.push(format!(
                "slot {} {:?}: previous post {} != next pre {}",
                e.slot, e.signature, balance, pre
            ));
        }
        balance = post;
        sum += delta;
        *kinds.entry(e.kind.clone()).or_default() += delta;
    }
    let closing = b.post.parse::<i128>()?;
    if balance != closing {
        breaks.push(format!("last post {balance} != closing anchor {closing}"));
    }
    let residual = closing - a.post.parse::<i128>()? - sum;
    Ok(ChainProof {
        pubkey: pubkey.into(),
        opening: a,
        closing: b,
        events: rows.len(),
        linked: breaks.is_empty() && residual == 0,
        residual: residual.to_string(),
        breaks,
        classified: kinds.into_iter().map(|(k, v)| (k, v.to_string())).collect(),
    })
}
pub fn hashv(parts: &[&[u8]]) -> [u8; 32] {
    let mut h = Sha256::new();
    for p in parts {
        h.update(p);
    }
    h.finalize().into()
}
pub fn merkle_root(mut leaf: [u8; 32], proof: &[[u8; 32]]) -> [u8; 32] {
    for sibling in proof {
        leaf = if leaf <= *sibling {
            hashv(&[&[1], &leaf, sibling])
        } else {
            hashv(&[&[1], sibling, &leaf])
        };
    }
    leaf
}
pub fn merkle_levels(nodes: &[[u8; 32]]) -> Vec<Vec<[u8; 32]>> {
    if nodes.is_empty() {
        return Vec::new();
    }
    let mut levels = vec![nodes.iter().map(|n| hashv(&[&[0], n])).collect::<Vec<_>>()];
    while levels
        .last()
        .expect("levels starts nonempty and only grows")
        .len()
        > 1
    {
        let last = levels
            .last()
            .expect("levels starts nonempty and only grows");
        let next = last
            .chunks(2)
            .map(|pair| {
                let a = pair[0];
                let b = *pair.get(1).unwrap_or(&a);
                if a <= b {
                    hashv(&[&[1], &a, &b])
                } else {
                    hashv(&[&[1], &b, &a])
                }
            })
            .collect();
        levels.push(next);
    }
    levels
}
pub fn merkle_path(levels: &[Vec<[u8; 32]>], mut i: usize) -> Vec<[u8; 32]> {
    let mut path = Vec::new();
    for level in levels.iter().take(levels.len().saturating_sub(1)) {
        path.push(*level.get(i ^ 1).unwrap_or(&level[i]));
        i /= 2;
    }
    path
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClaimEvidence {
    pub rail: String,
    pub amount: String,
    pub claimant: String,
    pub staker: Option<String>,
    pub withdrawer: Option<String>,
    pub distribution: String,
    pub status: String,
    pub index: Option<u64>,
    pub leaf_hash: [u8; 32],
    pub proof: Vec<[u8; 32]>,
    pub computed_root: [u8; 32],
    pub source: String,
}
fn key_bytes(s: &str) -> Result<[u8; 32]> {
    bs58::decode(s)
        .into_vec()?
        .try_into()
        .map_err(|_| anyhow::anyhow!("not a pubkey"))
}
pub fn claim_proof(ix: &Instruction) -> Result<Option<ClaimEvidence>> {
    let Some(kind) = decode::claim(&ix.program, &ix.data)? else {
        return Ok(None);
    };
    let (offset, count) = match &kind {
        decode::Claim::Jito { .. } => (
            21,
            u32::from_le_bytes(
                ix.data
                    .get(17..21)
                    .context("Jito proof header")?
                    .try_into()?,
            ) as usize,
        ),
        decode::Claim::Bonds { .. } => (
            12,
            u32::from_le_bytes(
                ix.data
                    .get(8..12)
                    .context("Bonds proof header")?
                    .try_into()?,
            ) as usize,
        ),
    };
    ensure!(
        count <= 64 && offset + count * 32 <= ix.data.len(),
        "proof bounds"
    );
    let proof = ix.data[offset..offset + count * 32]
        .chunks_exact(32)
        .map(|b| {
            b.try_into()
                .expect("chunks_exact(32) yields only 32-byte slices")
        })
        .collect::<Vec<[u8; 32]>>();
    let (rail, amount, claimant, staker, withdrawer, distribution, status, index, node, source) =
        match kind {
            decode::Claim::Jito { declared } => {
                let recipient = if ix.accounts.len() == 7 { 4 } else { 3 };
                let claimant = ix.accounts.get(recipient).context("Jito claimant")?.clone();
                let node = hashv(&[&key_bytes(&claimant)?, &declared.to_le_bytes()]);
                (
                    if ix.program == crate::JITO {
                        "jito_mev"
                    } else {
                        "jito_priority_fee"
                    },
                    declared,
                    claimant,
                    None,
                    None,
                    ix.accounts.get(1).context("Jito distribution")?.clone(),
                    ix.accounts
                        .get(recipient - 1)
                        .context("claim status")?
                        .clone(),
                    None,
                    node,
                    ix.accounts.get(1).context("Jito source")?.clone(),
                )
            }
            decode::Claim::Bonds { declared, index } => {
                let after = offset + count * 32;
                let declared_hash: [u8; 32] = ix.data[after..after + 32].try_into()?;
                let staker = decode::pubkey(&ix.data[after + 32..after + 64]);
                let withdrawer = decode::pubkey(&ix.data[after + 64..after + 96]);
                let node = hashv(&[
                    &key_bytes(&staker)?,
                    &key_bytes(&withdrawer)?,
                    &declared.to_le_bytes(),
                    &index.to_le_bytes(),
                ]);
                ensure!(
                    node == declared_hash,
                    "Bonds tree_node_hash argument mismatch"
                );
                (
                    "bonds_settlement",
                    declared,
                    ix.accounts.get(5).context("Bonds destination")?.clone(),
                    Some(staker),
                    Some(withdrawer),
                    ix.accounts.get(2).context("settlement")?.clone(),
                    ix.accounts.get(3).context("settlement claims")?.clone(),
                    Some(index),
                    node,
                    ix.accounts.get(4).context("settlement source")?.clone(),
                )
            }
        };
    let leaf_hash = hashv(&[&[0], &node]);
    let computed_root = merkle_root(leaf_hash, &proof);
    Ok(Some(ClaimEvidence {
        rail: rail.into(),
        amount: amount.to_string(),
        claimant,
        staker,
        withdrawer,
        distribution,
        status,
        index,
        leaf_hash,
        proof,
        computed_root,
        source,
    }))
}
/// A zero pre-balance plus successful Initialize/Split destination proves a new observed generation.
/// Anchor immediately before the creation transaction so all funding and split capital is counted.
pub fn creation_anchor(t: &Transaction, key: &str, earned_epoch: u64) -> Result<Option<Anchor>> {
    if t.failed {
        return Ok(None);
    }
    let Some(index) = t.keys.iter().position(|k| k == key) else {
        return Ok(None);
    };
    if t.pre[index] != 0 || t.post[index] == 0 {
        return Ok(None);
    }
    for ix in t
        .instructions
        .iter()
        .filter(|ix| ix.program == crate::STAKE)
    {
        let creates = match decode::stake_instruction(&ix.data)? {
            decode::StakeInstruction::Initialize { .. }
            | decode::StakeInstruction::InitializeChecked => {
                ix.accounts.first().is_some_and(|k| k == key)
            }
            decode::StakeInstruction::Split(_) => ix.accounts.get(1).is_some_and(|k| k == key),
            _ => false,
        };
        if creates {
            return Ok(Some(Anchor {
                slot: t.slot,
                post: "0".into(),
                earned_epoch,
                position: t
                    .index
                    .checked_mul(2)
                    .and_then(|n| n.checked_add(1))
                    .context("creation anchor transaction position overflow")?,
            }));
        }
    }
    Ok(None)
}

pub fn transaction_events(
    t: &Transaction,
    keys: &std::collections::BTreeSet<String>,
) -> Vec<BalanceEvent> {
    t.keys
        .iter()
        .enumerate()
        .filter(|(i, k)| keys.contains(*k) && t.pre[*i] != t.post[*i])
        .map(|(i, k)| BalanceEvent {
            pubkey: k.clone(),
            slot: t.slot,
            position: t.index * 2 + 2,
            signature: Some(t.signature.clone()),
            kind: "transaction_unclassified".into(),
            pre: t.pre[i].to_string(),
            post: t.post[i].to_string(),
            delta: (i128::from(t.post[i]) - i128::from(t.pre[i])).to_string(),
            evidence: t.provenance.clone(),
        })
        .collect()
}

pub fn find_program_address(seeds: &[&[u8]], program: &str) -> Result<(String, u8)> {
    ensure!(
        seeds.len() <= 15 && seeds.iter().all(|s| s.len() <= 32),
        "PDA seed bounds"
    );
    let program = key_bytes(program)?;
    for bump in (0..=255u8).rev() {
        let bump_bytes = [bump];
        let mut all = seeds.to_vec();
        all.push(&bump_bytes);
        all.push(&program);
        all.push(b"ProgramDerivedAddress");
        let hash = hashv(&all);
        if curve25519_dalek::edwards::CompressedEdwardsY(hash)
            .decompress()
            .is_none()
        {
            return Ok((decode::pubkey(&hash), bump));
        }
    }
    anyhow::bail!("no off-curve PDA")
}

fn anchored<'a>(raw: &'a [u8], name: &str, min: usize) -> Result<&'a [u8]> {
    ensure!(raw.len() >= min, "short {name} account");
    ensure!(
        raw[..8] == hashv(&[format!("account:{name}").as_bytes()])[..8],
        "wrong {name} discriminator"
    );
    Ok(raw)
}
fn at_u64(raw: &[u8], at: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(
        raw.get(at..at + 8)
            .context("account u64 bounds")?
            .try_into()?,
    ))
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DistributionState {
    pub vote: String,
    pub root: Option<[u8; 32]>,
    pub max_total_claim: String,
    pub max_nodes: u64,
    pub claimed: String,
    pub claimed_nodes: u64,
    pub earned_epoch: u64,
    pub expires_at: u64,
}
pub fn distribution_state(program: &str, raw: &[u8]) -> Result<DistributionState> {
    let name = if program == crate::JITO {
        "TipDistributionAccount"
    } else if program == crate::PRIORITY {
        "PriorityFeeDistributionAccount"
    } else {
        anyhow::bail!("unsupported distribution program")
    };
    let raw = anchored(raw, name, 73)?;
    let vote = decode::pubkey(&raw[8..40]);
    match raw[72] {
        0 => Ok(DistributionState {
            vote,
            root: None,
            max_total_claim: "0".into(),
            max_nodes: 0,
            claimed: "0".into(),
            claimed_nodes: 0,
            earned_epoch: at_u64(raw, 73)?,
            expires_at: at_u64(raw, 83)?,
        }),
        1 => Ok(DistributionState {
            vote,
            root: Some(raw.get(73..105).context("root bounds")?.try_into()?),
            max_total_claim: at_u64(raw, 105)?.to_string(),
            max_nodes: at_u64(raw, 113)?,
            claimed: at_u64(raw, 121)?.to_string(),
            claimed_nodes: at_u64(raw, 129)?,
            earned_epoch: at_u64(raw, 137)?,
            expires_at: at_u64(raw, 147)?,
        }),
        _ => anyhow::bail!("invalid merkle option"),
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ClaimState {
    pub claimed: bool,
    pub claimant: Option<String>,
    pub payer: String,
    pub slot: Option<u64>,
    pub amount: Option<String>,
    pub expires_at: u64,
}
pub fn claim_state(program: &str, raw: &[u8]) -> Result<ClaimState> {
    let raw = anchored(raw, "ClaimStatus", 48)?;
    if program == crate::PRIORITY {
        return Ok(ClaimState {
            claimed: true,
            claimant: None,
            payer: decode::pubkey(&raw[8..40]),
            slot: None,
            amount: None,
            expires_at: at_u64(raw, 40)?,
        });
    }
    ensure!(
        program == crate::JITO && raw.len() >= 98,
        "unsupported/short claim status"
    );
    ensure!(raw[8] <= 1, "invalid claim flag");
    Ok(ClaimState {
        claimed: raw[8] == 1,
        claimant: Some(decode::pubkey(&raw[9..41])),
        payer: decode::pubkey(&raw[41..73]),
        slot: Some(at_u64(raw, 73)?),
        amount: Some(at_u64(raw, 81)?.to_string()),
        expires_at: at_u64(raw, 89)?,
    })
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SettlementState {
    pub bond: String,
    pub root: [u8; 32],
    pub max_total_claim: String,
    pub max_nodes: u64,
    pub funded: String,
    pub claimed: String,
    pub claimed_nodes: u64,
    pub earned_epoch: u64,
    pub created_slot: u64,
}
pub fn settlement_state(raw: &[u8]) -> Result<SettlementState> {
    let raw = anchored(raw, "Settlement", 160)?;
    Ok(SettlementState {
        bond: decode::pubkey(&raw[8..40]),
        root: raw[72..104].try_into()?,
        max_total_claim: at_u64(raw, 104)?.to_string(),
        max_nodes: at_u64(raw, 112)?,
        funded: at_u64(raw, 120)?.to_string(),
        claimed: at_u64(raw, 128)?.to_string(),
        claimed_nodes: at_u64(raw, 136)?,
        earned_epoch: at_u64(raw, 144)?,
        created_slot: at_u64(raw, 152)?,
    })
}
pub fn settlement_claim_bit(raw: &[u8], index: u64) -> Result<bool> {
    let raw = anchored(raw, "SettlementClaims", 56)?;
    let max = at_u64(raw, 41)?;
    ensure!(index < max, "settlement claim index outside bitmap");
    let b = raw
        .get(56 + usize::try_from(index / 8)?)
        .context("claim bitmap incomplete")?;
    Ok(b & (1 << (7 - index % 8)) != 0)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SettlementClose {
    pub bond: String,
    pub settlement: String,
    pub root: [u8; 32],
    pub max_total_claim: String,
    pub max_nodes: u64,
    pub funded: String,
    pub claimed: String,
    pub claimed_nodes: u64,
    pub expiration_epoch: u64,
    pub closed_epoch: u64,
}
/// Successful self-CPI event payload, not an unauthenticated log string.
pub fn settlement_close_event(data: &[u8]) -> Result<Option<SettlementClose>> {
    let disc = hashv(&[b"event:CloseSettlementEvent"]);
    if data.get(8..16) != Some(&disc[..8]) {
        return Ok(None);
    }
    let b = data.get(16..).context("close event body")?;
    let mut offset = 136;
    for _ in 0..2 {
        match b.get(offset) {
            Some(0) => offset += 1,
            Some(1) => offset += 33,
            _ => anyhow::bail!("close event option ABI"),
        }
    }
    offset += 32; // rent collector
    Ok(Some(SettlementClose {
        bond: decode::pubkey(b.get(0..32).context("event bond")?),
        settlement: decode::pubkey(b.get(32..64).context("event settlement")?),
        root: b.get(64..96).context("event root")?.try_into()?,
        max_total_claim: at_u64(b, 96)?.to_string(),
        max_nodes: at_u64(b, 104)?,
        funded: at_u64(b, 112)?.to_string(),
        claimed: at_u64(b, 120)?.to_string(),
        claimed_nodes: at_u64(b, 128)?,
        expiration_epoch: at_u64(b, offset)?,
        closed_epoch: at_u64(b, offset + 8)?,
    }))
}
