//! Bounded decoders for the bincode Stake ABI and Borsh claim discriminators.
//! No validator runtime/SDK is needed. Unknown variants are preserved, never guessed.
use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub fn bytes(s: &str) -> Result<Vec<u8>> {
    STANDARD.decode(s).context("invalid base64")
}
pub fn pubkey(bytes: &[u8]) -> String {
    bs58::encode(bytes).into_string()
}
pub fn key64(s: &str) -> Result<String> {
    let data = bytes(s)?;
    ensure!(data.len() == 32, "pubkey is not 32 bytes");
    Ok(pubkey(&data))
}
pub fn signature64(s: &str) -> Result<String> {
    let data = bytes(s)?;
    ensure!(data.len() == 64, "signature is not 64 bytes");
    Ok(pubkey(&data))
}

struct Reader<'a> {
    data: &'a [u8],
    offset: usize,
}
impl<'a> Reader<'a> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        let end = self.offset.checked_add(N).context("offset overflow")?;
        let out = self
            .data
            .get(self.offset..end)
            .context("truncated stake ABI")?;
        self.offset = end;
        Ok(out.try_into()?)
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take()?))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take()?))
    }
    fn key(&mut self) -> Result<String> {
        Ok(pubkey(&self.take::<32>()?))
    }
    fn lockup(&mut self) -> Result<Lockup> {
        Ok(Lockup {
            unix_timestamp: i64::from_le_bytes(self.take()?),
            epoch: self.u64()?,
            custodian: self.key()?,
        })
    }
    fn string(&mut self) -> Result<()> {
        let len = usize::try_from(self.u64()?)?;
        ensure!(len <= 32, "stake authority seed exceeds 32 bytes");
        let end = self.offset.checked_add(len).context("seed overflow")?;
        std::str::from_utf8(self.data.get(self.offset..end).context("truncated seed")?)?;
        self.offset = end;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Lockup {
    pub unix_timestamp: i64,
    pub epoch: u64,
    pub custodian: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delegation {
    pub voter: String,
    pub stake: u64,
    pub activation_epoch: u64,
    pub deactivation_epoch: u64,
    pub warmup_cooldown_rate_bits: u64,
    pub credits_observed: u64,
    pub flags: u8,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct StakeState {
    pub variant: u32,
    pub rent_exempt_reserve: u64,
    pub staker: String,
    pub withdrawer: String,
    pub lockup: Lockup,
    pub delegation: Option<Delegation>,
}
pub fn stake_state(data: &[u8]) -> Result<StakeState> {
    let mut r = Reader { data, offset: 0 };
    let variant = r.u32()?;
    let mut state = StakeState {
        variant,
        ..StakeState::default()
    };
    match variant {
        0 | 3 => return Ok(state),
        1 | 2 => {}
        _ => bail!("unknown StakeStateV2 variant {variant}"),
    }
    state.rent_exempt_reserve = r.u64()?;
    state.staker = r.key()?;
    state.withdrawer = r.key()?;
    state.lockup = r.lockup()?;
    if variant == 2 {
        state.delegation = Some(Delegation {
            voter: r.key()?,
            stake: r.u64()?,
            activation_epoch: r.u64()?,
            deactivation_epoch: r.u64()?,
            warmup_cooldown_rate_bits: r.u64()?,
            credits_observed: r.u64()?,
            flags: r.take::<1>()?[0],
        });
    }
    Ok(state)
}

/// Partition rewards update delegated stake and credits; the other StakeStateV2 bytes stay intact.
/// Credits are independent finalized vote epochCredits, never taken from checkpoint B.
pub fn inflation_data(data: &str, amount: u64, credits: u64) -> Result<String> {
    let mut raw = bytes(data)?;
    let state = stake_state(&raw)?;
    let d = state
        .delegation
        .context("reward recipient is not delegated")?;
    ensure!(credits >= d.credits_observed, "vote credits regressed");
    let stake = d
        .stake
        .checked_add(amount)
        .context("reward stake overflow")?;
    raw[156..164].copy_from_slice(&stake.to_le_bytes());
    raw[188..196].copy_from_slice(&credits.to_le_bytes());
    Ok(STANDARD.encode(raw))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StakeInstruction {
    Initialize {
        staker: String,
        withdrawer: String,
        lockup: Lockup,
    },
    Authorize {
        authority: Option<String>,
        withdrawer: bool,
        checked: bool,
    },
    DelegateStake,
    Split(u64),
    Withdraw(u64),
    Deactivate,
    SetLockup,
    Merge,
    InitializeChecked,
    GetMinimumDelegation,
    DeactivateDelinquent,
    Redelegate,
    MoveStake(u64),
    MoveLamports(u64),
    Unknown(u32),
}
fn authority_kind(r: &mut Reader<'_>) -> Result<bool> {
    match r.u32()? {
        0 => Ok(false),
        1 => Ok(true),
        n => bail!("unknown StakeAuthorize {n}"),
    }
}
pub fn stake_instruction(data: &[u8]) -> Result<StakeInstruction> {
    let mut r = Reader { data, offset: 0 };
    Ok(match r.u32()? {
        0 => StakeInstruction::Initialize {
            staker: r.key()?,
            withdrawer: r.key()?,
            lockup: r.lockup()?,
        },
        1 => StakeInstruction::Authorize {
            authority: Some(r.key()?),
            withdrawer: authority_kind(&mut r)?,
            checked: false,
        },
        2 => StakeInstruction::DelegateStake,
        3 => StakeInstruction::Split(r.u64()?),
        4 => StakeInstruction::Withdraw(r.u64()?),
        5 => StakeInstruction::Deactivate,
        6 | 12 => StakeInstruction::SetLockup,
        7 => StakeInstruction::Merge,
        8 => {
            let authority = r.key()?;
            let withdrawer = authority_kind(&mut r)?;
            r.string()?;
            r.key()?;
            StakeInstruction::Authorize {
                authority: Some(authority),
                withdrawer,
                checked: false,
            }
        }
        9 => StakeInstruction::InitializeChecked,
        10 => StakeInstruction::Authorize {
            authority: None,
            withdrawer: authority_kind(&mut r)?,
            checked: true,
        },
        11 => {
            let withdrawer = authority_kind(&mut r)?;
            r.string()?;
            r.key()?;
            StakeInstruction::Authorize {
                authority: None,
                withdrawer,
                checked: true,
            }
        }
        13 => StakeInstruction::GetMinimumDelegation,
        14 => StakeInstruction::DeactivateDelinquent,
        15 => StakeInstruction::Redelegate,
        16 => StakeInstruction::MoveStake(r.u64()?),
        17 => StakeInstruction::MoveLamports(r.u64()?),
        n => StakeInstruction::Unknown(n),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SystemInstruction {
    Transfer(u64),
    Create(u64),
    CreateWithSeed(u64),
    TransferWithSeed(u64),
    Other,
}
pub fn system_instruction(data: &[u8]) -> Result<SystemInstruction> {
    let mut r = Reader { data, offset: 0 };
    Ok(match r.u32()? {
        0 => {
            let n = r.u64()?;
            r.u64()?;
            r.key()?;
            SystemInstruction::Create(n)
        }
        2 => SystemInstruction::Transfer(r.u64()?),
        3 => {
            r.key()?;
            r.string()?;
            let n = r.u64()?;
            r.u64()?;
            r.key()?;
            SystemInstruction::CreateWithSeed(n)
        }
        11 => {
            let n = r.u64()?;
            r.string()?;
            r.key()?;
            SystemInstruction::TransferWithSeed(n)
        }
        _ => SystemInstruction::Other,
    })
}
pub fn discriminator(name: &str) -> [u8; 8] {
    Sha256::digest(format!("global:{name}").as_bytes())[..8]
        .try_into()
        .expect("SHA-256 always returns 32 bytes, so its first eight exist")
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    Jito { declared: u64 },
    Bonds { declared: u64, index: u64 },
}
pub fn claim(program: &str, data: &[u8]) -> Result<Option<Claim>> {
    if (program == crate::JITO || program == crate::PRIORITY)
        && data.starts_with(&discriminator("claim"))
    {
        let mut r = Reader { data, offset: 9 };
        let declared = r.u64()?;
        let count = usize::try_from(r.u32()?)?;
        ensure!(
            count <= 64 && data.len() == 21 + count * 32,
            "invalid Jito claim proof length"
        );
        return Ok(Some(Claim::Jito { declared }));
    }
    if program == crate::BONDS && data.starts_with(&discriminator("claim_settlement_v2")) {
        let mut r = Reader { data, offset: 8 };
        let count = usize::try_from(r.u32()?)?;
        ensure!(count <= 64, "unbounded bonds proof");
        r.offset += count * 32;
        r.key()?;
        r.key()?;
        r.key()?;
        let declared = r.u64()?;
        let index = r.u64()?;
        ensure!(r.offset == data.len(), "unexpected bonds claim suffix");
        return Ok(Some(Claim::Bonds { declared, index }));
    }
    Ok(None)
}
