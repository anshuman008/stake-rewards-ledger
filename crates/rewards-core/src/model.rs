use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::decode::{self, StakeState};

pub fn number(v: &Value) -> Result<u64> {
    if let Some(s) = v.as_str() {
        Ok(s.parse()?)
    } else {
        v.as_u64().context("expected unsigned integer")
    }
}
pub fn signed(v: &Value) -> Result<i128> {
    if let Some(s) = v.as_str() {
        Ok(s.parse()?)
    } else {
        Ok(i128::from(v.as_i64().context("expected signed integer")?))
    }
}
pub fn text(v: &Value) -> Result<&str> {
    v.as_str().context("expected string")
}
pub fn array(v: &Value) -> Result<&Vec<Value>> {
    v.as_array().context("expected array")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Account {
    pub pubkey: String,
    pub lamports: u64,
    pub data_b64: String,
    pub state: StakeState,
    pub slot: u64,
    pub signature: Option<String>,
    pub write_version: u64,
}
impl Account {
    pub fn snapshot(v: &Value, slot: u64) -> Result<Self> {
        let data_b64 = text(&v["data_b64"])?;
        Ok(Self {
            pubkey: text(&v["pubkey"])?.into(),
            lamports: number(&v["lamports"])?,
            data_b64: data_b64.into(),
            state: decode::stake_state(&decode::bytes(data_b64)?)?,
            slot,
            signature: None,
            write_version: 0,
        })
    }
    pub fn stream(v: &Value) -> Result<Self> {
        let a = &v["account"]["account"];
        let data_b64 = text(&a["data"])?;
        let sig = a["txnSignature"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(decode::signature64)
            .transpose()?;
        Ok(Self {
            pubkey: decode::key64(text(&a["pubkey"])?)?,
            lamports: number(&a["lamports"])?,
            data_b64: data_b64.into(),
            state: decode::stake_state(&decode::bytes(data_b64)?)?,
            slot: number(&v["account"]["slot"])?,
            signature: sig,
            write_version: number(&a["writeVersion"])?,
        })
    }
    pub fn user(&self) -> Option<&str> {
        (self.lamports > 0
            && crate::native(&self.state.staker)
            && !self.state.withdrawer.is_empty())
        .then_some(self.state.withdrawer.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Instruction {
    pub path: String,
    pub program: String,
    pub accounts: Vec<String>,
    pub data: Vec<u8>,
    pub ancestors: Vec<String>,
}
impl Instruction {
    fn parse(v: &Value, keys: &[String], path: String, ancestors: Vec<String>) -> Result<Self> {
        let program_index = usize::try_from(number(&v["programIdIndex"])?)?;
        Ok(Self {
            path,
            program: keys
                .get(program_index)
                .context("bad program index")?
                .clone(),
            accounts: decode::bytes(text(&v["accounts"])?)?
                .iter()
                .map(|i| {
                    keys.get(usize::from(*i))
                        .cloned()
                        .context("bad account index")
                })
                .collect::<Result<_>>()?,
            data: decode::bytes(text(&v["data"])?)?,
            ancestors,
        })
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    pub provenance: String,
    pub signature: String,
    pub slot: u64,
    pub index: u64,
    pub keys: Vec<String>,
    pub pre: Vec<u64>,
    pub post: Vec<u64>,
    pub fee: u64,
    pub instructions: Vec<Instruction>,
    pub failed: bool,
}
impl Transaction {
    pub fn parse(v: &Value) -> Result<Self> {
        let t = &v["transaction"]["transaction"];
        let m = &t["transaction"]["message"];
        let meta = &t["meta"];
        let mut keys: Vec<String> = array(&m["accountKeys"])?
            .iter()
            .map(|v| decode::key64(text(v)?))
            .collect::<Result<_>>()?;
        for name in ["loadedWritableAddresses", "loadedReadonlyAddresses"] {
            for key in array(&meta[name])? {
                keys.push(decode::key64(text(key)?)?);
            }
        }
        let mut instructions = Vec::new();
        for (i, outer) in array(&m["instructions"])?.iter().enumerate() {
            let ix = Instruction::parse(outer, &keys, i.to_string(), Vec::new())?;
            let mut stack = vec![ix.program.clone()];
            instructions.push(ix);
            if let Some(group) = array(&meta["innerInstructions"])?
                .iter()
                .find(|v| number(&v["index"]).ok() == Some(i as u64))
            {
                for (j, inner) in array(&group["instructions"])?.iter().enumerate() {
                    let height = inner["stackHeight"].as_u64().unwrap_or(2) as usize;
                    ensure!(
                        height >= 2 && height <= stack.len() + 1,
                        "invalid CPI stack height"
                    );
                    stack.truncate(height - 1);
                    let ix = Instruction::parse(inner, &keys, format!("{i}.{j}"), stack.clone())?;
                    stack.push(ix.program.clone());
                    instructions.push(ix);
                }
            }
        }
        let pre: Vec<u64> = array(&meta["preBalances"])?
            .iter()
            .map(number)
            .collect::<Result<_>>()?;
        let post: Vec<u64> = array(&meta["postBalances"])?
            .iter()
            .map(number)
            .collect::<Result<_>>()?;
        ensure!(
            pre.len() == keys.len() && post.len() == keys.len(),
            "balance/key length mismatch"
        );
        Ok(Self {
            provenance: v["provenance"].as_str().unwrap_or("yellowstone").into(),
            signature: decode::signature64(text(&t["signature"])?)?,
            slot: number(&v["transaction"]["slot"])?,
            index: number(&t["index"])?,
            keys,
            pre,
            post,
            fee: number(&meta["fee"])?,
            instructions,
            failed: !meta["err"].is_null(),
        })
    }
}
