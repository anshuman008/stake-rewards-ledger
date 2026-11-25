//! Minimal legacy/v0 transaction wire and protobuf metadata projection. V1 fails closed.
use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
#[derive(Clone, PartialEq, Message)]
struct Meta {
    #[prost(bytes = "vec", optional, tag = "1")]
    error: Option<Vec<u8>>,
    #[prost(uint64, tag = "2")]
    fee: u64,
    #[prost(uint64, repeated, tag = "3")]
    pre: Vec<u64>,
    #[prost(uint64, repeated, tag = "4")]
    post: Vec<u64>,
    #[prost(message, repeated, tag = "5")]
    inner: Vec<Inner>,
    #[prost(string, repeated, tag = "6")]
    logs: Vec<String>,
    #[prost(bytes = "vec", repeated, tag = "12")]
    writable: Vec<Vec<u8>>,
    #[prost(bytes = "vec", repeated, tag = "13")]
    readonly: Vec<Vec<u8>>,
}
#[derive(Clone, PartialEq, Message)]
struct Inner {
    #[prost(uint32, tag = "1")]
    index: u32,
    #[prost(message, repeated, tag = "2")]
    instructions: Vec<Ix>,
}
#[derive(Clone, PartialEq, Message)]
struct Ix {
    #[prost(uint32, tag = "1")]
    program: u32,
    #[prost(bytes = "vec", tag = "2")]
    accounts: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    data: Vec<u8>,
    #[prost(uint32, optional, tag = "4")]
    height: Option<u32>,
}
fn ix(v: &Ix) -> Value {
    let mut x = json!({"programIdIndex":v.program,"accounts":STANDARD.encode(&v.accounts),"data":STANDARD.encode(&v.data)});
    if let Some(h) = v.height {
        x["stackHeight"] = json!(h);
    }
    x
}
struct Wire<'a> {
    b: &'a [u8],
    at: usize,
}
impl<'a> Wire<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.at.checked_add(n).context("wire overflow")?;
        let b = self.b.get(self.at..end).context("short transaction wire")?;
        self.at = end;
        Ok(b)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn short(&mut self) -> Result<usize> {
        let (n, len) = vint(&self.b[self.at..])?;
        ensure!(len <= 3 && n <= 65535, "shortvec overflow");
        self.at += len;
        Ok(n)
    }
    fn vector(&mut self) -> Result<&'a [u8]> {
        let n = self.short()?;
        self.take(n)
    }
}
pub(super) fn decode(raw: &[u8], meta: &[u8], slot: u64, index: u64, cid: &[u8]) -> Result<Value> {
    let mut r = Wire { b: raw, at: 0 };
    let count = r.short()?;
    ensure!(count > 0 && count <= 255, "signature count");
    let mut signatures = Vec::new();
    for _ in 0..count {
        signatures.push(STANDARD.encode(r.take(64)?));
    }
    let first = r.byte()?;
    let version = if first & 128 != 0 {
        ensure!(
            first & 127 == 0,
            "archive wire version {} unsupported; RPC fallback required",
            first & 127
        );
        Some(0u8)
    } else {
        None
    };
    let header = if version.is_some() {
        r.take(3)?.to_vec()
    } else {
        let mut h = vec![first];
        h.extend_from_slice(r.take(2)?);
        h
    };
    ensure!(header[0] as usize == count, "signature/header mismatch");
    let key_count = r.short()?;
    ensure!(key_count <= 256, "too many static keys");
    let mut keys = Vec::new();
    for _ in 0..key_count {
        keys.push(STANDARD.encode(r.take(32)?));
    }
    let blockhash = STANDARD.encode(r.take(32)?);
    let n = r.short()?;
    let mut instructions = Vec::new();
    for _ in 0..n {
        let program = r.byte()?;
        let accounts = STANDARD.encode(r.vector()?);
        let data = STANDARD.encode(r.vector()?);
        instructions.push(json!({"programIdIndex":program,"accounts":accounts,"data":data}));
    }
    let mut lookups = Vec::new();
    if version.is_some() {
        let n = r.short()?;
        for _ in 0..n {
            let key = STANDARD.encode(r.take(32)?);
            let writable = STANDARD.encode(r.vector()?);
            let readonly = STANDARD.encode(r.vector()?);
            lookups.push(
                json!({"accountKey":key,"writableIndexes":writable,"readonlyIndexes":readonly}),
            );
        }
    }
    ensure!(r.at == raw.len(), "unexpected transaction wire suffix");
    let m = Meta::decode(meta)?;
    let row = json!({"provenance":"old_faithful","cid_sha256_verified":true,"transaction_cid_bytes_base58":bs58::encode(cid).into_string(),"raw_transaction_b64":STANDARD.encode(raw),"raw_meta_proto_b64":STANDARD.encode(meta),"transaction":{"slot":slot.to_string(),"transaction":{"signature":signatures[0],"index":index.to_string(),"transaction":{"signatures":signatures,"message":{"accountKeys":keys,"recentBlockhash":blockhash,"header":{"numRequiredSignatures":header[0],"numReadonlySignedAccounts":header[1],"numReadonlyUnsignedAccounts":header[2]},"instructions":instructions,"addressTableLookups":lookups,"versioned":version.is_some()}},"meta":{"fee":m.fee.to_string(),"err":if m.error.is_none(){Value::Null}else{json!({"archive_error_bytes":m.error})},"preBalances":m.pre.iter().map(u64::to_string).collect::<Vec<_>>(),"postBalances":m.post.iter().map(u64::to_string).collect::<Vec<_>>(),"loadedWritableAddresses":m.writable.iter().map(|b|STANDARD.encode(b)).collect::<Vec<_>>(),"loadedReadonlyAddresses":m.readonly.iter().map(|b|STANDARD.encode(b)).collect::<Vec<_>>(),"logMessages":m.logs,"innerInstructions":m.inner.iter().map(|g|json!({"index":g.index,"instructions":g.instructions.iter().map(ix).collect::<Vec<_>>()})).collect::<Vec<_>>()}}}});
    rewards_core::model::Transaction::parse(&row)?;
    Ok(row)
}
