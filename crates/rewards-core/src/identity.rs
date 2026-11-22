//! Address roles are conservative window observations, not declarations about a person.
use crate::ledger::{Flow, UserSummary};
use anyhow::{Context, Result, ensure};
pub fn off_curve(key: &str) -> Result<bool> {
    let bytes = bs58::decode(key).into_vec()?;
    ensure!(bytes.len() == 32, "counterparty pubkey must be 32 bytes");
    let key: [u8; 32] = bytes.try_into().ok().context("validated 32-byte pubkey")?;
    Ok(curve25519_dalek::edwards::CompressedEdwardsY(key)
        .decompress()
        .is_none())
}
pub fn transit(user: &UserSummary, flows: &[Flow]) -> bool {
    if user.opening_lamports != "0" || user.closing_lamports != "0" || !user.reconciled {
        return false;
    }
    let rows: Vec<_> = flows.iter().filter(|f| f.user == user.user).collect();
    let incoming: Vec<_> = rows.iter().filter(|f| f.kind == "ownership_in").collect();
    !incoming.is_empty()
        && rows
            .iter()
            .any(|f| matches!(f.kind.as_str(), "withdrawal_out" | "product_out"))
        && rows.iter().all(|f| {
            matches!(
                f.kind.as_str(),
                "ownership_in" | "withdrawal_out" | "product_out"
            )
        })
        && rows
            .iter()
            .filter(|f| matches!(f.kind.as_str(), "withdrawal_out" | "product_out"))
            .all(|out| {
                incoming
                    .iter()
                    .any(|input| input.pubkey == out.pubkey && input.slot <= out.slot)
            })
}
