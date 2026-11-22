//! Explicit sponsor registry. A fee payer or vanity prefix alone never proves sponsorship.
/// Marinade's published Native operator; corroborated by signed proxy/rent-prefunding transactions.
/// Source: https://docs.marinade.finance/developers/contract-addresses/ (observed 2026-11-14).
pub const NATIVE_OPERATOR: &str = "opNS8ENpEMWdXcJUgJCsJTDp7arTXayoBEeBUg6UezP";
pub const SPONSORS: &[&str] = &[NATIVE_OPERATOR];
pub fn sponsor(payer: &str) -> bool {
    SPONSORS.contains(&payer)
}
