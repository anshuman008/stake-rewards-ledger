pub mod coverage;
pub mod decode;
pub mod earned;
pub mod finality;
pub mod history;
pub mod identity;
pub mod inflation;
pub mod ingest;
pub mod ledger;
pub mod model;
pub mod operators;
pub mod report;
pub mod rpc_normalize;

pub const STAKE: &str = "Stake11111111111111111111111111111111111111";
pub const SYSTEM: &str = "11111111111111111111111111111111";
pub const MAX_YIELD: &str = "stWirqFCf2Uts1JBL1Jsd3r6VBWhgnpdPxCTe1MFjrq";
pub const EXIT: &str = "ex9CfkBZZd6Nv9XdnoDmmB45ymbu4arXVk7g5pWnt3N";
pub const PROXY: &str = "mnspJQyF1KdDEs5c6YJPocYdY1esBgVQFufM2dY9oDk";
pub const JITO: &str = "4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7";
pub const PRIORITY: &str = "Priority6weCZ5HwDn29NxLFpb7TDp2iLZ6XKc5e8d3";
pub const BONDS: &str = "vBoNdEvzMrSai7is21XgVYik65mqtaKXuSdMBJ1xkW4";

pub fn native(staker: &str) -> bool {
    staker == MAX_YIELD || staker == EXIT
}

pub fn hash(bytes: impl AsRef<[u8]>) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes.as_ref()))
}

/// Stream a canonical, ordered JSON projection into SHA-256 without allocating another raw copy.
pub fn hash_json(value: &impl serde::Serialize) -> anyhow::Result<String> {
    use sha2::{Digest, Sha256};
    struct Writer(Sha256);
    impl std::io::Write for Writer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.update(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Writer(Sha256::new());
    serde_json::to_writer(&mut writer, value)?;
    Ok(format!("{:x}", writer.0.finalize()))
}

/// Mainnet uses fixed 432,000-slot epochs with warmup disabled.
pub const MAINNET_SLOTS_PER_EPOCH: u64 = 432_000;
