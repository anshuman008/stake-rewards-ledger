These are public chain bytes copied from the running `epoch1084-boundary` capture, never synthesized:

- `native-stake.json`: account `13NwTqFfhkYmGdmtcKkfNtYz8f3SbCKKhp4aZFnia3F`, initial Max Yield snapshot at slot 468689322.
- `initialize-transaction.json`: first captured transaction, slot 468689300, includes System CreateWithSeed and Stake Initialize.
- `cpi-transaction.json`: first captured transaction containing inner instructions; retains original base64 keys, instruction data and meta.

Synthetic conservation and adverse-input tests live in `pipeline.rs`. Fixtures contain no credentials.

`rpc-v1-block.json` pins real public-RPC block metadata and one real version-1 transaction
from slot 468703380 (other transactions omitted for size). The watch address in the codec test
is a synthetic filter choice; this fixture does not claim that transaction was a Native transaction.
The public RPC rejected maxSupportedTransactionVersion=0 for this block and explicitly required 1.

`native-proxy-split.json` contains the actual Native account write following authorization at slot
468711807, proxy split transaction at 468711858, and both corresponding account writes. The test
checks a 1,005,701,915-lamport split cancels for the withdrawer and preserves the original 1,007,984,795
lamports, including reserves. This fixture exercises the real Marinade proxy CPI path.

`inflation-replay.json` pins real pre-end account bytes, a Staking runtime reward, independently
fetched finalized vote epochCredits for 1084, and the captured no-signature post-credit account
bytes. The test compares the entire 200-byte state, including padding, without checkpoint B.

The `-deactivated` variant captures a real DeactivatedStake (5) inflation credit; the `-zero`
variant has no runtime reward record and unchanged lamports, but a real credits_observed update.
Both carry the epoch parent seed and block-height-derived partition index, independently checking
the SIMD-0118 address hash. They document why Staking-only filters miss real mainnet behavior.
