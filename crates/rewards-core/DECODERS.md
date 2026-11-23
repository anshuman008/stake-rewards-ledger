# Decoder scope and evidence

Fixed bincode: u32 enum, little-endian integers, 32-byte keys. StakeStateV2 metadata starts at byte 4:
reserve 4, staker 12, withdrawer 44, lockup 76, delegated voter 124, delegation stake 156,
activation 164, deactivation 172, warmup-rate bits 180, credits 188, flags 196. Padding is retained
verbatim in the raw account proof. Reserve metadata is decoded but never subtracted to compute earnings.

Stake instructions decode Initialize, Authorize, DelegateStake, Split, Withdraw, Deactivate, SetLockup,
Merge, AuthorizeWithSeed, InitializeChecked, AuthorizeChecked, AuthorizeCheckedWithSeed,
SetLockupChecked, GetMinimumDelegation, DeactivateDelinquent, Redelegate, MoveStake and MoveLamports.
SetLockup variants are recognized; complete lockup/delegation updates come from raw account writes.
Redelegate balance effects and unknown variants enter suspense. Checked authority decoding accommodates
both the legacy Clock-sysvar account list and the newer list without it. Inner instructions are ordered
under their outer instruction with their stack-height ancestry. ALT writable keys precede readonly keys.

Jito claims require the exact Anchor `global:claim` discriminator, bounded proof layout and recognized
6/7-account ABI. Recipient credit must equal the declared amount after other decoded effects; the
distribution debit must equal all isolated claims. Receipt identity is the claim-status PDA plus program.
Validator Bonds requires `global:claim_settlement_v2`, matching source/destination and an actual Stake
Withdraw CPI. Recipient net credit must match the CPI/claim amount. It is generic settlement income;
the recipient's current validator is never substituted for the settlement's source validator.

Amounts are constrained against pre/post balances, which are retained as evidence. An unsupported
combination fails publication; it does not become a reward merely because a known program is present.
Claim root/max validation and historical source-account enrichment are not independently reproduced.

Primary sources checked while implementing (research documents are hypotheses):

- [Stake ABI, pinned b66155f](https://github.com/solana-program/stake/blob/b66155fcd96751c2736ad682c903fc4bc6fc4b65/interface/src/instruction.rs)
- [Stake state](https://github.com/solana-program/stake/blob/b66155fcd96751c2736ad682c903fc4bc6fc4b65/interface/src/state.rs)
- [Jito tip claim, pinned ce1dfb6](https://github.com/jito-foundation/jito-programs/blob/ce1dfb6b3f6c423bf206ec1f24df911d292aa409/mev-programs/programs/tip-distribution/src/lib.rs)
- [Jito priority claim, same revision](https://github.com/jito-foundation/jito-programs/blob/ce1dfb6b3f6c423bf206ec1f24df911d292aa409/mev-programs/programs/priority-fee-distribution/src/lib.rs)
- [Bonds V2 claim, pinned 0d8b612](https://github.com/marinade-finance/validator-bonds/blob/0d8b612cbf85de3297c114bc6343d59a2435e184/programs/validator-bonds/src/instructions/settlement/claim_settlement.rs)
- [Yellowstone reward enum](https://github.com/rpcpool/yellowstone-grpc/blob/master/yellowstone-grpc-proto/proto/solana-storage.proto), [slot enum](https://github.com/rpcpool/yellowstone-grpc/blob/master/yellowstone-grpc-proto/proto/geyser.proto)
- [Marinade API docs](https://docs.marinade.finance/marinade-protocol/protocol-overview/marinade-native/marinade-native-api-and-sdk/), [SDK query parameter](https://unpkg.com/@marinade.finance/native-staking-sdk@1.3.4/dist/src/sdk.js) (`user`, not `user_address`)

The deployed binaries were not independently matched to these source revisions. Real captured account,
Initialize/CreateWithSeed and CPI transaction bytes are pinned under `tests/fixtures/` and exercised in tests.

RPC outage recovery normalizes json encoding (legacy, V0, V1) to the same base64/string-u64 schema.
V1 RPC `transactionConfig` maps to protobuf `config`. Block/transaction rows retain `rpc_backfill`
provenance; no account writes are invented. Pure System credits preserve unchanged Stake data;
unobserved Stake-data mutations remain pending until raw bytes corroborate them. Original gaps are
audited against finalized getBlocks/getBlock results and the captured parent-hash/height chain.
The public RPC explicitly rejected version 0 for slot 468703380 and required version 1, contrary to
the common maxSupportedTransactionVersion=0 assumption. The exact rejection is pinned in the repair
manifest and a real V1 transaction is a codec fixture. Bootstrap generation `opened_slot` and registry
`valid_from` mean first observed in this window; they do not claim historical creation dates.

Prefunding is read in instruction order. Multiple or incomplete sponsor sources go to suspense rather
than inferring sponsorship from the final balance. These are conservative prototype limits, not income.

Partitioned inflation changes delegation stake and credits_observed. The prototype reconstructs
missing RPC-gap states using the runtime reward amount plus independently fetched, finalized
getVoteAccounts epochCredits, preserving every other byte including padding. These counters are
SHA-256 pinned enrichment inputs, never taken from closing checkpoint B. All available captured
no-signature writes test the same patch, followed by a full raw-byte checkpoint comparison.
The real reward fixture records pre-end data, the runtime receipt, vote credits and captured
post-credit bytes. Accounts with missing credits or unsupported mutations remain in suspense.

Boundary data corrected the research's Staking-only assumption. Agave emits DeactivatedStake (5)
for final inflation when stake is inactive at distribution; getInflationReward includes both 3 and 5.
Zero-reward partition entries can update credits without appearing in block rewards. The prototype
places those state-only updates using SipHasher13(epoch-parent-hash || pubkey), multiplied by the
partition count and shifted right 64 bits, then resolves the partition's block height. It creates
no income receipt for a credits-only update. Independent vote counters supply the new credits.

Checked sources: [Agave distribution at 91aa53d](https://github.com/anza-xyz/agave/blob/91aa53d267cc7b4d066bf13ba4ce999d08009b45/runtime/src/bank/partitioned_epoch_rewards/distribution.rs),
[reward calculation at the same commit](https://github.com/anza-xyz/agave/blob/91aa53d267cc7b4d066bf13ba4ce999d08009b45/runtime/src/inflation_rewards/mod.rs),
[official partition hasher](https://github.com/anza-xyz/solana-sdk/blob/master/epoch-rewards-hasher/src/lib.rs),
[RPC inflation reward filter](https://docs.rs/crate/solana-rpc/4.4.1/source/src/rpc.rs).

## Historical claims (earned epoch 1080)

`history.rs` adds proof reconstruction, off-curve PDA derivation, distribution/ClaimStatus
and Settlement account parsing, SettlementClaims bits and CloseSettlement self-CPI events.
The real fixtures in `tests/fixtures/history-mainnet-1080.json` contain unchanged instruction
bytes from finalized RPC transactions, raw account bytes, signatures and expected roots.
They include Native tip and Bonds receipts, a non-Native priority-fee receipt, a historical
close event and the small 64-byte live SettlementClaims account that exposed the padding ABI.

Pinned primary sources: Jito programs `ce1dfb6b3f6c423bf206ec1f24df911d292aa409`,
Jito tip-router `0fa020103872fc3fe5833891d9e22b2a714ff684`, Validator Bonds
`0d8b612cbf85de3297c114bc6343d59a2435e184`. `constants.rs` explicitly reserves **56 bytes**
for the SettlementClaims header even though serialized fields occupy 49; bitmap bits are
MSB-first. Priority-fee ClaimStatus is payer/expiry only, unlike tip status's
claimed/claimant/payer/slot/amount/expiry. Parsing one layout as the other is invalid.

The sparse archive adapter pins Yellowstone Faithful
`fe631879f3830447ff481cba07e54b3cea4891c6`. Each CAR node's indexed CID and SHA-256 digest
are verified before reward decoding. The bounded protobuf projection preserves reward enum
integers, including DeactivatedStake (5) and VATDebit (6). Only types 3/5 are inflation;
other Native balance effects are retained as unknown, not silently folded into inflation.
