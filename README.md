# Stake Rewards Ledger

A Rust CLI for verifying Solana staking inflation. The ledger also reconciles Marinade Native stake accounts and classifies Jito and Validator Bonds receipts in captured windows.

## Try the offline demo

From a checkout, use Rust 1.93 or later and the native build tools for your platform (a C/C++ compiler and linker). Cargo downloads the locked dependencies on the first build. Subsequent demo runs can use Cargo’s `--offline` flag.

```sh
cargo run --locked -p rewards-cli -- demo
```

The CLI reads four saved inflation credits from mainnet epoch 1084. It matches the amounts and post-credit balances against the reward entries from finalized block 468720308. The verified subtotal is 1,974,616 lamports. A second scenario withholds the block and shows four unverified credits.

## Check a wallet

```sh
cargo run --locked -p rewards-cli -- stake-rewards --epoch 1084 --wallet YOUR_WITHDRAW_AUTHORITY
```

Use `--stake-account ADDRESS` to include an explicit stake account. Both flags can be repeated. Wallet discovery reflects present withdrawal authority. Known closed accounts can be checked by address if the RPC provider serves the historical reward and block.

To check the example against a live archival RPC, run:

```sh
cargo run --locked -p rewards-cli -- stake-rewards --epoch 1084 \
  --stake-account 13NwTqFfhkYmGdmtcKkfNtYz8f3SbCKKhp4aZFnia3F
```

The saved inflation credit for this account is 132,141 lamports. Pass `--rpc URL` to choose the provider. The result verifies the reward amount and post-credit balance against the matching stake reward in the finalized block. The verified subtotal excludes missing or conflicting evidence. It covers inflation only. The separate Marinade capture workflow accounts for MEV and Validator Bonds receipts.

## Workspace

The rewards-core crate implements decoding, reconciliation and SQLite storage. The rewards-cli crate provides the demo, wallet queries, capture import and report commands. The optional rewards-recorder binary captures Yellowstone gRPC events. Its build uses a bundled Protocol Buffers compiler. Set `PROTOC` to override it. Live recording requires a provider endpoint and credentials.

```sh
cargo test --locked --workspace
cargo run --locked -p rewards-cli -- --help
```

The source is MIT licensed. The bundled Yellowstone protocol definitions carry their upstream license in crates/rewards-recorder/proto.
