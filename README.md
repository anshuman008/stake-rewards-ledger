# Stake Rewards Ledger

Stake Rewards Ledger is a Rust CLI for answering **“How much SOL did these stake accounts receive in staking rewards this epoch?”** Give it a wallet or a list of stake accounts and it checks each inflation credit against the finalized Solana block that paid it. For Marinade Native, a separate ledger follows account splits, merges, and authority changes and reconciles rewards across a captured time window.

## Try it offline

From a checkout, use Rust 1.93 or later and a C/C++ compiler and linker. Cargo downloads dependencies on the first build. The demo runs entirely on bundled data.

```sh
cargo run --locked -p rewards-cli -- demo
```

The fixture contains four stake accounts from epoch **1084**. The CLI runs the same verification code twice and prints JSON. These are the results to look for.

| Evidence available | Verified accounts | Unverified accounts | Verified subtotal |
| --- | ---: | ---: | ---: |
| Reward entries from finalized block 468720308 | 4 | 0 | 1,974,616 lamports |
| Same inflation responses, block withheld | 0 | 4 | 0 lamports |

In the second run, all four credits still appear in the inflation responses. The verified subtotal drops to zero because the CLI can no longer confirm them. [Demo fixture](crates/rewards-cli/src/fixtures/stake-rewards-1084.json)

## Check a live account or wallet

This example checks one of the demo accounts against mainnet. Its recorded credit for epoch 1084 is **132,141 lamports**.

```sh
cargo run --locked -p rewards-cli -- stake-rewards --epoch 1084 \
  --stake-account 13NwTqFfhkYmGdmtcKkfNtYz8f3SbCKKhp4aZFnia3F
```

Use `--wallet YOUR_WITHDRAW_AUTHORITY` to discover stake accounts. Repeat either flag to combine wallets and explicit accounts. Overlapping selections count once. Use `--rpc URL` when your default provider lacks historical blocks.

Wallet discovery uses the **current** withdrawal authority. To check a closed stake account, pass its address explicitly. The result verifies how much that account received. Attributing the payment to a past owner requires historical ownership evidence.

## Architecture

### On-demand inflation verification

```mermaid
flowchart LR
    wallet["Wallet"] --> discover["Discover stake accounts by withdraw authority"]
    discover --> credits["Fetch epoch inflation credits"]
    explicit["Stake account addresses"] --> credits
    credits --> verify["Match each credit to its finalized block"]
    verify --> statement["Per-account status and verified subtotal"]
```

The CLI calls `getInflationReward` for the selected addresses and groups the responses by payment slot. It fetches each distinct block once. A verified credit requires exactly one matching staking reward for the address, with the same amount and post-credit balance. All amounts use integer lamports. [Verification code](crates/rewards-cli/src/direct_stake.rs)

| Account status | Meaning |
| --- | --- |
| `verified_credit` | The inflation response and finalized block agree. The credit counts toward the subtotal. |
| `no_rpc_credit` | The RPC returned a null inflation entry for this account and epoch. |
| `block_rewards_unavailable` | The block response lacked the reward list needed to check the credit. |
| `block_reward_mismatch` | The block contained no unique matching staking reward with the expected amount and balance. |

### Marinade Native capture and replay

```mermaid
flowchart TD
    stream["Yellowstone gRPC stream"] --> recorder["Rust recorder"]
    rpc["Solana RPC"] -->|Stake snapshots| recorder
    recorder --> files["Local JSONL events and stake snapshots"]
    rpc -->|Targeted backfill| files
    files -->|Freeze inputs and load| db[("SQLite")]
    db --> replay["Replay stake changes and classify receipts"]
    replay --> reconcile["Reconcile balances by withdraw authority"]
    reconcile --> report["User report with amounts and pending reasons"]
```

The recorder watches Marinade Native Max Yield and exit accounts, relevant transactions, and slot updates. Raw files preserve what the recorder saw. A manifest pins the input lengths and hashes so a later run can rebuild the SQLite ledger from the same evidence. [Recorder](crates/rewards-recorder/src/lib.rs) · [Capture import](crates/rewards-core/src/ingest.rs)

The ledger groups stake accounts by withdrawal authority. If one account splits into two under the same authority, the user’s total stays the same. For each user it checks whether **opening balance + classified net flows = closing balance**. Deposits, withdrawals, and ownership changes are tracked separately from rewards. A capture gap, unresolved movement, or unexplained balance difference keeps the affected statement pending. [Reconciliation](crates/rewards-core/src/ledger/proof.rs)

| Reward source | Evidence the ledger uses |
| --- | --- |
| Solana inflation | Runtime staking reward entries in blocks, cross-checked against epoch inflation responses. |
| Jito MEV | Tip Distribution claim instructions identify receipts. Published distribution roots can also authenticate allocations for the earned epoch. |
| Validator Bonds | A settlement claim and its matching stake withdrawal identify a payment. Unsubmitted allocations remain unknown when the settlement tree is private. |

A receipt records **when SOL arrived**. An allocation records **which epoch earned it**. A Jito payout can arrive after the epoch that generated it, so these amounts are reported separately. [Instruction decoders](crates/rewards-core/DECODERS.md) · [Earned-epoch reporting](crates/rewards-core/src/earned.rs)

## Development

The workspace has three crates. [rewards-core](crates/rewards-core) implements decoding, accounting, and reconciliation. [rewards-cli](crates/rewards-cli) provides wallet queries, replay, historical audits, and reports. [rewards-recorder](crates/rewards-recorder) records a live Yellowstone feed using provider credentials and a dedicated capture directory. Its build uses a bundled Protocol Buffers compiler and accepts a `PROTOC` override.

```sh
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo run --locked -p rewards-cli -- --help
cargo run --locked -p rewards-recorder -- --help
```

The project uses the [MIT license](LICENSE). The vendored Yellowstone schemas carry their [upstream Apache 2.0 license](crates/rewards-recorder/proto/LICENSE_APACHE2).
