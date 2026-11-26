mod backfill;
mod backtest;
mod direct_stake;
mod earned;
mod inflation_cache;
mod ledger_compare;
mod verify;
use anyhow::Result;
use clap::{Parser, Subcommand};
use rewards_core::{ingest, ledger, report};
use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Parser)]
#[command(about = "Evidence-backed Solana staking rewards ledger")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Replay verified and missing-block cases from a bundled mainnet inflation sample.
    Demo,
    /// Collect, verify, and report the pinned historical epoch-1080 account audit.
    Backtest {
        /// Earned epoch to audit; the historical backtest currently supports only 1080.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
        /// Historical evidence parent directory; each earned epoch gets a subdirectory.
        #[arg(long, default_value = "data/backtest")]
        out: PathBuf,
        /// Historical stage, such as sources, history, analyze, verify-manifest, determinism, or report.
        #[arg(long, default_value = "select")]
        stage: String,
        /// Number of stratified historical users to select.
        #[arg(long, default_value_t = 300)]
        sample: usize,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
        /// Maximum concurrent collection workers.
        #[arg(long, default_value_t = 4)]
        jobs: usize,
        /// Optional historical discovery limit; 0 permits unrestricted discovery.
        #[arg(long, default_value_t = 750)]
        history_address_limit: usize,
    },
    /// Cache finalized validator vote credits for inflation state replay.
    VoteCredits {
        /// Capture root containing JSONL streams and snapshots.
        #[arg(long)]
        capture: PathBuf,
        /// Earned epoch whose rewards are being audited.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
    },
    /// Cache all-address inflation RPC responses for an earned epoch.
    InflationFetch {
        /// Capture root containing JSONL streams and snapshots.
        #[arg(long)]
        capture: PathBuf,
        /// Earned epoch whose rewards are being audited.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
    },
    /// Verify every admitted window slot later reached finalized status.
    FinalityCheck {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
    },
    /// Annotate ownership recipients with current finalized account owners.
    CounterpartyCheck {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
    },
    /// Write targeted finalized-slot evidence to an isolated capture overlay.
    RepairFinality {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Prepared isolated overlay for new finality repair files.
        #[arg(long)]
        out: PathBuf,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
    },
    /// Recover transactions referenced by captured account-write signatures.
    RepairSignatures {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Prepared isolated overlay for new signature repair files.
        #[arg(long)]
        out: PathBuf,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
    },
    /// Fetch finalized blocks and relevant transactions for an inclusive slot range.
    Backfill {
        /// Capture root containing JSONL streams and snapshots.
        #[arg(long)]
        capture: PathBuf,
        /// First slot to backfill, inclusive.
        #[arg(long)]
        from: u64,
        /// Last slot to backfill, inclusive.
        #[arg(long)]
        to: u64,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
        /// Maximum concurrent collection workers.
        #[arg(long, default_value_t = 4)]
        jobs: usize,
    },
    /// Pin complete capture prefixes, snapshots, and enrichment with SHA-256 hashes.
    Freeze {
        /// Capture root containing JSONL streams and snapshots.
        #[arg(long)]
        capture: PathBuf,
        /// New JSON manifest file to write.
        #[arg(long)]
        out: PathBuf,
    },
    /// Import capture evidence using optional frozen byte limits and hashes.
    Load {
        /// Capture root containing JSONL streams and snapshots.
        #[arg(long)]
        capture: PathBuf,
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Frozen input manifest; omit to pin the current complete capture prefixes.
        #[arg(long)]
        manifest: Option<PathBuf>,
    },
    /// Build the user ledger and publication gates between two snapshot labels.
    Reconcile {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Opening snapshot label.
        #[arg(long)]
        start: String,
        /// Closing snapshot label.
        #[arg(long)]
        end: String,
    },
    /// Verify inflation partition completion using the sysvar or a prior proof.
    PartitionCheck {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Earned epoch whose rewards are being audited.
        #[arg(long,value_parser=parse_epoch)]
        epoch: u64,
        /// Earlier verified database containing a completed partition witness.
        #[arg(long)]
        prior_db: Option<PathBuf>,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
    },
    /// Audit inflation reward distribution, account uniqueness, and state patches.
    DistributionCheck {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Earned epoch whose rewards are being audited.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
    },
    /// Compare ledger inflation receipts with finalized getInflationReward results.
    InflationCheck {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Earned epoch whose rewards are being audited.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
        /// Deterministic sample size; 0 checks every eligible account.
        #[arg(long, default_value_t = 2000)]
        sample: usize,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
    },
    /// Rebuild frozen inputs in a fresh database and check identical ledger hashes.
    Determinism {
        /// Capture root containing JSONL streams and snapshots.
        #[arg(long)]
        capture: PathBuf,
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
    },
    /// Authenticate earned-epoch reward allocations, receipts, and claimable balances.
    EarnedCheck {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Earned epoch whose rewards are being audited.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
        /// Earned-evidence parent directory; collection uses an epoch subdirectory.
        #[arg(long)]
        out: PathBuf,
        /// Stage: all, sources, reconstruct, state, verify, project, or verify-manifest.
        #[arg(long, default_value = "all")]
        stage: String,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long, default_value=verify::RPC)]
        rpc: String,
        /// Maximum concurrent collection workers.
        #[arg(long, default_value_t = 4)]
        jobs: usize,
    },
    /// Cache production ledger responses for snapshot users before reconciliation.
    LedgerPrefetch {
        /// Capture root containing JSONL streams and snapshots.
        #[arg(long)]
        capture: PathBuf,
        /// Opening snapshot label.
        #[arg(long)]
        start: String,
        /// Closing snapshot label.
        #[arg(long)]
        end: String,
        /// Earned epoch whose rewards are being audited.
        #[arg(long, value_parser=parse_epoch)]
        epoch: u64,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
    },
    /// Compare all window users with the production Marinade receipt ledger.
    #[command(alias = "api-compare")]
    LedgerCompare {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Earned epoch whose rewards are being audited.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
        /// Stage: all (fetch and compare), fetch, or analyze (cached responses only).
        #[arg(long, default_value = "all")]
        stage: String,
        /// Withdrawer to compare using both Max Yield-only and Max Yield-plus-exit perimeters.
        #[arg(long)]
        perimeter_control: Option<String>,
    },
    /// Write a readable Markdown report and full local JSON evidence.
    Report {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Directory for generated Markdown reports.
        #[arg(long, default_value = "reports")]
        out: PathBuf,
    },
    /// Show one withdrawer's earned-epoch rails, receipts, and capital flows.
    User {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Withdrawer public key to inspect.
        #[arg(long)]
        user: String,
        /// Earned epoch whose rewards are being audited.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
    },
    /// Verify Solana inflation credits for wallet-discovered or explicit stake accounts.
    StakeRewards {
        /// Current withdraw authority to look up. Repeat for multiple wallets.
        #[arg(long, value_parser = direct_stake::parse_pubkey, required_unless_present = "stake_account")]
        wallet: Vec<String>,
        /// Stake account to check, including historical accounts. Repeat for multiple accounts.
        #[arg(long, value_parser = direct_stake::parse_pubkey)]
        stake_account: Vec<String>,
        /// Earned epoch to check.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
        /// Solana JSON-RPC endpoint for finalized account and reward evidence.
        #[arg(long, default_value = verify::RPC)]
        rpc: String,
    },
    /// Show imported and derived database row counts.
    Counts {
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
    },
    /// Append uniquely labelled finalized snapshots for both Native stakers.
    Snapshot {
        /// Capture root containing JSONL streams and snapshots.
        #[arg(long)]
        capture: PathBuf,
        /// Fresh snapshot label; existing labels are never overwritten.
        #[arg(long, default_value = "latest")]
        label: String,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
    },
    /// Load, reconcile, verify inflation and determinism, then generate a report.
    Run {
        /// Capture root containing JSONL streams and snapshots.
        #[arg(long)]
        capture: PathBuf,
        /// Frozen input manifest; omit to pin the current complete capture prefixes.
        #[arg(long)]
        manifest: Option<PathBuf>,
        /// SQLite database for this window's evidence and derived ledger.
        #[arg(long)]
        db: PathBuf,
        /// Opening snapshot label.
        #[arg(long, default_value = "initial")]
        start: String,
        /// Closing snapshot label.
        #[arg(long)]
        end: String,
        /// Earned epoch whose rewards are being audited.
        #[arg(long, value_parser = parse_epoch)]
        epoch: u64,
        /// Deterministic sample size; 0 checks every eligible account.
        #[arg(long, default_value_t = 2000)]
        sample: usize,
        /// Solana JSON-RPC endpoint for finalized evidence.
        #[arg(long,default_value=verify::RPC)]
        rpc: String,
        /// Directory for generated Markdown reports.
        #[arg(long, default_value = "reports")]
        out: PathBuf,
    },
}
fn main() -> Result<()> {
    match Cli::parse().command {
        Command::Demo => output(&direct_stake::demo()?)?,
        Command::Backtest {
            epoch,
            out,
            stage,
            sample,
            rpc,
            jobs,
            history_address_limit,
        } => output(&backtest::run(
            epoch,
            &out,
            &stage,
            sample,
            &rpc,
            jobs,
            history_address_limit,
        )?)?,
        Command::VoteCredits {
            capture,
            epoch,
            rpc,
        } => output(&verify::vote_credits(&capture, epoch, &rpc)?)?,
        Command::InflationFetch {
            capture,
            epoch,
            rpc,
        } => output(&inflation_cache::fetch(&capture, epoch, &rpc)?)?,
        Command::FinalityCheck { db } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            let start = p
                .snapshot_cuts
                .get("opening")
                .and_then(|cuts| cuts.values().min().copied())
                .unwrap_or(p.start_slot);
            let mut v = rewards_core::finality::audit(&c, start, p.end_slot)?;
            v["ledger_hash"] = json!(p.ledger_hash);
            report::save_verifier(&c, &p.window, "finality", &v)?;
            output(&v)?;
        }
        Command::CounterpartyCheck { db, rpc } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            output(&verify::counterparties(&c, &p, &rpc)?)?;
        }
        Command::RepairFinality { db, out, rpc } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            output(&backfill::repair_finality(&c, &p, &out, &rpc)?)?;
        }
        Command::RepairSignatures { db, out, rpc } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            output(&backfill::repair_signatures(&c, &p, &out, &rpc)?)?;
        }
        Command::Backfill {
            capture,
            from,
            to,
            rpc,
            jobs,
        } => output(&backfill::run(&capture, from, to, &rpc, jobs)?)?,
        Command::Freeze { capture, out } => {
            parent(&out)?;
            let manifest = ingest::freeze(&capture)?;
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&out)?;
            serde_json::to_writer_pretty(&mut file, &manifest)?;
            file.sync_all()?;
            output(
                &json!({"manifest":out,"files":manifest.files.len(),"snapshots":manifest.snapshots.len()}),
            )?;
        }
        Command::Load {
            capture,
            db,
            manifest,
        } => {
            parent(&db)?;
            let mut c = ingest::open(db)?;
            let m = if let Some(path) = manifest {
                serde_json::from_slice(&fs::read(path)?)?
            } else {
                ingest::freeze(&capture)?
            };
            output(&ingest::import(&mut c, &capture, &m)?)?;
        }
        Command::Reconcile { db, start, end } => {
            let mut c = ingest::open(db)?;
            let p = ledger::build(&mut c, &start, &end)?;
            print_proof(&p)?;
        }
        Command::PartitionCheck {
            db,
            epoch,
            rpc,
            prior_db,
        } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            if let Some(prior) = prior_db {
                output(&verify::epoch_rewards_from_prior(&c, &p, epoch, &prior)?)?;
            } else {
                output(&verify::epoch_rewards(&c, &p, &rpc, epoch)?)?;
            }
        }
        Command::DistributionCheck { db, epoch } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            let v = rewards_core::inflation::audit(&c, &p, epoch)?;
            report::save_verifier(&c, &p.window, "distribution", &v)?;
            output(&v)?;
        }
        Command::InflationCheck {
            db,
            epoch,
            sample,
            rpc,
        } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            output(&verify::inflation(&c, &p, epoch, sample, &rpc)?)?;
        }
        Command::Determinism { capture, db } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            output(&verify::determinism(&c, &p, &capture)?)?;
        }
        Command::EarnedCheck {
            db,
            epoch,
            out,
            stage,
            rpc,
            jobs,
        } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            output(&earned::run(&c, &p, epoch, &out, &stage, &rpc, jobs)?)?;
        }
        Command::LedgerPrefetch {
            capture,
            start,
            end,
            epoch,
            rpc,
        } => {
            output(&ledger_compare::prefetch(
                &capture, &start, &end, epoch, &rpc,
            )?)?;
        }
        Command::LedgerCompare {
            db,
            epoch,
            stage,
            perimeter_control,
        } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            output(&ledger_compare::run(
                &c,
                &p,
                epoch,
                &stage,
                perimeter_control.as_deref(),
            )?)?;
        }
        Command::Report { db, out } => {
            let c = ingest::open(db)?;
            write_report(&c, &out)?;
        }
        Command::User { db, user, epoch } => {
            let c = ingest::open(db)?;
            let p = ledger::proof(&c)?;
            output(&rewards_core::earned::user(&c, &p, &user, epoch)?)?;
        }
        Command::StakeRewards {
            wallet,
            stake_account,
            epoch,
            rpc,
        } => output(&direct_stake::run(&wallet, &stake_account, epoch, &rpc)?)?,
        Command::Counts { db } => {
            output(&ledger::counts(&ingest::open(db)?)?)?;
        }
        Command::Snapshot {
            capture,
            label,
            rpc,
        } => verify::snapshot(&capture, &label, &rpc)?,
        Command::Run {
            capture,
            manifest,
            db,
            start,
            end,
            epoch,
            sample,
            rpc,
            out,
        } => {
            parent(&db)?;
            let mut c = ingest::open(db)?;
            let m = if let Some(path) = manifest {
                serde_json::from_slice(&fs::read(path)?)?
            } else {
                ingest::freeze(&capture)?
            };
            output(&ingest::import(&mut c, &capture, &m)?)?;
            let p = ledger::build(&mut c, &start, &end)?;
            print_proof(&p)?;
            output(&verify::determinism(&c, &p, &capture)?)?;
            output(&verify::inflation(&c, &p, epoch, sample, &rpc)?)?;
            output(&verify::epoch_rewards(&c, &p, &rpc, epoch)?)?;
            if p.end_slot >= (epoch + 1) * rewards_core::MAINNET_SLOTS_PER_EPOCH {
                let v = rewards_core::inflation::audit(&c, &p, epoch)?;
                report::save_verifier(&c, &p.window, "distribution", &v)?;
                output(&v)?;
            }
            write_report(&c, &out)?;
        }
    }
    Ok(())
}
fn output(v: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(v)?);
    Ok(())
}
fn parent(path: &Path) -> Result<()> {
    if let Some(p) = path.parent()
        && !p.as_os_str().is_empty()
    {
        fs::create_dir_all(p)?;
    }
    Ok(())
}
fn print_proof(p: &ledger::Proof) -> Result<()> {
    output(
        &json!({"window":p.window,"slots":[p.start_slot,p.end_slot],"accounts":[p.opening_accounts,p.closing_accounts],"users":p.users.len(),"reconciled":p.users.iter().filter(|u|u.reconciled).count(),"publishable":p.users.iter().filter(|u|u.publishable).count(),"stream_checked":p.stream_accounts_checked,"stream_mismatches":p.stream_mismatches.len(),"suspense":p.suspense.len(),"coverage_issues":p.coverage_issues,"ledger_hash":p.ledger_hash,"receipts":p.receipts.len(),"flows":p.flows.len()}),
    )
}
fn write_report(c: &rusqlite::Connection, out: &Path) -> Result<()> {
    let p = ledger::proof(c)?;
    fs::create_dir_all(out)?;
    let path = out.join(format!("{}.md", p.window));
    fs::write(&path, report::markdown(c, &p)?)?;
    let mut verifiers = serde_json::Map::new();
    let mut query =
        c.prepare("SELECT kind,json FROM verifier_results WHERE window=?1 ORDER BY kind")?;
    for row in query.query_map([&p.window], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (kind, raw) = row?;
        verifiers.insert(kind, serde_json::from_str(&raw)?);
    }
    fs::create_dir_all("data/reports")?;
    fs::write(
        Path::new("data/reports").join(format!("{}-verifiers.json", p.window)),
        serde_json::to_vec_pretty(&verifiers)?,
    )?;
    // Complete per-user JSON is generated locally; the concise report stays reviewable in git.
    fs::create_dir_all("data/reports")?;
    fs::write(
        Path::new("data/reports").join(format!("{}.json", p.window)),
        serde_json::to_vec_pretty(&p)?,
    )?;
    output(&json!({"report":path,"json":format!("data/reports/{}.json",p.window)}))
}

fn parse_epoch(value: &str) -> std::result::Result<u64, String> {
    let epoch: u64 = value
        .parse()
        .map_err(|_| "expected an unsigned epoch".to_owned())?;
    epoch
        .checked_add(2)
        .and_then(|e| e.checked_mul(rewards_core::MAINNET_SLOTS_PER_EPOCH))
        .ok_or_else(|| "epoch exceeds the supported slot range".to_owned())?;
    Ok(epoch)
}
