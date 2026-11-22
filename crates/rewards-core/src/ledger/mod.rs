//! Deterministic ledger engine, evidence replay, reconciliation and persistence.
use crate::{
    decode::{self, Claim, StakeInstruction as S, SystemInstruction as Y},
    ingest,
    model::{Account, Instruction, Transaction, array, number, signed, text},
};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

mod engine;
mod evidence;
mod persistence;
mod proof;

pub use engine::{Engine, Flow, Lineage, Receipt, StateObservation, Suspense};
pub use evidence::Evidence;
use persistence::persist;
pub use persistence::{counts, inflation_totals, proof};
pub use proof::{Proof, UserSummary, build};
