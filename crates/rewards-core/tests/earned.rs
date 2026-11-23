use rewards_core::{
    earned, ingest,
    ledger::{Proof, UserSummary},
    report,
};
use serde_json::json;
use std::collections::BTreeMap;
fn proof() -> Proof {
    Proof {
        gap_assessments: vec![],
        window: "a--b".into(),
        start_label: "a".into(),
        end_label: "b".into(),
        start_slot: 468_717_334,
        end_slot: 469_008_862,
        snapshot_cuts: BTreeMap::new(),
        opening_accounts: 1,
        closing_accounts: 1,
        users: vec![UserSummary {
            user: "owner".into(),
            opening_lamports: "1".into(),
            closing_lamports: "1".into(),
            flows: BTreeMap::new(),
            classified_lamports: "0".into(),
            residual_lamports: "0".into(),
            reconciled: true,
            publishable: true,
            reasons: vec![],
            address_role: String::new(),
        }],
        stream_accounts_checked: 1,
        stream_mismatches: vec![],
        suspense: vec![],
        coverage_issues: vec![],
        capture_events: vec![],
        ledger_hash: "hash".into(),
        flows: vec![],
        receipts: vec![],
        lineage: vec![],
        tx_conservation_errors: 0,
        source_status: BTreeMap::new(),
    }
}
#[test]
fn private_bonds_are_unknown_even_when_all_observed_balances_reconcile() {
    let c = ingest::open(":memory:").unwrap();
    let p = proof();
    let u = earned::user(&c, &p, "owner", 1084).unwrap();
    assert_eq!(
        u["rails"]["bonds"]["status"],
        "pending_expected_after_slot_469442000"
    );
    assert!(u["rails"]["bonds"]["entitled_lamports"].is_null());
    assert!(u["rails"]["bonds"]["claimable_lamports"].is_null());
    assert_eq!(u["complete_earned_epoch"], false);
    let mut later = p.clone();
    later.end_slot = 469_500_000;
    assert_eq!(
        earned::user(&c, &later, "owner", 1084).unwrap()["rails"]["bonds"]["status"],
        "unverifiable_private_tree"
    );
}
#[test]
fn earned_projection_requires_matching_hash_and_all_rails_to_finish() {
    let c = ingest::open(":memory:").unwrap();
    let mut p = proof();
    for (kind, v) in [
        (
            "inflation",
            json!({"status":"passed","earned_epoch":1084,"ledger_hash":"hash","selected":1,"universe":1}),
        ),
        (
            "distribution",
            json!({"status":"passed","earned_epoch":1084,"ledger_hash":"hash","selected":1,"universe":1}),
        ),
        (
            "epoch_rewards",
            json!({"status":"complete_at_checkpoint","earned_epoch":1084,"ledger_hash":"hash"}),
        ),
        (
            "determinism",
            json!({"status":"passed","original_hash":"hash"}),
        ),
    ] {
        report::save_verifier(&c, &p.window, kind, &v).unwrap();
    }
    let rails = json!({"jito_mev":{"received_lamports":"0","entitled_lamports":"0","claimable_lamports":"0","status":"settled","proven_absent":true,"receipts":[]},"bonds":{"received_lamports":"0","entitled_lamports":"0","claimable_lamports":"0","status":"settled","proven_absent":true,"receipts":[]}});
    report::save_verifier(
        &c,
        &p.window,
        "earned_1084",
        &json!({"earned_epoch":1084,"ledger_hash":"hash","users":{"owner":rails},"receipts":[]}),
    )
    .unwrap();
    assert_eq!(
        earned::user(&c, &p, "owner", 1084).unwrap()["complete_earned_epoch"],
        true
    );
    let mut late = p.clone();
    late.start_slot = 468_730_000;
    assert!(!earned::inflation_ready(&c, &late, 1084).unwrap());
    p.users[0].publishable = false;
    assert_eq!(
        earned::user(&c, &p, "owner", 1084).unwrap()["complete_earned_epoch"],
        false
    );
    p.users[0].publishable = true;
    p.ledger_hash = "different".into();
    let u = earned::user(&c, &p, "owner", 1084).unwrap();
    assert_eq!(u["complete_earned_epoch"], false);
    assert_eq!(u["rails"]["jito_mev"]["status"], "pending_verification");
}

#[test]
fn unsupported_live_transaction_rolls_back_partial_financial_postings() {
    use rewards_core::{
        decode::{Delegation, StakeState},
        ledger::Engine,
        model::{Account, Instruction, Transaction},
    };
    let native = "native".to_owned();
    let source = "external".to_owned();
    let destination = "destination".to_owned();
    let account = Account {
        pubkey: native.clone(),
        lamports: 100,
        data_b64: String::new(),
        state: StakeState {
            staker: rewards_core::MAX_YIELD.into(),
            withdrawer: "owner".into(),
            delegation: None::<Delegation>,
            ..StakeState::default()
        },
        slot: 1,
        signature: None,
        write_version: 0,
    };
    let mut e = Engine::new(
        BTreeMap::from([(native.clone(), account)]),
        BTreeMap::new(),
        &[],
    );
    let transfer = |path: &str, src: String, dst: String, amount: u64| Instruction {
        path: path.into(),
        program: rewards_core::SYSTEM.into(),
        accounts: vec![src, dst],
        data: [2u32.to_le_bytes().to_vec(), amount.to_le_bytes().to_vec()].concat(),
        ancestors: vec![],
    };
    let t = Transaction {
        provenance: "yellowstone".into(),
        signature: "unsupported".into(),
        slot: 2,
        index: 0,
        keys: vec![
            native.clone(),
            source.clone(),
            destination.clone(),
            "unmodelled_program_source".into(),
        ],
        pre: vec![100, 0, 0, 4],
        post: vec![99, 0, 5, 0],
        fee: 0,
        instructions: vec![
            transfer("0", native.clone(), source.clone(), 1),
            transfer("1", source, destination, 5),
        ],
        failed: false,
    };
    e.transaction_or_pending(&t).unwrap();
    assert_eq!(e.accounts[&native].lamports, 99);
    assert!(!e.flows.iter().any(|f| f.kind == "withdrawal_out"));
    assert!(
        e.flows
            .iter()
            .any(|f| f.kind == "unknown" && f.lamports == "-1")
    );
    assert!(
        e.suspense
            .iter()
            .any(|s| s.reason.contains("partial postings rolled back"))
    );
    assert!(e.receipts.is_empty());
}

#[test]
fn first_seen_bonds_claim_books_proven_reward_and_keeps_prior_principal_unknown() {
    use rewards_core::{
        ledger::Engine,
        model::{Account, Transaction},
    };
    let f: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/bonds-first-seen.json")).unwrap();
    let write = Account::stream(&f["write"]).unwrap();
    let t = Transaction::parse(&f["transaction"]).unwrap();
    let mut e = Engine::new(
        BTreeMap::new(),
        BTreeMap::new(),
        std::slice::from_ref(&write),
    );
    e.require_stream_writes = true;
    e.transaction(&t).unwrap();
    e.write(&write);
    assert_eq!(e.receipts.len(), 1);
    assert_eq!(e.receipts[0].rail, "bonds_settlement");
    assert_eq!(e.receipts[0].lamports, "186");
    assert_eq!(e.receipts[0].user, write.state.withdrawer);
    assert!(
        e.flows
            .iter()
            .any(|f| f.kind == "unknown" && f.lamports == "2282880")
    );
    assert!(
        !e.flows
            .iter()
            .any(|f| f.kind == "unknown" && f.lamports == "2283066")
    );
    assert!(
        e.suspense
            .iter()
            .any(|s| s.reason.contains("prior principal remain unknown"))
    );
    assert_eq!(e.accounts[&write.pubkey].lamports, 2283066);
    assert!(e.accounts[&write.pubkey].data_b64 == write.data_b64);
    // Corroboration must bind the same authority pair, not merely the same address/slot.
    let mut unrelated = write.clone();
    unrelated.state.withdrawer = "another_owner".into();
    let mut rejected = Engine::new(
        BTreeMap::new(),
        BTreeMap::new(),
        std::slice::from_ref(&unrelated),
    );
    rejected.transaction(&t).unwrap();
    assert!(rejected.receipts.is_empty());
}

#[test]
fn unknown_native_withdrawer_is_not_a_user_or_a_classified_capital_flow() {
    use rewards_core::{ledger::Engine, model::Account};
    let f: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/bonds-first-seen.json")).unwrap();
    let known = Account::stream(&f["write"]).unwrap();
    let mut anonymous = known.clone();
    anonymous.slot = known.slot - 1;
    anonymous.state.withdrawer.clear();
    assert!(anonymous.user().is_none());
    let mut e = Engine::new(
        BTreeMap::from([(anonymous.pubkey.clone(), anonymous)]),
        BTreeMap::new(),
        &[],
    );
    e.write(&known);
    assert!(e.flows.iter().all(|f| !f.user.is_empty()));
    assert!(
        e.flows
            .iter()
            .any(|f| f.kind == "unknown" && f.user == known.state.withdrawer)
    );
    assert!(
        e.suspense
            .iter()
            .any(|s| s.user == known.state.withdrawer && s.reason.contains("entry history"))
    );
}

#[test]
fn transient_sale_receiver_is_not_a_published_user_role() {
    use rewards_core::ledger::Flow;
    let mut u = proof().users.remove(0);
    u.opening_lamports = "0".into();
    u.closing_lamports = "0".into();
    let row = |kind: &str, amount: &str, slot| Flow {
        key: kind.into(),
        event: kind.into(),
        slot,
        user: u.user.clone(),
        pubkey: "stake".into(),
        kind: kind.into(),
        lamports: amount.into(),
        evidence: "test".into(),
        payer: None,
    };
    let mut rows = vec![
        row("ownership_in", "100", 10),
        row("withdrawal_out", "-100", 12),
    ];
    assert!(rewards_core::identity::transit(&u, &rows));
    rows[1].kind = "product_out".into();
    assert!(rewards_core::identity::transit(&u, &rows));
    rows.push(row("deposit_in", "1", 11));
    assert!(!rewards_core::identity::transit(&u, &rows));
    let pda = rewards_core::history::find_program_address(&[b"receiver"], rewards_core::PROXY)
        .unwrap()
        .0;
    assert!(rewards_core::identity::off_curve(&pda).unwrap());
}

#[test]
fn signature_repair_classifies_real_pure_system_credit_with_raw_write() {
    use rewards_core::{
        ledger::Engine,
        model::{Account, Transaction},
    };
    let v: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/system-signature-repair.json")).unwrap();
    let post = Account::stream(&v["write"]).unwrap();
    let t = Transaction::parse(&v["transaction"]).unwrap();
    assert!(
        t.instructions
            .iter()
            .all(|ix| ix.program == rewards_core::SYSTEM)
    );
    assert_eq!(t.index, 10);
    let index = t.keys.iter().position(|k| k == &post.pubkey).unwrap();
    let mut before = post.clone();
    before.slot = t.slot - 1;
    before.lamports = t.pre[index];
    let mut engine = Engine::new(
        BTreeMap::from([(before.pubkey.clone(), before)]),
        BTreeMap::new(),
        std::slice::from_ref(&post),
    );
    engine.require_stream_writes = true;
    engine.transaction(&t).unwrap();
    engine.write(&post);
    assert!(engine.suspense.is_empty(), "{:?}", engine.suspense);
    let row = engine
        .flows
        .iter()
        .find(|f| f.pubkey == post.pubkey)
        .unwrap();
    assert_eq!(row.kind, "deposit_in");
    assert_eq!(row.lamports, "1");
    assert_eq!(row.payer.as_deref(), Some(t.keys[0].as_str()));
    assert!(engine.receipts.is_empty());
}
