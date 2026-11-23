use base64::{Engine as _, engine::general_purpose::STANDARD};
use rewards_core::{BONDS, JITO, history::*, model::Instruction};
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/history-mainnet-1080.json")).unwrap()
}
fn instruction(v: &Value) -> Instruction {
    serde_json::from_value(v["instruction"].clone()).unwrap()
}

#[test]
fn real_jito_claim_authenticates_to_live_distribution_root() {
    let f = fixture();
    let c = claim_proof(&instruction(&f["jito_mev"])).unwrap().unwrap();
    let raw = STANDARD
        .decode(f["distribution"]["account"]["data"][0].as_str().unwrap())
        .unwrap();
    let d = distribution_state(JITO, &raw).unwrap();
    assert_eq!(c.computed_root, d.root.unwrap());
    assert_eq!(c.amount, f["jito_mev"]["amount"]);
    assert_eq!(c.claimant, f["jito_mev"]["claimant"]);
    assert_eq!(d.earned_epoch, 1080);
}
#[test]
fn real_bonds_claim_commits_entitlement_and_epoch_in_settlement_pda() {
    let f = fixture();
    let ix = instruction(&f["bonds_settlement"]);
    let c = claim_proof(&ix).unwrap().unwrap();
    assert_eq!(
        json!(c.computed_root),
        f["bonds_settlement"]["expected_root"]
    );
    let bond = bs58::decode(&ix.accounts[1]).into_vec().unwrap();
    let pda = find_program_address(
        &[
            b"settlement_account",
            &bond,
            &c.computed_root,
            &1080u64.to_le_bytes(),
        ],
        BONDS,
    )
    .unwrap()
    .0;
    assert_eq!(pda, c.distribution);
    assert_eq!(c.amount, f["bonds_settlement"]["amount"]);
    let wrong = find_program_address(
        &[
            b"settlement_account",
            &bond,
            &c.computed_root,
            &1081u64.to_le_bytes(),
        ],
        BONDS,
    )
    .unwrap()
    .0;
    assert_ne!(wrong, pda);
}
#[test]
fn tampered_real_merkle_path_does_not_authenticate() {
    let f = fixture();
    let mut ix = instruction(&f["jito_mev"]);
    ix.data[21] ^= 1;
    let c = claim_proof(&ix).unwrap().unwrap();
    assert_ne!(json!(c.computed_root), f["jito_mev"]["expected_root"]);
}
#[test]
fn bonds_rejects_a_changed_node_hash() {
    let f = fixture();
    let mut ix = instruction(&f["bonds_settlement"]);
    let count = u32::from_le_bytes(ix.data[8..12].try_into().unwrap()) as usize;
    ix.data[12 + 32 * count] ^= 1;
    assert!(claim_proof(&ix).is_err());
}
#[test]
fn real_claim_status_fields_and_derived_address_match() {
    let f = fixture();
    let v = &f["claim_status"];
    let b = STANDARD
        .decode(v["account"]["data"][0].as_str().unwrap())
        .unwrap();
    let c = claim_state(JITO, &b).unwrap();
    assert!(c.claimed);
    assert_eq!(json!(c.amount), v["amount"]);
    assert_eq!(json!(c.slot), v["slot"]);
    assert_eq!(json!(c.claimant), v["claimant"]);
    let claimant = bs58::decode(v["claimant"].as_str().unwrap())
        .into_vec()
        .unwrap();
    let distribution = bs58::decode(v["distribution"].as_str().unwrap())
        .into_vec()
        .unwrap();
    let pda = find_program_address(&[b"CLAIM_STATUS", &claimant, &distribution], JITO)
        .unwrap()
        .0;
    assert_eq!(pda, v["pubkey"]);
}
#[test]
fn merkle_odd_nodes_duplicate_last_and_paths_verify() {
    let ns = vec![hashv(&[b"a"]), hashv(&[b"b"]), hashv(&[b"c"])];
    let levels = merkle_levels(&ns);
    for (i, n) in ns.iter().enumerate() {
        assert_eq!(
            merkle_root(hashv(&[&[0], n]), &merkle_path(&levels, i)),
            levels.last().unwrap()[0]
        );
    }
}
fn anchor(slot: u64, post: u64) -> Anchor {
    Anchor {
        slot,
        post: post.to_string(),
        earned_epoch: slot,
        position: 0,
    }
}
fn event(slot: u64, pre: u64, post: u64) -> BalanceEvent {
    BalanceEvent {
        pubkey: "stake".into(),
        slot,
        position: 0,
        signature: None,
        kind: "inflation".into(),
        pre: pre.to_string(),
        post: post.to_string(),
        delta: (i128::from(post) - i128::from(pre)).to_string(),
        evidence: "test".into(),
    }
}
#[test]
fn balance_chain_links_every_pre_and_post() {
    let r = balance_chain(
        "stake",
        anchor(1, 100),
        anchor(4, 127),
        &[event(2, 100, 110), event(3, 110, 120), event(4, 120, 127)],
    )
    .unwrap();
    assert!(r.linked);
    assert_eq!(r.residual, "0");
}
#[test]
fn equal_final_sum_does_not_hide_missing_intermediate_events() {
    let r = balance_chain(
        "stake",
        anchor(1, 100),
        anchor(4, 120),
        &[event(2, 110, 120), event(3, 120, 130)],
    )
    .unwrap();
    assert!(!r.linked);
    assert_eq!(r.residual, "0");
    assert_eq!(r.breaks.len(), 2);
}
#[test]
fn missing_transfer_causes_nonzero_residual_and_suspense() {
    let r = balance_chain(
        "stake",
        anchor(1, 100),
        anchor(4, 130),
        &[event(2, 100, 110)],
    )
    .unwrap();
    assert!(!r.linked);
    assert_eq!(r.residual, "20");
}
#[test]
fn event_arithmetic_is_checked() {
    let mut e = event(2, 100, 110);
    e.delta = "11".into();
    assert!(balance_chain("stake", anchor(1, 100), anchor(3, 110), &[e]).is_err());
}
#[test]
fn anchor_reward_precedes_transactions_in_the_same_slot() {
    let mut a = event(1, 100, 110);
    a.position = 2;
    let mut b = event(4, 120, 130);
    b.position = 2;
    let r = balance_chain(
        "stake",
        anchor(1, 100),
        anchor(4, 120),
        &[a, event(4, 110, 120), b],
    )
    .unwrap();
    assert!(r.linked);
    assert_eq!(r.events, 2);
}
#[test]
fn pda_seed_bounds_are_checked() {
    assert!(find_program_address(&[&[0; 33]], JITO).is_err());
}
#[test]
fn real_priority_fee_claim_has_separate_authenticated_root() {
    let f = fixture();
    let c = claim_proof(&instruction(&f["priority_fee"]))
        .unwrap()
        .unwrap();
    assert_eq!(c.rail, "jito_priority_fee");
    assert_eq!(json!(c.computed_root), f["priority_fee"]["root"]);
    assert_eq!(c.amount, f["priority_fee"]["amount"]);
}
#[test]
fn priority_claim_status_does_not_invent_tip_status_fields() {
    let f = fixture();
    let raw = STANDARD
        .decode(f["priority_status"]["account"]["data"][0].as_str().unwrap())
        .unwrap();
    let c = claim_state(rewards_core::PRIORITY, &raw).unwrap();
    assert!(c.claimed);
    assert!(c.amount.is_none());
    assert!(c.slot.is_none());
    assert!(c.claimant.is_none());
}
#[test]
fn real_bonds_bitmap_starts_at_56_after_anchor_padding() {
    let f = fixture();
    let raw = STANDARD
        .decode(
            f["settlement_claims"]["account"]["data"][0]
                .as_str()
                .unwrap(),
        )
        .unwrap();
    assert_eq!(raw.len(), 64);
    assert!(settlement_claim_bit(&raw, 27).unwrap());
    assert!(!settlement_claim_bit(&raw, 8).unwrap());
    assert!(settlement_claim_bit(&raw, 64).is_err());
}
#[test]
fn real_close_event_preserves_exact_final_totals() {
    let f = fixture();
    let ix = instruction(&f["close_event"]);
    let c = settlement_close_event(&ix.data).unwrap().unwrap();
    assert_eq!(c.max_total_claim, f["close_event"]["cap"]);
    assert_eq!(c.claimed, f["close_event"]["claimed"]);
    assert!(c.closed_epoch > c.expiration_epoch);
}

#[test]
fn creation_anchor_keeps_creation_tx_and_later_same_slot_events_in_order() {
    use rewards_core::{
        STAKE,
        history::creation_anchor,
        model::{Instruction, Transaction},
    };
    let t = Transaction {
        provenance: "constructed".into(),
        signature: "creation".into(),
        slot: 20,
        index: 4,
        keys: vec!["stake".into()],
        pre: vec![0],
        post: vec![100],
        fee: 0,
        failed: false,
        instructions: vec![Instruction {
            path: "0".into(),
            program: STAKE.into(),
            accounts: vec!["source".into(), "stake".into()],
            data: [3u32.to_le_bytes().to_vec(), 100u64.to_le_bytes().to_vec()].concat(),
            ancestors: vec![],
        }],
    };
    let a = creation_anchor(&t, "stake", 1).unwrap().unwrap();
    assert_eq!(a.position, 9);
    let mut rows = rewards_core::history::transaction_events(
        &t,
        &std::collections::BTreeSet::from(["stake".into()]),
    );
    let mut later = rows[0].clone();
    later.position = 12;
    later.pre = "100".into();
    later.post = "110".into();
    later.delta = "10".into();
    rows.push(later);
    let proof = balance_chain("stake", a, anchor(21, 110), &rows).unwrap();
    assert!(proof.linked);
    assert_eq!(proof.events, 2);
    let mut existing = t;
    existing.pre[0] = 10;
    assert!(creation_anchor(&existing, "stake", 1).unwrap().is_none());
}
