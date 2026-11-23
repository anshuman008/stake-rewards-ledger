use base64::{Engine as _, engine::general_purpose::STANDARD};
use rewards_core::{
    BONDS, EXIT, JITO, MAX_YIELD, STAKE, SYSTEM,
    decode::{self, StakeInstruction as S, StakeState},
    ingest,
    ledger::{self, Engine},
    model::{Account, Instruction, Transaction},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path};

fn key(n: u8) -> String {
    decode::pubkey(&[n; 32])
}
fn data(state: &StakeState) -> Vec<u8> {
    let mut b = vec![0u8; 200];
    b[..4].copy_from_slice(&state.variant.to_le_bytes());
    b[4..12].copy_from_slice(&state.rent_exempt_reserve.to_le_bytes());
    b[12..44].copy_from_slice(&bs58::decode(&state.staker).into_vec().unwrap());
    b[44..76].copy_from_slice(&bs58::decode(&state.withdrawer).into_vec().unwrap());
    b
}
fn account(n: u8, lamports: u64) -> Account {
    let state = StakeState {
        variant: 1,
        staker: MAX_YIELD.into(),
        withdrawer: key(9),
        ..StakeState::default()
    };
    Account {
        pubkey: key(n),
        lamports,
        data_b64: STANDARD.encode(data(&state)),
        state,
        slot: 1,
        signature: None,
        write_version: 0,
    }
}
fn engine(accounts: Vec<Account>) -> Engine {
    Engine::new(
        accounts
            .into_iter()
            .map(|a| (a.pubkey.clone(), a))
            .collect(),
        BTreeMap::from([(MAX_YIELD.into(), 1), (EXIT.into(), 1)]),
        &[],
    )
}
fn ix(tag: u32, amount: Option<u64>, keys: Vec<String>) -> Instruction {
    let mut data = tag.to_le_bytes().to_vec();
    if let Some(n) = amount {
        data.extend(n.to_le_bytes());
    }
    Instruction {
        path: "0".into(),
        program: STAKE.into(),
        accounts: keys,
        data,
        ancestors: vec![],
    }
}
fn transaction(slot: u64, ixs: Vec<Instruction>, balances: Vec<(String, u64, u64)>) -> Transaction {
    Transaction {
        provenance: "synthetic".into(),
        signature: format!("synthetic-{slot}"),
        slot,
        index: 0,
        keys: balances.iter().map(|x| x.0.clone()).collect(),
        pre: balances.iter().map(|x| x.1).collect(),
        post: balances.iter().map(|x| x.2).collect(),
        fee: 0,
        instructions: ixs,
        failed: false,
    }
}
fn sum(e: &Engine, user: &str, kind: Option<&str>) -> i128 {
    e.flows
        .iter()
        .filter(|f| f.user == user && f.kind != "unknown" && kind.is_none_or(|k| k == f.kind))
        .map(|f| f.lamports.parse::<i128>().unwrap())
        .sum()
}
fn raw_tx(t: &Transaction) -> Value {
    let mut keys = t.keys.clone();
    for ix in &t.instructions {
        if !keys.contains(&ix.program) {
            keys.push(ix.program.clone());
        }
    }
    let mut pre = t.pre.clone();
    let mut post = t.post.clone();
    pre.resize(keys.len(), 1);
    post.resize(keys.len(), 1);
    json!({"recv_ms":1,"filters":["programs"],"transaction":{"slot":t.slot.to_string(),"transaction":{"signature":STANDARD.encode([t.slot as u8;64]),"index":t.index.to_string(),"transaction":{"message":{"accountKeys":keys.iter().map(|k|STANDARD.encode(bs58::decode(k).into_vec().unwrap())).collect::<Vec<_>>(),"instructions":t.instructions.iter().map(|ix|json!({"programIdIndex":keys.iter().position(|k|k==&ix.program).unwrap(),"accounts":STANDARD.encode(ix.accounts.iter().map(|k|keys.iter().position(|x|x==k).unwrap() as u8).collect::<Vec<_>>()),"data":STANDARD.encode(&ix.data)})).collect::<Vec<_>>()}},"meta":{"fee":t.fee.to_string(),"preBalances":pre.iter().map(u64::to_string).collect::<Vec<_>>(),"postBalances":post.iter().map(u64::to_string).collect::<Vec<_>>(),"loadedWritableAddresses":[],"loadedReadonlyAddresses":[],"innerInstructions":[]}}}})
}
fn raw_write(a: &Account, slot: u64, sig: Option<u8>) -> Value {
    json!({"recv_ms":1,"account":{"slot":slot.to_string(),"account":{"pubkey":STANDARD.encode(bs58::decode(&a.pubkey).into_vec().unwrap()),"lamports":a.lamports.to_string(),"data":a.data_b64,"writeVersion":slot.to_string(),"txnSignature":sig.map(|n|STANDARD.encode([n;64])).unwrap_or_default()}}})
}
fn jsonl(path: &Path, rows: &[Value]) {
    fs::write(
        path,
        rows.iter().map(|v| format!("{v}\n")).collect::<String>(),
    )
    .unwrap();
}
fn snapshots(path: &Path, label: &str, slot: u64, accounts: &[Account]) {
    fs::create_dir_all(path.join("snapshots")).unwrap();
    for (role, staker) in [("max_yield", MAX_YIELD), ("exit", EXIT)] {
        let a:Vec<_>=accounts.iter().filter(|a|a.state.staker==staker).map(|a|json!({"pubkey":a.pubkey,"lamports":a.lamports.to_string(),"data_b64":a.data_b64})).collect();
        fs::write(
            path.join("snapshots")
                .join(format!("{label}-{role}-{slot}.json")),
            json!({"label":label,"staker":staker,"slot":slot,"accounts":a}).to_string(),
        )
        .unwrap();
    }
}

#[test]
fn real_captured_stake_layout() {
    let v: Value = serde_json::from_str(include_str!("fixtures/native-stake.json")).unwrap();
    let a = Account::snapshot(&v["account"], v["slot"].as_u64().unwrap()).unwrap();
    assert_eq!(a.pubkey, "13NwTqFfhkYmGdmtcKkfNtYz8f3SbCKKhp4aZFnia3F");
    assert_eq!(a.lamports, 1_005_725_237);
    assert_eq!(a.state.variant, 2);
    assert_eq!(a.state.staker, MAX_YIELD);
    assert_eq!(a.state.rent_exempt_reserve, 2_282_880);
    assert_eq!(a.state.lockup.epoch, 0);
    assert!(a.state.delegation.as_ref().unwrap().stake < a.lamports);
    assert!(decode::stake_state(&decode::bytes(&a.data_b64).unwrap()[..196]).is_err());
}
#[test]
fn real_captured_initialize_and_balances() {
    let v: Value =
        serde_json::from_str(include_str!("fixtures/initialize-transaction.json")).unwrap();
    let t = Transaction::parse(&v).unwrap();
    assert_eq!(t.slot, 468_689_300);
    assert_eq!(t.fee, 5302);
    assert!(matches!(
        decode::stake_instruction(&t.instructions.last().unwrap().data).unwrap(),
        S::Initialize { .. }
    ));
    let mut e = engine(vec![]);
    e.transaction(&t).unwrap();
    assert_eq!(e.tx_conservation_errors, 0);
    assert!(e.flows.is_empty());
}
#[test]
fn real_cpi_is_expanded_and_alt_keys_resolved() {
    let v: Value = serde_json::from_str(include_str!("fixtures/cpi-transaction.json")).unwrap();
    let t = Transaction::parse(&v).unwrap();
    let inner: Vec<_> = t
        .instructions
        .iter()
        .filter(|i| i.path.contains('.'))
        .collect();
    assert!(!inner.is_empty());
    assert!(inner.iter().all(|i| !i.ancestors.is_empty()));
    assert!(t.instructions.iter().any(|i| i.program == STAKE));
    assert_eq!(t.keys.len(), t.pre.len());
}
#[test]
fn split_merge_withdraw_conserves_including_closed_account() {
    let mut e = engine(vec![account(1, 1000)]);
    e.transaction(&transaction(
        2,
        vec![ix(3, Some(100), vec![key(1), key(2)])],
        vec![(key(1), 1000, 900), (key(2), 0, 100)],
    ))
    .unwrap();
    assert_eq!(sum(&e, &key(9), None), 0);
    e.transaction(&transaction(
        3,
        vec![ix(7, None, vec![key(1), key(2)])],
        vec![(key(1), 900, 1000), (key(2), 100, 0)],
    ))
    .unwrap();
    assert_eq!(sum(&e, &key(9), None), 0);
    assert_eq!(e.accounts[&key(2)].lamports, 0);
    e.transaction(&transaction(
        4,
        vec![ix(4, Some(300), vec![key(1), key(9)])],
        vec![(key(1), 1000, 700), (key(9), 0, 300)],
    ))
    .unwrap();
    assert_eq!(sum(&e, &key(9), None), -300);
    assert!(e.suspense.is_empty());
    assert_eq!(e.lineage.len(), 2);
}
#[test]
fn move_stake_and_lamports_cancel_across_max_yield_and_exit() {
    let mut b = account(2, 200);
    b.state.staker = EXIT.into();
    let mut e = engine(vec![account(1, 1000), b]);
    for (slot, tag, src, dst) in [(2, 16, 1000, 200), (3, 17, 900, 300)] {
        e.transaction(&transaction(
            slot,
            vec![ix(tag, Some(100), vec![key(1), key(2)])],
            vec![(key(1), src, src - 100), (key(2), dst, dst + 100)],
        ))
        .unwrap();
    }
    assert_eq!(sum(&e, &key(9), None), 0);
    assert!(e.suspense.is_empty());
}
#[test]
fn authority_ownership_changes_are_full_value_boundaries() {
    let mut e = engine(vec![account(1, 1000)]);
    let mut auth = ix(1, None, vec![key(1)]);
    auth.data.extend(bs58::decode(key(8)).into_vec().unwrap());
    auth.data.extend(1u32.to_le_bytes());
    e.transaction(&transaction(2, vec![auth], vec![(key(1), 1000, 1000)]))
        .unwrap();
    assert_eq!(sum(&e, &key(9), Some("ownership_out")), -1000);
    assert_eq!(sum(&e, &key(8), Some("ownership_in")), 1000);
    let mut auth = ix(1, None, vec![key(1)]);
    auth.data.extend(bs58::decode(EXIT).into_vec().unwrap());
    auth.data.extend(0u32.to_le_bytes());
    e.transaction(&transaction(3, vec![auth], vec![(key(1), 1000, 1000)]))
        .unwrap();
    assert_eq!(e.flows.len(), 2);
}
#[test]
fn revoke_and_checked_authorize_seed_layouts() {
    let mut d = 8u32.to_le_bytes().to_vec();
    d.extend([7u8; 32]);
    d.extend(0u32.to_le_bytes());
    d.extend(3u64.to_le_bytes());
    d.extend(b"abc");
    d.extend([6u8; 32]);
    assert!(matches!(
        decode::stake_instruction(&d).unwrap(),
        S::Authorize {
            authority: Some(_),
            withdrawer: false,
            checked: false
        }
    ));
    let mut e = engine(vec![account(1, 1000)]);
    let mut auth = ix(
        10,
        None,
        vec![
            key(1),
            "SysvarC1ock11111111111111111111111111111111".into(),
            key(9),
            key(8),
        ],
    );
    auth.data.extend(0u32.to_le_bytes());
    e.transaction(&transaction(2, vec![auth], vec![(key(1), 1000, 1000)]))
        .unwrap();
    assert_eq!(sum(&e, &key(9), None), -1000);
}
#[test]
fn direct_transfer_is_capital_or_sponsorship_never_reward() {
    let mut e = engine(vec![account(1, 1000)]);
    for (slot, source, balance) in [(2, key(9), 1000), (3, key(8), 1100)] {
        let mut transfer = ix(2, Some(100), vec![source.clone(), key(1)]);
        transfer.program = SYSTEM.into();
        e.transaction(&transaction(
            slot,
            vec![transfer],
            vec![(source, 500, 400), (key(1), balance, balance + 100)],
        ))
        .unwrap();
    }
    assert_eq!(sum(&e, &key(9), Some("deposit_in")), 200);
    assert_eq!(sum(&e, &key(9), Some("sponsor_in")), 0);
    assert!(e.receipts.is_empty());
}
#[test]
fn unsupported_credit_enters_suspense_not_classified_sum() {
    let mut e = engine(vec![account(1, 1000)]);
    let mut a = account(1, 1010);
    a.slot = 2;
    e.write(&a);
    assert_eq!(sum(&e, &key(9), None), 0);
    assert_eq!(e.suspense.len(), 1);
    assert_eq!(e.flows[0].kind, "unknown");
}
#[test]
fn inflation_without_signature_books_once_and_compounds_raw_balance() {
    let mut e = engine(vec![account(1, 1000)]);
    e.reward(468_720_001, "block", &key(1), 12, 1012).unwrap();
    let mut a = account(1, 1012);
    a.slot = 468_720_001;
    e.write(&a);
    assert_eq!(sum(&e, &key(9), Some("inflation")), 12);
    assert_eq!(e.receipts.len(), 1);
    assert_eq!(e.receipts[0].earned_epoch, Some(1084));
    assert!(e.suspense.is_empty());
}
#[test]
fn jito_claim_requires_exact_source_and_recipient_delta() {
    let mut e = engine(vec![account(1, 1000)]);
    let mut claim = ix(
        0,
        None,
        vec![
            key(2),
            key(3),
            key(4),
            key(5),
            key(1),
            key(6),
            SYSTEM.into(),
        ],
    );
    claim.program = JITO.into();
    claim.data = decode::discriminator("claim").to_vec();
    claim.data.push(255);
    claim.data.extend(55u64.to_le_bytes());
    claim.data.extend(0u32.to_le_bytes());
    e.transaction(&transaction(
        2,
        vec![claim],
        vec![(key(1), 1000, 1055), (key(3), 500, 445)],
    ))
    .unwrap();
    assert_eq!(sum(&e, &key(9), Some("jito_mev")), 55);
    assert_eq!(e.receipts.len(), 1);
    assert!(e.suspense.is_empty());
}
#[test]
fn claim_program_alone_does_not_label_arbitrary_transfer_as_reward() {
    let mut e = engine(vec![account(1, 1000)]);
    let mut unknown = ix(99, None, vec![key(1)]);
    unknown.program = JITO.into();
    e.transaction(&transaction(
        2,
        vec![unknown],
        vec![(key(1), 1000, 1055), (key(3), 500, 445)],
    ))
    .unwrap();
    assert!(e.receipts.is_empty());
    assert_eq!(sum(&e, &key(9), None), 0);
    assert!(!e.suspense.is_empty());
}
#[test]
fn bonds_claim_and_stake_cpi_are_one_receipt() {
    let mut e = engine(vec![account(1, 1000)]);
    let mut claim = ix(
        0,
        None,
        vec![key(2), key(3), key(4), key(5), key(6), key(1)],
    );
    claim.program = BONDS.into();
    claim.data = decode::discriminator("claim_settlement_v2").to_vec();
    claim.data.extend(0u32.to_le_bytes());
    claim.data.extend([0u8; 96]);
    claim.data.extend(55u64.to_le_bytes());
    claim.data.extend(7u64.to_le_bytes());
    let mut withdraw = ix(4, Some(55), vec![key(6), key(1)]);
    withdraw.path = "0.0".into();
    withdraw.ancestors = vec![BONDS.into()];
    e.transaction(&transaction(
        2,
        vec![claim, withdraw],
        vec![(key(1), 1000, 1055), (key(6), 500, 445)],
    ))
    .unwrap();
    assert_eq!(sum(&e, &key(9), Some("bonds_settlement")), 55);
    assert_eq!(e.receipts.len(), 1);
    assert!(e.suspense.is_empty());
}
#[test]
fn close_then_recreate_has_new_generation() {
    let mut e = engine(vec![account(1, 1000)]);
    e.transaction(&transaction(
        2,
        vec![ix(4, Some(1000), vec![key(1), key(9)])],
        vec![(key(1), 1000, 0), (key(9), 0, 1000)],
    ))
    .unwrap();
    let mut a = account(1, 200);
    a.slot = 3;
    e.write(&a);
    assert_eq!(e.generations[&key(1)], 1);
}
#[test]
fn loader_is_idempotent_and_only_confirmed_live_slots_are_canonical() {
    let dir = tempfile::tempdir().unwrap();
    snapshots(dir.path(), "a", 1, &[account(1, 1000)]);
    let mut tx: Value =
        serde_json::from_str(include_str!("fixtures/initialize-transaction.json")).unwrap();
    tx["transaction"]["slot"] = json!("2");
    jsonl(&dir.path().join("transactions.jsonl"), &[tx.clone(), tx]);
    let rows = [
        raw_write(&account(1, 1001), 2, None),
        raw_write(&account(1, 1001), 2, None),
        raw_write(&account(1, 1002), 3, None),
        raw_write(&account(1, 1003), 4, None),
    ];
    jsonl(&dir.path().join("accounts.jsonl"), &rows);
    jsonl(
        &dir.path().join("slots.jsonl"),
        &[
            json!({"slot":{"slot":"2","status":1}}),
            json!({"slot":{"slot":"2","status":2}}),
            json!({"slot":{"slot":"3","status":1}}),
            json!({"slot":{"slot":"3","status":6}}),
            json!({"slot":{"slot":"4","status":0}}),
        ],
    );
    let mut c = ingest::open(dir.path().join("test.sqlite")).unwrap();
    let m = ingest::freeze(dir.path()).unwrap();
    let first = ingest::import(&mut c, dir.path(), &m).unwrap();
    assert_eq!(first.inserted["accounts"], 3);
    assert_eq!(first.inserted["transactions"], 1);
    let counts = ledger::counts(&c).unwrap();
    assert_eq!(counts["canonical_accounts"], 1);
    assert_eq!(counts["raw_accounts"], 3);
    assert_eq!(counts["canonical_transactions"], 1);
    let again = ingest::import(&mut c, dir.path(), &m).unwrap();
    assert_eq!(again.inserted.values().sum::<usize>(), 0);
    assert_eq!(again.snapshots, 0);
}
#[test]
fn full_pipeline_conserves_and_missing_stream_write_blocks_publication() {
    for (omit_write, omit_tx) in [(false, false), (true, false), (false, true)] {
        let dir = tempfile::tempdir().unwrap();
        snapshots(dir.path(), "a", 1, &[account(1, 1000)]);
        snapshots(dir.path(), "b", 5, &[account(1, 700)]);
        let t = transaction(
            4,
            vec![ix(4, Some(300), vec![key(1), key(9)])],
            vec![(key(1), 1000, 700), (key(9), 0, 300)],
        );
        if !omit_tx {
            jsonl(&dir.path().join("transactions.jsonl"), &[raw_tx(&t)]);
        }
        if !omit_write {
            jsonl(
                &dir.path().join("accounts.jsonl"),
                &[raw_write(&account(1, 700), 4, Some(4))],
            );
        }
        let statuses: Vec<_> = (1..=5)
            .flat_map(|slot| {
                [
                    json!({"slot":{"slot":slot.to_string(),"status":1}}),
                    json!({"slot":{"slot":slot.to_string(),"status":2}}),
                ]
            })
            .collect();
        jsonl(&dir.path().join("slots.jsonl"), &statuses);
        let blocks:Vec<_>=(1..=5).map(|slot|json!({"blockMeta":{"slot":slot.to_string(),"blockhash":format!("block{slot}"),"parentSlot":(slot-1).to_string(),"blockHeight":{"blockHeight":slot.to_string()},"rewards":{"rewards":[]}}})).collect();
        jsonl(&dir.path().join("blocks_meta.jsonl"), &blocks);
        let mut c = ingest::open(dir.path().join("test.sqlite")).unwrap();
        ingest::import(&mut c, dir.path(), &ingest::freeze(dir.path()).unwrap()).unwrap();
        let p = ledger::build(&mut c, "a", "b").unwrap();
        assert_eq!(p.users[0].reconciled, !omit_tx);
        assert_eq!(
            p.users[0].residual_lamports,
            if omit_tx { "-300" } else { "0" }
        );
        assert_eq!(p.users[0].publishable, !omit_write && !omit_tx);
        assert_eq!(p.stream_mismatches.len(), usize::from(omit_write));
        if !omit_tx {
            assert_eq!(p.users[0].flows["withdrawal_out"], "-300");
        }
        let p2 = ledger::build(&mut c, "a", "b").unwrap();
        assert_eq!(p.ledger_hash, p2.ledger_hash);
        let mut q = c
            .prepare("SELECT journal_id,lamports FROM journal_lines ORDER BY journal_id,line")
            .unwrap();
        let mut sums = BTreeMap::<String, i128>::new();
        for row in q
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .unwrap()
        {
            let (k, n) = row.unwrap();
            *sums.entry(k).or_default() += n.parse::<i128>().unwrap();
        }
        assert!(sums.values().all(|n| *n == 0));
    }
}
#[test]
fn malformed_layouts_are_bounded() {
    assert!(decode::stake_instruction(&[1, 0, 0, 0]).is_err());
    assert!(decode::stake_state(&[]).is_err());
    assert!(matches!(
        decode::stake_instruction(&99u32.to_le_bytes()).unwrap(),
        S::Unknown(99)
    ));
    let mut bad = decode::discriminator("claim").to_vec();
    bad.extend([0u8; 9]);
    bad.extend(u32::MAX.to_le_bytes());
    assert!(decode::claim(JITO, &bad).is_err());
}

#[test]
fn loader_defers_partial_lines_and_admits_late_confirmation() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    snapshots(dir.path(), "a", 1, &[account(1, 1000)]);
    jsonl(
        &dir.path().join("accounts.jsonl"),
        &[raw_write(&account(1, 1010), 2, None)],
    );
    let path = dir.path().join("slots.jsonl");
    fs::write(&path, "{\"slot\":{\"slot\":\"2\",\"status\":0}}").unwrap();
    let mut c = ingest::open(dir.path().join("test.sqlite")).unwrap();
    let first = ingest::import(&mut c, dir.path(), &ingest::freeze(dir.path()).unwrap()).unwrap();
    assert_eq!(first.inserted["slots"], 0);
    assert_eq!(first.complete_bytes["slots"], 0);
    assert_eq!(ledger::counts(&c).unwrap()["canonical_accounts"], 0);
    let mut f = fs::OpenOptions::new().append(true).open(&path).unwrap();
    f.write_all(b"\n").unwrap();
    f.flush().unwrap();
    ingest::import(&mut c, dir.path(), &ingest::freeze(dir.path()).unwrap()).unwrap();
    assert_eq!(ledger::counts(&c).unwrap()["canonical_accounts"], 0);
    writeln!(f, "{}", json!({"slot":{"slot":"2","status":1}})).unwrap();
    f.flush().unwrap();
    let last = ingest::import(&mut c, dir.path(), &ingest::freeze(dir.path()).unwrap()).unwrap();
    assert_eq!(last.inserted["accounts"], 0);
    assert_eq!(ledger::counts(&c).unwrap()["canonical_accounts"], 1);
}

#[test]
fn late_jito_claim_to_closed_address_requires_recovery_review() {
    let mut e = engine(vec![account(1, 1000)]);
    e.transaction(&transaction(
        2,
        vec![ix(4, Some(1000), vec![key(1), key(9)])],
        vec![(key(1), 1000, 0), (key(9), 0, 1000)],
    ))
    .unwrap();
    let mut claim = ix(
        0,
        None,
        vec![
            key(2),
            key(3),
            key(4),
            key(5),
            key(1),
            key(6),
            SYSTEM.into(),
        ],
    );
    claim.program = JITO.into();
    claim.data = decode::discriminator("claim").to_vec();
    claim.data.push(255);
    claim.data.extend(55u64.to_le_bytes());
    claim.data.extend(0u32.to_le_bytes());
    e.transaction(&transaction(
        3,
        vec![claim],
        vec![(key(1), 0, 55), (key(3), 500, 445)],
    ))
    .unwrap();
    assert!(e.receipts.is_empty());
    assert_eq!(sum(&e, &key(9), None), -1000);
    assert!(
        e.suspense
            .iter()
            .any(|s| s.user == key(9) && s.reason.contains("recovery"))
    );
}

#[test]
fn unsupported_bonds_claim_is_not_mislabeled_sponsorship() {
    for has_ancestry in [true, false] {
        let mut e = engine(vec![account(1, 1000)]);
        let mut parent = ix(0, None, vec![key(1)]);
        parent.program = BONDS.into();
        parent.data = decode::discriminator("claim_settlement").to_vec();
        let mut withdraw = ix(4, Some(55), vec![key(6), key(1)]);
        withdraw.ancestors = if has_ancestry {
            vec![BONDS.into()]
        } else {
            vec![]
        };
        withdraw.path = "0.0".into();
        e.transaction(&transaction(
            2,
            vec![parent, withdraw],
            vec![(key(1), 1000, 1055), (key(6), 500, 445)],
        ))
        .unwrap();
        assert_eq!(sum(&e, &key(9), None), 0);
        assert!(!e.suspense.is_empty());
        assert!(e.flows.iter().any(|f| f.kind == "unknown"));
    }
}

#[test]
fn runtime_credit_requires_its_independent_raw_write() {
    for has_write in [true, false] {
        let mut a = account(1, 1012);
        a.slot = 468_720_001;
        let mut e = Engine::new(
            BTreeMap::from([(key(1), account(1, 1000))]),
            BTreeMap::new(),
            if has_write {
                std::slice::from_ref(&a)
            } else {
                &[]
            },
        );
        e.require_stream_writes = true;
        e.reward(a.slot, "block", &key(1), 12, 1012).unwrap();
        e.write(&a);
        assert_eq!(e.suspense.is_empty(), has_write);
        assert_eq!(sum(&e, &key(9), Some("inflation")), 12);
    }
}

#[test]
fn numeric_slot_gaps_require_canonical_skip_evidence() {
    for bridged in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        snapshots(dir.path(), "a", 1, &[account(1, 1000)]);
        snapshots(dir.path(), "b", 5, &[account(1, 1000)]);
        let statuses: Vec<_> = [1, 2, 4, 5]
            .into_iter()
            .map(|slot| json!({"slot":{"slot":slot.to_string(),"status":2}}))
            .collect();
        jsonl(&dir.path().join("slots.jsonl"), &statuses);
        let blocks:Vec<_>=[(1,0,1),(2,1,2),(4,if bridged{2}else{3},3),(5,4,4)].into_iter().map(|(slot,parent,height)|json!({"blockMeta":{"slot":slot.to_string(),"parentSlot":parent.to_string(),"blockhash":format!("block{slot}"),"blockHeight":{"blockHeight":height.to_string()},"rewards":{"rewards":[]}}})).collect();
        jsonl(&dir.path().join("blocks_meta.jsonl"), &blocks);
        let mut c = ingest::open(dir.path().join("test.sqlite")).unwrap();
        ingest::import(&mut c, dir.path(), &ingest::freeze(dir.path()).unwrap()).unwrap();
        let p = ledger::build(&mut c, "a", "b").unwrap();
        assert!(p.users[0].reconciled);
        assert_eq!(p.users[0].publishable, bridged);
        assert!(
            p.capture_events
                .iter()
                .any(|v| v["event"] == "numeric_slot_gap")
        );
    }
}

#[test]
fn legal_system_self_transfer_is_a_noop_and_unrelated_apps_are_outside_perimeter() {
    let mut e = engine(vec![account(1, 1000)]);
    let mut self_transfer = ix(2, Some(100), vec![key(8), key(8)]);
    self_transfer.program = SYSTEM.into();
    e.transaction(&transaction(
        2,
        vec![self_transfer],
        vec![(key(8), 100, 100), (key(1), 1000, 1000)],
    ))
    .unwrap();
    assert!(e.flows.is_empty());
    assert!(e.suspense.is_empty());
    assert_eq!(e.tx_conservation_errors, 0);
}

#[test]
fn real_rpc_version_one_block_normalizes_without_losing_u64_or_bytes() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/rpc-v1-block.json")).unwrap();
    let original = &fixture["block"]["transactions"][0];
    let watched = original["transaction"]["message"]["accountKeys"][0]
        .as_str()
        .unwrap()
        .to_owned();
    let mut known = std::collections::BTreeSet::from([watched]);
    let normalized = rewards_core::rpc_normalize::block(
        468_703_380,
        &fixture["block"],
        &mut known,
        1,
        "2026-11-12T23:16:00Z",
    )
    .unwrap();
    assert_eq!(normalized.transactions.len(), 1);
    let row = &normalized.transactions[0];
    let t = Transaction::parse(row).unwrap();
    assert_eq!(t.provenance, "rpc_backfill");
    assert_eq!(
        t.signature,
        "4uwDK8TZXNYujwWApN3jH8GyPEoeitNofj6JYMhbmk8FpeQ48q8i6N3DviQWqPts4jaCxhS7H1nMyPsjhWXALZJY"
    );
    assert_eq!(
        t.pre[0],
        original["meta"]["preBalances"][0].as_u64().unwrap()
    );
    assert!(
        row["transaction"]["transaction"]["transaction"]["message"]["config"]["priorityFee"]
            .is_string()
    );
    assert_eq!(
        normalized.block["blockMeta"]["rewards"]["rewards"][0]["rewardType"],
        1
    );
}

#[test]
fn rpc_gap_fills_balances_without_manufacturing_account_writes_and_unfilled_gap_suspends() {
    for filled in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let capture = dir.path();
        snapshots(capture, "a", 1, &[account(1, 1000)]);
        snapshots(
            capture,
            "b",
            5,
            &[account(1, if filled { 1100 } else { 1000 })],
        );
        let statuses: Vec<_> = [1, 2, 4, 5]
            .into_iter()
            .map(|slot| json!({"slot":{"slot":slot.to_string(),"status":2}}))
            .collect();
        jsonl(&capture.join("slots.jsonl"), &statuses);
        let block = |slot: u64, source: &str| json!({"provenance":source,"blockMeta":{"slot":slot.to_string(),"blockhash":format!("block{slot}"),"parentSlot":(slot-1).to_string(),"parentBlockhash":format!("block{}",slot-1),"blockHeight":{"blockHeight":slot.to_string()},"rewards":{"rewards":[]}}});
        jsonl(
            &capture.join("blocks_meta.jsonl"),
            &[
                block(1, "yellowstone"),
                block(2, "yellowstone"),
                block(4, "yellowstone"),
                block(5, "yellowstone"),
            ],
        );
        if filled {
            let folder = capture.join("backfills/3-3");
            fs::create_dir_all(&folder).unwrap();
            let mut transfer = ix(2, Some(100), vec![key(9), key(1)]);
            transfer.program = SYSTEM.into();
            let mut row = raw_tx(&transaction(
                3,
                vec![transfer],
                vec![(key(9), 200, 100), (key(1), 1000, 1100)],
            ));
            row["provenance"] = json!("rpc_backfill");
            jsonl(&folder.join("transactions.jsonl"), &[row]);
            jsonl(
                &folder.join("blocks_meta.jsonl"),
                &[block(3, "rpc_backfill")],
            );
            jsonl(
                &folder.join("slots.jsonl"),
                &[json!({"provenance":"rpc_backfill","slot":{"slot":"3","status":2}})],
            );
            fs::write(folder.join("manifest.json"),json!({"from_slot":3,"to_slot":3,"status":"complete","produced_slots":[3],"completed_slots":[3],"errors":{},"account_writes_available":false,"max_supported_transaction_version":0}).to_string()).unwrap();
        }
        let mut c = ingest::open(capture.join("test.sqlite")).unwrap();
        let manifest = ingest::freeze(capture).unwrap();
        ingest::import(&mut c, capture, &manifest).unwrap();
        let p = ledger::build(&mut c, "a", "b").unwrap();
        assert!(p.users[0].reconciled);
        assert_eq!(p.users[0].publishable, filled);
        assert_eq!(p.gap_assessments.len(), 1);
        assert_eq!(
            p.gap_assessments[0]["status"],
            if filled {
                "filled_rpc_backfill"
            } else {
                "pending_unfilled"
            }
        );
        if filled {
            assert_eq!(p.users[0].flows["deposit_in"], "100");
            assert!(p.flows[0].evidence.contains("rpc_backfill"));
            assert!(p.suspense.is_empty());
            assert_eq!(ledger::counts(&c).unwrap()["raw_accounts"], 0);
            assert_eq!(ledger::counts(&c).unwrap()["backfill_runs"], 1);
        } else {
            assert!(
                p.suspense
                    .iter()
                    .any(|s| s.reason.contains("unfilled capture gap"))
            );
        }
        let p2 = ledger::build(&mut c, "a", "b").unwrap();
        assert_eq!(p.ledger_hash, p2.ledger_hash);
        let targeted = json!({"from_slot":3,"to_slot":3,"status":"targeted_finality_only","produced_slots":[3],"completed_slots":[]});
        c.execute(
            "INSERT INTO backfill_runs VALUES('targeted','test',?1)",
            [targeted.to_string()],
        )
        .unwrap();
        let p3 = ledger::build(&mut c, "a", "b").unwrap();
        assert_eq!(
            p2.ledger_hash, p3.ledger_hash,
            "targeted evidence cannot downgrade a full block repair"
        );
    }
}

#[test]
fn new_account_prefunding_uses_ordered_evidence_and_ambiguous_sources_go_to_suspense() {
    for (user_funding, bot_funding, kind) in [
        (120, 0, "deposit_in"),
        (0, 120, "deposit_in"),
        (100, 20, "unknown"),
    ] {
        let mut e = engine(vec![]);
        let mut instructions = Vec::new();
        for (source, amount) in [(key(9), user_funding), (key(8), bot_funding)] {
            if amount > 0 {
                let mut transfer = ix(2, Some(amount), vec![source, key(1)]);
                transfer.program = SYSTEM.into();
                transfer.path = instructions.len().to_string();
                instructions.push(transfer);
            }
        }
        let mut init = ix(0, None, vec![key(1)]);
        init.path = instructions.len().to_string();
        init.data
            .extend(bs58::decode(MAX_YIELD).into_vec().unwrap());
        init.data.extend(bs58::decode(key(9)).into_vec().unwrap());
        init.data.extend([0u8; 16]);
        init.data.extend([0u8; 32]);
        instructions.push(init);
        e.transaction(&transaction(
            2,
            instructions,
            vec![
                (key(9), 1000, 1000 - user_funding),
                (key(8), 1000, 1000 - bot_funding),
                (key(1), 0, 120),
            ],
        ))
        .unwrap();
        assert_eq!(e.flows[0].kind, kind);
        assert_eq!(e.flows[0].lamports, "120");
        assert_eq!(e.suspense.is_empty(), kind != "unknown");
    }
}

#[test]
fn real_native_proxy_split_conserves_the_withdrawers_lamports() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/native-proxy-split.json")).unwrap();
    let opening = Account::stream(&fixture["opening_write"]).unwrap();
    let t = Transaction::parse(&fixture["transaction"]).unwrap();
    let writes: Vec<_> = fixture["writes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| Account::stream(v).unwrap())
        .collect();
    assert!(t.instructions.iter().any(|ix| ix.program == STAKE
        && ix.ancestors.iter().any(|p| p == rewards_core::PROXY)
        && matches!(
            decode::stake_instruction(&ix.data),
            Ok(S::Split(1_005_701_915))
        )));
    let user = opening.state.withdrawer.clone();
    let original = opening.lamports;
    let mut e = Engine::new(
        BTreeMap::from([(opening.pubkey.clone(), opening)]),
        BTreeMap::new(),
        &writes,
    );
    e.require_stream_writes = true;
    e.transaction(&t).unwrap();
    for a in writes {
        e.write(&a);
    }
    assert_eq!(sum(&e, &user, None), 0);
    assert_eq!(
        e.accounts
            .values()
            .filter(|a| a.user() == Some(user.as_str()))
            .map(|a| a.lamports)
            .sum::<u64>(),
        original
    );
    assert!(e.suspense.is_empty());
    assert_eq!(e.lineage.len(), 1);
    assert_eq!(e.lineage[0].kind, "split");
}

#[test]
fn real_partition_reward_replays_exact_stake_bytes_from_independent_vote_credits() {
    let v: Value = serde_json::from_str(include_str!("fixtures/inflation-replay.json")).unwrap();
    let opening = v["opening"]["data_b64"].as_str().unwrap();
    let amount = rewards_core::model::number(&v["reward"]["lamports"]).unwrap();
    let credits = v["credits"].as_u64().unwrap();
    let replay = decode::inflation_data(opening, amount, credits).unwrap();
    assert_eq!(replay, v["closing_data_b64"].as_str().unwrap());
    let before = decode::stake_state(&decode::bytes(opening).unwrap()).unwrap();
    let after = decode::stake_state(&decode::bytes(&replay).unwrap()).unwrap();
    assert_eq!(before.staker, after.staker);
    assert_eq!(before.withdrawer, after.withdrawer);
    assert_eq!(before.lockup, after.lockup);
    assert!(decode::inflation_data(opening, amount, 0).is_err());
}

#[test]
fn frozen_raw_prefix_accepts_appends_but_detects_edits() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("snapshots")).unwrap();
    let path = dir.path().join("slots.jsonl");
    jsonl(&path, &[json!({"slot":{"slot":"10","status":2}})]);
    let manifest = ingest::freeze(dir.path()).unwrap();
    let mut c = ingest::open(":memory:").unwrap();
    let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
    use std::io::Write;
    writeln!(file, "{{\"slot\":{{\"slot\":\"11\",\"status\":2}}}}").unwrap();
    ingest::import(&mut c, dir.path(), &manifest).unwrap();
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM raw_slots", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        1
    );
    let edited = fs::read_to_string(&path).unwrap().replacen("10", "12", 1);
    fs::write(path, edited).unwrap();
    assert!(
        ingest::import(&mut c, dir.path(), &manifest)
            .unwrap_err()
            .to_string()
            .contains("prefix changed")
    );
}

#[test]
fn real_zero_and_deactivated_rewards_replay_exact_bytes_and_partition_positions() {
    for raw in [
        include_str!("fixtures/inflation-replay-zero.json"),
        include_str!("fixtures/inflation-replay-deactivated.json"),
    ] {
        let v: Value = serde_json::from_str(raw).unwrap();
        let data = v["opening"]["data_b64"].as_str().unwrap();
        let amount = v["balance_delta"].as_str().unwrap().parse().unwrap();
        assert_eq!(
            decode::inflation_data(data, amount, v["credits"].as_u64().unwrap()).unwrap(),
            v["closing_data_b64"].as_str().unwrap()
        );
        assert_eq!(
            rewards_core::inflation::partition(
                v["partition_seed"].as_str().unwrap(),
                517,
                v["opening"]["pubkey"].as_str().unwrap()
            )
            .unwrap(),
            v["partition_index"].as_u64().unwrap() as usize
        );
    }
    let v: Value = serde_json::from_str(include_str!("fixtures/inflation-replay.json")).unwrap();
    assert_eq!(
        rewards_core::inflation::partition(
            v["partition_seed"].as_str().unwrap(),
            517,
            v["opening"]["pubkey"].as_str().unwrap()
        )
        .unwrap(),
        v["partition_index"].as_u64().unwrap() as usize
    );
}

#[test]
fn real_deactivated_stake_receipt_is_inflation_with_original_type_identity() {
    let v: Value =
        serde_json::from_str(include_str!("fixtures/inflation-replay-deactivated.json")).unwrap();
    let slot = v["slot"].as_u64().unwrap();
    let a = Account::snapshot(&v["opening"], slot - 1).unwrap();
    let mut b = a.clone();
    b.slot = slot;
    b.lamports += v["balance_delta"].as_str().unwrap().parse::<u64>().unwrap();
    b.data_b64 = v["closing_data_b64"].as_str().unwrap().into();
    b.state = decode::stake_state(&decode::bytes(&b.data_b64).unwrap()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    snapshots(dir.path(), "a", slot - 1, std::slice::from_ref(&a));
    snapshots(dir.path(), "b", slot, std::slice::from_ref(&b));
    jsonl(
        &dir.path().join("slots.jsonl"),
        &[
            json!({"slot":{"slot":slot-1,"status":2}}),
            json!({"slot":{"slot":slot,"status":2}}),
        ],
    );
    jsonl(
        &dir.path().join("blocks_meta.jsonl"),
        &[
            json!({"blockMeta":{"slot":slot-1,"parentSlot":slot-2,"blockhash":"previous","blockHeight":{"blockHeight":1},"rewards":{"rewards":[]}}}),
            json!({"blockMeta":{"slot":slot,"parentSlot":slot-1,"blockhash":"current","blockHeight":{"blockHeight":2},"rewards":{"rewards":[v["runtime_reward"]]}}}),
        ],
    );
    jsonl(
        &dir.path().join("accounts.jsonl"),
        &[raw_write(&b, slot, None)],
    );
    let mut c = ingest::open(":memory:").unwrap();
    ingest::import(&mut c, dir.path(), &ingest::freeze(dir.path()).unwrap()).unwrap();
    let p = ledger::build(&mut c, "a", "b").unwrap();
    assert!(p.users[0].publishable);
    assert_eq!(p.receipts.len(), 1);
    assert_eq!(p.receipts[0].rail, "inflation");
    assert!(p.receipts[0].event.ends_with(":5"));
    assert_eq!(p.users[0].residual_lamports, "0");
}

#[test]
fn adjacent_rpc_manifests_fill_one_original_stream_gap() {
    let dir = tempfile::tempdir().unwrap();
    snapshots(dir.path(), "a", 1, &[account(1, 1000)]);
    snapshots(dir.path(), "b", 4, &[account(1, 1000)]);
    let block = |slot: u64| json!({"provenance":"rpc_backfill","blockMeta":{"slot":slot,"parentSlot":slot-1,"blockhash":format!("block{slot}"),"blockHeight":{"blockHeight":slot},"rewards":{"rewards":[]}}});
    jsonl(
        &dir.path().join("slots.jsonl"),
        &[
            json!({"slot":{"slot":1,"status":2}}),
            json!({"slot":{"slot":4,"status":2}}),
        ],
    );
    jsonl(&dir.path().join("blocks_meta.jsonl"), &[block(1), block(4)]);
    for slot in [2, 3] {
        let folder = dir.path().join("backfills").join(format!("{slot}-{slot}"));
        fs::create_dir_all(&folder).unwrap();
        fs::write(folder.join("manifest.json"),json!({"from_slot":slot,"to_slot":slot,"status":"complete","completed_slots":[slot],"produced_slots":[slot]}).to_string()).unwrap();
        jsonl(&folder.join("blocks_meta.jsonl"), &[block(slot)]);
        jsonl(
            &folder.join("slots.jsonl"),
            &[json!({"provenance":"rpc_backfill","slot":{"slot":slot,"status":2}})],
        );
    }
    let mut c = ingest::open(":memory:").unwrap();
    ingest::import(&mut c, dir.path(), &ingest::freeze(dir.path()).unwrap()).unwrap();
    let p = ledger::build(&mut c, "a", "b").unwrap();
    assert!(p.users[0].publishable);
    assert_eq!(p.gap_assessments[0]["status"], "filled_rpc_backfill");
    assert_eq!(
        p.gap_assessments[0]["all_manifests"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    for (kind, status) in [
        ("inflation", "passed"),
        ("distribution", "passed"),
        ("determinism", "passed"),
        ("epoch_rewards", "complete_at_checkpoint"),
    ] {
        rewards_core::report::save_verifier(
            &c,
            &p.window,
            kind,
            &json!({"status":status,"ledger_hash":"stale","original_hash":"stale"}),
        )
        .unwrap();
    }
    assert!(
        rewards_core::report::markdown(&c, &p)
            .unwrap()
            .contains("inflation publication gate: pending / blocked")
    );
}

#[test]
fn closed_stake_disappears_from_live_authority_and_delegation_intervals() {
    let dir = tempfile::tempdir().unwrap();
    snapshots(dir.path(), "a", 1, &[account(1, 1000)]);
    snapshots(dir.path(), "b", 3, &[]);
    let t = transaction(
        2,
        vec![ix(4, Some(1000), vec![key(1), key(9)])],
        vec![(key(1), 1000, 0), (key(9), 0, 1000)],
    );
    jsonl(&dir.path().join("transactions.jsonl"), &[raw_tx(&t)]);
    jsonl(
        &dir.path().join("slots.jsonl"),
        &(1..=3)
            .map(|slot| json!({"slot":{"slot":slot,"status":2}}))
            .collect::<Vec<_>>(),
    );
    jsonl(&dir.path().join("blocks_meta.jsonl"),&(1..=3).map(|slot|json!({"blockMeta":{"slot":slot,"parentSlot":slot-1,"blockhash":format!("block{slot}"),"blockHeight":{"blockHeight":slot},"rewards":{"rewards":[]}}})).collect::<Vec<_>>());
    let mut c = ingest::open(":memory:").unwrap();
    ingest::import(&mut c, dir.path(), &ingest::freeze(dir.path()).unwrap()).unwrap();
    let p = ledger::build(&mut c, "a", "b").unwrap();
    assert!(p.users[0].publishable);
    assert_eq!(p.closing_accounts, 0);
    for table in ["authority_intervals", "delegation_intervals"] {
        let live: u64 = c
            .query_row(
                &format!("SELECT COUNT(*) FROM {table} WHERE end_position IS NULL"),
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(live, 0, "closed account cannot be indexed as live");
    }
    assert_eq!(
        c.query_row("SELECT closed_slot FROM stake_generations", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        2
    );
}

#[test]
fn sibling_stake_transfers_crossing_subset_are_never_sponsorship_or_withdrawals() {
    let mut inward = engine(vec![account(1, 100)]);
    inward
        .transaction(&transaction(
            2,
            vec![ix(7, None, vec![key(1), key(2)])],
            vec![(key(1), 100, 150), (key(2), 50, 0)],
        ))
        .unwrap();
    assert_eq!(sum(&inward, &key(9), Some("perimeter_in")), 50);
    assert!(
        !inward
            .flows
            .iter()
            .any(|f| matches!(f.kind.as_str(), "sponsor_in" | "deposit_in"))
    );
    for op in [7, 16, 17] {
        let mut outward = engine(vec![account(1, 100)]);
        let instruction = if op == 7 {
            ix(op, None, vec![key(2), key(1)])
        } else {
            ix(op, Some(100), vec![key(1), key(2)])
        };
        outward
            .transaction(&transaction(
                2,
                vec![instruction],
                vec![(key(1), 100, 0), (key(2), 50, 150)],
            ))
            .unwrap();
        assert_eq!(sum(&outward, &key(9), Some("perimeter_out")), -100);
        assert!(!outward.flows.iter().any(|f| f.kind == "withdrawal_out"));
    }
}

#[test]
fn staker_revocation_and_reentry_are_product_boundaries() {
    let mut e = engine(vec![account(1, 100)]);
    for (slot, new) in [(2, key(8)), (3, MAX_YIELD.into())] {
        let mut data = 1u32.to_le_bytes().to_vec();
        data.extend(bs58::decode(new).into_vec().unwrap());
        data.extend(0u32.to_le_bytes());
        let mut instruction = ix(1, None, vec![key(1), key(9)]);
        instruction.data = data;
        e.transaction(&transaction(
            slot,
            vec![instruction],
            vec![(key(1), 100, 100)],
        ))
        .unwrap();
    }
    assert_eq!(sum(&e, &key(9), Some("product_out")), -100);
    assert_eq!(sum(&e, &key(9), Some("product_in")), 100);
    assert!(
        !e.flows
            .iter()
            .any(|f| matches!(f.kind.as_str(), "deposit_in" | "withdrawal_out"))
    );
}

#[test]
fn sponsorship_requires_registered_funding_source_and_keeps_payer() {
    let mut e = engine(vec![account(1, 100)]);
    for (slot, source, kind) in [
        (
            2,
            rewards_core::operators::NATIVE_OPERATOR.to_owned(),
            "sponsor_in",
        ),
        (3, key(8), "deposit_in"),
    ] {
        let mut i = ix(2, Some(10), vec![source.clone(), key(1)]);
        i.program = SYSTEM.into();
        let before = if slot == 2 { 100 } else { 110 };
        e.transaction(&transaction(
            slot,
            vec![i],
            vec![(source.clone(), 20, 10), (key(1), before, before + 10)],
        ))
        .unwrap();
        assert!(
            e.flows
                .iter()
                .any(|f| f.kind == kind && f.payer.as_deref() == Some(&source))
        );
    }
}

#[test]
fn checked_seed_authorization_updates_both_roles_and_checks_truncated_bytes() {
    for (withdrawer, with_clock) in [(0u32, true), (1u32, false)] {
        let mut data = 11u32.to_le_bytes().to_vec();
        data.extend(withdrawer.to_le_bytes());
        data.extend(3u64.to_le_bytes());
        data.extend(b"abc");
        data.extend([6u8; 32]);
        assert!(matches!(
            decode::stake_instruction(&data).unwrap(),
            S::Authorize {
                authority: None,
                checked: true,
                ..
            }
        ));
        for len in [4, 8, 16, data.len() - 1] {
            assert!(decode::stake_instruction(&data[..len]).is_err());
        }
        let mut accounts = vec![key(1), key(6)];
        if with_clock {
            accounts.push("SysvarC1ock11111111111111111111111111111111".into());
        }
        accounts.push(key(8));
        let mut instruction = ix(11, None, accounts);
        instruction.data = data;
        let mut e = engine(vec![account(1, 100)]);
        e.transaction(&transaction(2, vec![instruction], vec![(key(1), 100, 100)]))
            .unwrap();
        let state = &e.accounts[&key(1)].state;
        assert_eq!(
            if withdrawer == 1 {
                &state.withdrawer
            } else {
                &state.staker
            },
            &key(8)
        );
        assert!(e.flows.iter().any(|f| f.kind
            == if withdrawer == 1 {
                "ownership_out"
            } else {
                "product_out"
            }));
    }
}

#[test]
fn confirmed_only_evidence_is_admitted_but_finality_gate_remains_pending() {
    let c = ingest::open(":memory:").unwrap();
    c.execute("INSERT INTO raw_slots VALUES(1,1,'{}')", [])
        .unwrap();
    c.execute("INSERT INTO raw_slots VALUES(2,2,'{}')", [])
        .unwrap();
    let a = rewards_core::finality::audit(&c, 1, 2).unwrap();
    assert_eq!(a["admitted_slots"], 2);
    assert_eq!(a["finalized_slots"], 1);
    assert_eq!(a["status"], "pending");
    c.execute("INSERT INTO raw_slots VALUES(1,2,'{}')", [])
        .unwrap();
    assert_eq!(
        rewards_core::finality::audit(&c, 1, 2).unwrap()["status"],
        "passed"
    );
    c.execute("INSERT INTO raw_slots VALUES(1,6,'{}')", [])
        .unwrap();
    assert_eq!(
        rewards_core::finality::audit(&c, 1, 2).unwrap()["admitted_slots"],
        1
    );
}

#[test]
fn a_confirmed_middle_slot_blocks_otherwise_clean_window_publication() {
    let dir = tempfile::tempdir().unwrap();
    snapshots(dir.path(), "a", 1, &[account(1, 1000)]);
    snapshots(dir.path(), "b", 3, &[account(1, 1000)]);
    let mut c = ingest::open(":memory:").unwrap();
    ingest::import(&mut c, dir.path(), &ingest::freeze(dir.path()).unwrap()).unwrap();
    for slot in 1..=3 {
        c.execute(
            "INSERT INTO raw_slots VALUES(?1,?2,'{}')",
            rusqlite::params![slot, if slot == 2 { 1 } else { 2 }],
        )
        .unwrap();
        let b = json!({"blockMeta":{"slot":slot.to_string(),"blockhash":format!("b{slot}"),"parentSlot":(slot-1).to_string(),"blockHeight":{"blockHeight":slot.to_string()},"rewards":{"rewards":[]}}});
        c.execute(
            "INSERT INTO raw_blocks VALUES(?1,?2,?3,?1,?4)",
            rusqlite::params![slot, format!("b{slot}"), slot - 1, b.to_string()],
        )
        .unwrap();
    }
    let pending = ledger::build(&mut c, "a", "b").unwrap();
    assert!(pending.users[0].reconciled);
    assert!(!pending.users[0].publishable);
    assert!(
        pending
            .coverage_issues
            .iter()
            .any(|s| s.contains("finality pending"))
    );
    c.execute("INSERT INTO raw_slots VALUES(2,2,'{}')", [])
        .unwrap();
    let final_proof = ledger::build(&mut c, "a", "b").unwrap();
    assert!(final_proof.users[0].publishable);
    assert!(final_proof.coverage_issues.is_empty());
}

#[test]
fn decoded_staker_entry_with_known_unchanged_withdrawer_is_product_in_even_without_old_staker() {
    let mut outside = account(1, 100);
    outside.state.staker.clear();
    let mut e = engine(vec![outside]);
    let mut instruction = ix(1, None, vec![key(1), key(9)]);
    instruction
        .data
        .extend(bs58::decode(MAX_YIELD).into_vec().unwrap());
    instruction.data.extend(0u32.to_le_bytes());
    e.transaction(&transaction(2, vec![instruction], vec![(key(1), 100, 100)]))
        .unwrap();
    assert_eq!(sum(&e, &key(9), Some("product_in")), 100);
    assert_eq!(sum(&e, &key(9), Some("deposit_in")), 0);
}

#[test]
fn registered_operator_funding_its_own_stake_is_a_deposit() {
    let mut stake = account(1, 100);
    stake.state.withdrawer = rewards_core::operators::NATIVE_OPERATOR.into();
    let mut e = engine(vec![stake]);
    let payer = rewards_core::operators::NATIVE_OPERATOR.to_owned();
    let mut i = ix(2, Some(10), vec![payer.clone(), key(1)]);
    i.program = SYSTEM.into();
    e.transaction(&transaction(
        2,
        vec![i],
        vec![(payer.clone(), 20, 10), (key(1), 100, 110)],
    ))
    .unwrap();
    assert_eq!(sum(&e, &payer, Some("deposit_in")), 10);
    assert_eq!(sum(&e, &payer, Some("sponsor_in")), 0);
}
