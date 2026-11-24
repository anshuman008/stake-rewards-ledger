//! Descriptor-driven encoding preserves the Node recorder's camelCase/base64/string-u64 schema.
use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, MapKey, ReflectMessage, Value as P};
use serde_json::{Value, json};
use yellowstone_grpc_proto::prelude::*;

pub fn descriptors() -> Result<DescriptorPool> {
    Ok(DescriptorPool::decode(
        include_bytes!(concat!(env!("OUT_DIR"), "/schema.bin")).as_ref(),
    )?)
}
pub fn encode_update(update: &SubscribeUpdate, pool: &DescriptorPool) -> Result<Value> {
    let descriptor = pool
        .get_message_by_name("geyser.SubscribeUpdate")
        .context("missing SubscribeUpdate descriptor")?;
    let d = DynamicMessage::decode(descriptor, update.encode_to_vec().as_slice())?;
    message(&d)
}
fn message(m: &DynamicMessage) -> Result<Value> {
    let descriptor = m.descriptor();
    if descriptor.full_name() == "google.protobuf.Timestamp" {
        let seconds = m
            .get_field_by_name("seconds")
            .context("timestamp seconds")?
            .as_i64()
            .context("timestamp seconds type")?;
        let nanos = m
            .get_field_by_name("nanos")
            .context("timestamp nanos")?
            .as_i32()
            .context("timestamp nanos type")?;
        let time = chrono::DateTime::from_timestamp(seconds, u32::try_from(nanos)?)
            .context("invalid timestamp")?;
        return Ok(json!(
            time.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
        ));
    }
    let mut out = serde_json::Map::new();
    for field in descriptor.fields() {
        if field.supports_presence() && !m.has_field(&field) {
            continue;
        }
        out.insert(
            field.json_name().into(),
            value(m.get_field(&field).as_ref())?,
        );
    }
    Ok(Value::Object(out))
}
fn value(v: &P) -> Result<Value> {
    Ok(match v {
        P::Bool(x) => json!(x),
        P::I32(x) => json!(x),
        P::U32(x) => json!(x),
        P::I64(x) => json!(x.to_string()),
        P::U64(x) => json!(x.to_string()),
        P::F32(x) => json!(x),
        P::F64(x) => json!(x),
        P::String(x) => json!(x),
        P::Bytes(x) => json!(STANDARD.encode(x)),
        P::EnumNumber(x) => json!(x),
        P::Message(m) => message(m)?,
        P::List(xs) => Value::Array(xs.iter().map(value).collect::<Result<_>>()?),
        P::Map(xs) => Value::Object(
            xs.iter()
                .map(|(k, v)| {
                    Ok((
                        match k {
                            MapKey::Bool(k) => k.to_string(),
                            MapKey::I32(k) => k.to_string(),
                            MapKey::I64(k) => k.to_string(),
                            MapKey::U32(k) => k.to_string(),
                            MapKey::U64(k) => k.to_string(),
                            MapKey::String(k) => k.clone(),
                        },
                        value(v)?,
                    ))
                })
                .collect::<Result<_>>()?,
        ),
    })
}
pub fn subscription(from_slot: Option<u64>) -> SubscribeRequest {
    let mut req = SubscribeRequest {
        commitment: Some(CommitmentLevel::Processed as i32),
        from_slot,
        ..SubscribeRequest::default()
    };
    for (name, staker) in [
        ("max_yield", rewards_core::MAX_YIELD),
        ("exit", rewards_core::EXIT),
    ] {
        req.accounts.insert(
            format!("stake_{name}"),
            SubscribeRequestFilterAccounts {
                owner: vec![rewards_core::STAKE.into()],
                filters: vec![SubscribeRequestFilterAccountsFilter {
                    filter: Some(subscribe_request_filter_accounts_filter::Filter::Memcmp(
                        SubscribeRequestFilterAccountsFilterMemcmp {
                            offset: 12,
                            data: Some(
                                subscribe_request_filter_accounts_filter_memcmp::Data::Base58(
                                    staker.into(),
                                ),
                            ),
                        },
                    )),
                }],
                ..Default::default()
            },
        );
    }
    req.slots.insert(
        "all".into(),
        SubscribeRequestFilterSlots {
            filter_by_commitment: Some(false),
            ..Default::default()
        },
    );
    req.blocks_meta
        .insert("all".into(), SubscribeRequestFilterBlocksMeta {});
    req.transactions.insert(
        "programs".into(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),
            failed: Some(false),
            account_include: [
                rewards_core::STAKE,
                rewards_core::PROXY,
                rewards_core::JITO,
                rewards_core::PRIORITY,
                rewards_core::BONDS,
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            ..Default::default()
        },
    );
    req
}

pub fn replay_unavailable(message: &str) -> bool {
    let m = message.to_ascii_lowercase();
    if m.contains("429") || m.contains("rate limit") || m.contains("resourceexhausted") {
        return false;
    }
    m.contains("failed to get replay position")
        || (["from_slot", "fromslot", "from slot", "from-slot"]
            .iter()
            .any(|s| m.contains(s))
            && [
                "invalidargument",
                "invalid argument",
                "not supported",
                "not available",
                "out of range",
            ]
            .iter()
            .any(|s| m.contains(s)))
}

pub fn reconnect_delay_ms(attempt: u32, entropy: u64) -> u64 {
    let base = 10_000u64
        .saturating_mul(2u64.saturating_pow(attempt.min(10)))
        .min(96_000);
    base + entropy % (base / 4 + 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replay_rejection_and_backoff_match_real_gap_failure() {
        assert!(replay_unavailable(
            "Client specified an invalid argument: failed to get replay position for slot 468703315"
        ));
        assert!(!replay_unavailable(
            "HTTP 429 too many requests from_slot=468703315"
        ));
        assert!(!replay_unavailable("h2 protocol error: connection reset"));
        for entropy in [0, 1, 1000, u64::MAX] {
            assert!((10_000..=12_500).contains(&reconnect_delay_ms(0, entropy)));
            assert!((96_000..=120_000).contains(&reconnect_delay_ms(9, entropy)));
        }
        assert_ne!(reconnect_delay_ms(2, 0), reconnect_delay_ms(2, 1000));
    }
    #[test]
    fn node_schema_bytes_u64_and_optional_fields() {
        let pool = descriptors().unwrap();
        // Exercise exact scalar representation with generated typed protobuf messages.
        let update = SubscribeUpdate {
            filters: vec!["all".into()],
            update_oneof: Some(subscribe_update::UpdateOneof::Account(
                SubscribeUpdateAccount {
                    slot: 468_720_001,
                    account: Some(SubscribeUpdateAccountInfo {
                        pubkey: vec![1; 32],
                        lamports: u64::MAX,
                        write_version: 55,
                        data: vec![1, 2, 3],
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let v = encode_update(&update, &pool).unwrap();
        assert_eq!(v["account"]["slot"], "468720001");
        assert_eq!(v["account"]["account"]["lamports"], u64::MAX.to_string());
        assert_eq!(v["account"]["account"]["data"], "AQID");
        assert!(v["account"]["account"]["txnSignature"].is_null());
    }
    #[test]
    fn captured_transaction_and_cpi_roundtrip_through_typed_proto() {
        let pool = descriptors().unwrap();
        for fixture in [
            include_str!("../../rewards-core/tests/fixtures/initialize-transaction.json"),
            include_str!("../../rewards-core/tests/fixtures/cpi-transaction.json"),
        ] {
            let mut raw: Value = serde_json::from_str(fixture).unwrap();
            raw.as_object_mut().unwrap().remove("recv_ms");
            let original = rewards_core::model::Transaction::parse(&raw).unwrap();
            let desc = pool.get_message_by_name("geyser.SubscribeUpdate").unwrap();
            let serialized = raw.to_string();
            let mut deserializer = serde_json::Deserializer::from_str(&serialized);
            let dynamic = DynamicMessage::deserialize_with_options(
                desc,
                &mut deserializer,
                &prost_reflect::DeserializeOptions::new().deny_unknown_fields(false),
            )
            .unwrap();
            let typed = dynamic.transcode_to::<SubscribeUpdate>().unwrap();
            let encoded = encode_update(&typed, &pool).unwrap();
            let parsed = rewards_core::model::Transaction::parse(&encoded).unwrap();
            assert_eq!(
                serde_json::to_value(original).unwrap(),
                serde_json::to_value(parsed).unwrap()
            );
        }
    }
    #[test]
    fn filters_and_status_mapping_match_capture_contract() {
        let s = subscription(Some(123));
        assert_eq!(s.commitment, Some(0));
        assert_eq!(s.from_slot, Some(123));
        assert_eq!(s.accounts.len(), 2);
        assert_eq!(s.transactions["programs"].account_include.len(), 5);
        assert_eq!(SlotStatus::SlotDead as i32, 6);
        assert_eq!(RewardType::Staking as i32, 3);
        let u = SubscribeUpdate {
            update_oneof: Some(subscribe_update::UpdateOneof::Slot(SubscribeUpdateSlot {
                slot: 100,
                status: 2,
                ..Default::default()
            })),
            ..Default::default()
        };
        let v = encode_update(&u, &descriptors().unwrap()).unwrap();
        assert_eq!(v["slot"]["status"], 2);
    }
}
