use monsterxt::{peer, wire};
use serde_json::{Value, json};

fn unhex(hex: &str) -> Vec<u8> {
    assert_eq!(hex.len() % 2, 0);
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn cluster_rpcs_read_protobuf_frames_captured_from_node_and_rust() {
    let large = vec![0x5a_u8; 32 * 1024];
    let digest = json!(vec![0xee_u8; 16]); // regenerated at the default wire digest width
    let raw = include_str!("../../test/fixtures/peer-rpcs.json")
        .replace(r#""DIGEST""#, &digest.to_string())
        .replace(r#""$large""#, &json!(large).to_string());
    let fixture: Value = serde_json::from_str(&raw).unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let one_way = case.get("oneWay").and_then(Value::as_bool).unwrap_or(false);
        let base_key = if one_way { "oneWayPeer" } else { "peer" };
        let header_key = if one_way { "oneWayHeader" } else { "header" };
        let mut expected = fixture[base_key].as_object().unwrap().clone();
        expected.extend(case["message"].as_object().unwrap().clone());
        if wire::cmd_bytes() != 16
            && ["digest", "db1Hash", "checkpointDigest"]
                .iter()
                .any(|key| expected.contains_key(*key))
        {
            continue;
        }
        let header = fixture[header_key].as_str().unwrap();
        let body = case["body"]
            .as_str()
            .unwrap()
            .replace("$large", &"5a".repeat(large.len()));
        let packet = unhex(&format!("{header}{body}"));
        let env = peer::decode(&packet).unwrap();
        assert_eq!(env.to, fixture["to"]);
        // A pending repair has no sequence yet. Rust represents that as Option::None.
        if expected["type"] == "ack" && expected.get("seq") == Some(&Value::Null) {
            expected.remove("seq");
        }
        let actual = serde_json::to_value(&env.message).unwrap();
        assert_eq!(actual, Value::Object(expected));
        let encoded = peer::encode(&env.to, env.message).unwrap();
        let read_back = peer::decode(&encoded).unwrap();
        assert_eq!(read_back.to, env.to);
        assert_eq!(serde_json::to_value(&read_back.message).unwrap(), actual);
    }
}

#[test]
fn peer_frames_accept_reordered_protobuf_fields_and_reject_zero_cid_or_run() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../test/fixtures/peer-rpcs.json")).unwrap();
    let header = fixture["header"].as_str().unwrap();
    let body = fixture["cases"][0]["body"].as_str().unwrap();
    let standard = unhex(&format!("{header}{body}"));
    let reordered = unhex(&format!("{body}{header}"));
    let read = |bytes: &[u8]| serde_json::to_value(peer::decode(bytes).unwrap()).unwrap();
    assert_eq!(read(&reordered), read(&standard));
    // A later occurrence of singular cid=0 overrides the original and must be rejected.
    let mut bad_cid = standard.clone();
    bad_cid.extend_from_slice(&[0x18, 0x00]);
    assert!(peer::decode(&bad_cid).is_err());
    // A later occurrence of singular run=0 overrides the original and must be rejected.
    let mut bad_run = standard;
    bad_run.extend_from_slice(&[0x21, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert!(peer::decode(&bad_run).is_err());

    // peer::encode must reject empty member names with RpcIllegal.
    let valid_env = monsterxt::rpc::RpcEnvelope {
        from: "a".into(),
        run: Some("0000000000000001".into()),
        rpc: monsterxt::rpc::Rpc::Ack {
            cid: 1,
            term: 1,
            fields: Default::default(),
        },
    };
    assert_eq!(
        peer::encode("", valid_env.clone()).unwrap_err().code,
        Some(monsterxt::error::Code::RpcIllegal)
    );
    let mut empty_from = valid_env;
    empty_from.from.clear();
    assert_eq!(
        peer::encode("b", empty_from).unwrap_err().code,
        Some(monsterxt::error::Code::RpcIllegal)
    );
}
