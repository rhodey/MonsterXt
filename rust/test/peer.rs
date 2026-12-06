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
        let mut expected = fixture["peer"].as_object().unwrap().clone();
        expected.extend(case["message"].as_object().unwrap().clone());
        if wire::cmd_bytes() != 16
            && ["digest", "db1Hash", "checkpointDigest"]
                .iter()
                .any(|key| expected.contains_key(*key))
        {
            continue;
        }
        let header = if expected["toNonce"].is_null() {
            &fixture["discoveryHeader"]
        } else {
            &fixture["header"]
        };
        let body = case["body"]
            .as_str()
            .unwrap()
            .replace("$large", &"5a".repeat(large.len()));
        let packet = unhex(&format!("{}{body}", header.as_str().unwrap()));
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
fn peer_frames_accept_reordered_protobuf_fields_and_require_a_16_byte_cid() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../test/fixtures/peer-rpcs.json")).unwrap();
    let header = fixture["header"].as_str().unwrap();
    let body = fixture["cases"][0]["body"].as_str().unwrap();
    let mut standard = unhex(&format!("{header}{body}"));
    let reordered = unhex(&format!("{body}{header}"));
    let read = |bytes: &[u8]| serde_json::to_value(peer::decode(bytes).unwrap()).unwrap();
    assert_eq!(read(&reordered), read(&standard));
    // A later occurrence of the singular CID field overrides the original.
    standard.extend_from_slice(&[0x1a, 1, 0xaa]);
    assert!(peer::decode(&standard).is_err());
}
