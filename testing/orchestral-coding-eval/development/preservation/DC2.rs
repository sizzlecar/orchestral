#[cfg(test)]
fn independent_error(value: Value) -> (i64, String) {
    let response = json!({"jsonrpc": "2.0", "id": 41, "error": value});
    match decode_jsonrpc_message(response, 41) {
        Err(McpTransportError::Rpc { code, message }) => (code, message),
        _ => panic!("lost RPC failure"),
    }
}

#[cfg(test)]
#[test]
fn independent_negative_codes() {
    for code in [-1, -32603, i64::MIN] {
        assert_eq!(
            independent_error(json!({"code":code,"message":"detail"})),
            (code, "detail".to_owned())
        );
    }
}

#[cfg(test)]
#[test]
fn independent_decode_boundaries() {
    for code in [0, 1, i64::MAX] {
        assert_eq!(
            independent_error(json!({"code":code,"message":"detail"})),
            (code, "detail".to_owned())
        );
    }
    for value in [
        json!({}),
        json!({"code":"-2"}),
        json!({"code":1.5}),
        json!({"code":u64::MAX}),
    ] {
        assert_eq!(
            independent_error(value.clone()),
            (-32000, value.to_string())
        );
    }
    let body = json!({"jsonrpc":"2.0","id":41,"result":false});
    assert_eq!(
        decode_jsonrpc_message(body.clone(), 41).unwrap(),
        json!(false)
    );
    assert!(matches!(
        decode_jsonrpc_message(body, 42),
        Err(McpTransportError::Protocol(_))
    ));
}
