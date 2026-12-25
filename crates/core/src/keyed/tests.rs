use super::*;

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

/// RFC 4231, test cases 1, 2, 4 and 6 (a key longer than a block).
#[test]
fn hmac_sha256_matches_rfc_4231() {
    let cases: [(Vec<u8>, &[u8], &str); 4] = [
        (
            vec![0x0b; 20],
            b"Hi There",
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
        ),
        (
            b"Jefe".to_vec(),
            b"what do ya want for nothing?",
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
        ),
        (
            unhex("0102030405060708090a0b0c0d0e0f10111213141516171819"),
            &[0xcd; 50],
            "82558a389a443c0ea4cc819899f2083a85f0faa3e578f8077a2e3ff46729665b",
        ),
        (
            vec![0xaa; 131],
            b"Test Using Larger Than Block-Size Key - Hash Key First",
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
        ),
    ];
    for (key, message, expected) in cases {
        assert_eq!(hex(&hmac_sha256(&key, message)), expected);
    }
}

#[test]
fn two_secrets_give_the_same_bytes_different_addresses() {
    let a = Secret::new([1; SECRET_BYTES]);
    let b = Secret::new([2; SECRET_BYTES]);
    assert_ne!(a.address(b"chunk"), b.address(b"chunk"));
    assert_eq!(a.address(b"chunk"), a.address(b"chunk"));
    assert!(is_address(&a.address(b"chunk")));
}

#[test]
fn a_secret_is_never_printed() {
    let secret = Secret::new([0x42; SECRET_BYTES]);
    assert_eq!(format!("{secret:?}"), "Secret(<redacted>)");
    assert_eq!(Secret::from_stored(secret.stored()), Some(secret));
    assert_eq!(Secret::from_stored(&[0; 31]), None);
}
