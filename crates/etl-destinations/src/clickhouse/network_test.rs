use super::*;

#[test]
fn classifies_public_ipv4_addresses() {
    let cases = [
        ("8.8.8.8", true),
        ("100.63.255.255", true),
        ("100.128.0.0", true),
        ("192.0.0.9", true),
        ("192.0.0.10", true),
        ("198.17.255.255", true),
        ("198.20.0.0", true),
        ("0.0.0.0", false),
        ("10.0.0.1", false),
        ("100.64.0.0", false),
        ("100.127.255.255", false),
        ("127.0.0.1", false),
        ("169.254.169.254", false),
        ("172.16.0.1", false),
        ("192.168.0.1", false),
        ("192.0.0.8", false),
        ("192.0.0.11", false),
        ("192.0.2.1", false),
        ("192.88.99.1", false),
        ("198.18.0.0", false),
        ("198.19.255.255", false),
        ("198.51.100.1", false),
        ("203.0.113.1", false),
        ("224.0.0.1", false),
        ("240.0.0.1", false),
        ("255.255.255.255", false),
    ];

    for (input, expected) in cases {
        let address = input.parse().unwrap();
        assert_eq!(is_public_ip(address), expected, "{input}");
    }
}

#[test]
fn classifies_public_ipv6_addresses() {
    let cases = [
        ("2606:4700:4700::1111", true),
        ("2001:1::1", true),
        ("2001:1::2", true),
        ("2001:1::3", true),
        ("2001:3:ffff:ffff:ffff:ffff:ffff:ffff", true),
        ("2001:4:112:ffff:ffff:ffff:ffff:ffff", true),
        ("2001:20::1", true),
        ("2001:2f:ffff:ffff:ffff:ffff:ffff:ffff", true),
        ("2001:30::1", true),
        ("2001:3f:ffff:ffff:ffff:ffff:ffff:ffff", true),
        ("::", false),
        ("::1", false),
        ("::ffff:8.8.8.8", false),
        ("64:ff9b::808:808", true),
        ("64:ff9b::7f00:1", false),
        ("64:ff9b:1::1", false),
        ("100::1", false),
        ("2001::1", false),
        ("2001:1::", false),
        ("2001:1::4", false),
        ("2001:1f:ffff:ffff:ffff:ffff:ffff:ffff", false),
        ("2001:2::1", false),
        ("2001:4::1", false),
        ("2001:4:111:ffff:ffff:ffff:ffff:ffff", false),
        ("2001:4:113::1", false),
        ("2001:40::1", false),
        ("2001:db8::1", false),
        ("2002::1", false),
        ("3ffe::1", false),
        ("3fff::1", false),
        ("5f00::1", false),
        ("fc00::1", false),
        ("fe80::1", false),
        ("ff02::1", false),
    ];

    for (input, expected) in cases {
        let address = input.parse().unwrap();
        assert_eq!(is_public_ip(address), expected, "{input}");
    }
}

#[test]
fn rejects_empty_and_mixed_dns_answers() {
    let public = "8.8.8.8:443".parse().unwrap();
    let private = "127.0.0.1:443".parse().unwrap();

    assert_eq!(ensure_public_socket_addresses(&[]).unwrap_err().kind(), io::ErrorKind::NotFound);
    assert!(ensure_public_socket_addresses(&[public]).is_ok());
    assert_eq!(
        ensure_public_socket_addresses(&[public, private]).unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
}

#[tokio::test]
async fn guarded_client_rejects_private_literal() {
    let url = Url::parse("https://127.0.0.1:8443").unwrap();
    let result = new_public_client(&url, Duration::from_secs(1)).await;

    assert_eq!(result.err().unwrap().kind(), ErrorKind::ConfigError);
}

#[tokio::test]
async fn guarded_client_accepts_public_literal() {
    let url = Url::parse("https://8.8.8.8:8443").unwrap();

    assert!(new_public_client(&url, Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn guarded_client_rejects_localhost_dns_answer() {
    let url = Url::parse("https://localhost:8443").unwrap();
    let result = new_public_client(&url, Duration::from_secs(5)).await;

    assert_eq!(result.err().unwrap().kind(), ErrorKind::ConfigError);
}
