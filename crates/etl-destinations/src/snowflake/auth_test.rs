use super::*;

/// Failed OAuth exchanges must not retain a provider's echoed token.
#[tokio::test]
async fn token_exchange_errors_omit_response_body() {
    use crate::snowflake::test_server::serve_responses;

    for status in [401, 500] {
        let (url, server) = serve_responses(vec![(status, "placeholder-response-secret")]).await;
        let exchanger = HttpExchanger::new(reqwest::Client::builder().no_proxy().build().unwrap());

        let error = exchanger.exchange(&url, "placeholder-jwt").await.err().unwrap();

        assert!(!format!("{error:?}").contains("placeholder-response-secret"));
        assert!(!error.to_string().contains("placeholder-response-secret"));

        server.await.unwrap();
    }
}

// Non-secret RSA key generated only for hermetic auth unit tests.
const TEST_PRIVATE_KEY: &str = r#"-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQDOiGnVXNdtwyJr
jOJHno9nS+oVBl7PHU+64VvVL7EHZ5hzyL+ZM6bdM+CDjKmaJ0g8TiCPcHTHXnRY
fMcuaZKk5VOsR1xi81biezJj/Q/TGb+Vja4TD7f4DnTmxG0xnQXsceya5fzQM8lB
D9FzIOk0rR4UHw/zIvB4FhpAqaHWxFcgIMDKGv3puYmooXtTOhepgAlATZuKrfBQ
AqdbaMWDtucGcfQru02GOXqn/JeggDKSQ5xlCguhocUPEVxI9ZwHh+yCVtxurAtc
6z0gyQ2dlbZHG91KParLCaDU2Ff9Pf8ubE/HVv+8RtLoqYISWOPGE7W1V8pbprQ7
scg6J9iVAgMBAAECggEAIorcMIw7l6cITbadbd8OGveuad/L4ZYEbLweUNSOJi/k
ZpEPwn7KDLsNdNME1rx1L2jdtz/WuDWK/fW4loGfviaAzRKOWBpc0LpMHj8H84Wd
7lRo5dU+LqW0VZhKrv6VLAuNyAZpNyVCJriPjlLVzjKaEkFzuHWChIMl1uTIJZQa
F88mP4YpbJfpSU3b94eUFwPsYL8dCQCujLpriehMnBN+3qLK39JMbQk4xSzcQ8r6
+L6ZVTcmKaXMWWH6e4Tm08SvX6SgAfxZm/v5LlByEQRlxfergGlLA8+4lYM8JbXi
eut7EOjMloA/eE+3edJubvPmWmu+30lL0x1Fkcz2QQKBgQDml5T2Xvj/khna6mqy
HEG42RThWdapXg3OcxjXzcYfxQd9Uke34fwgo7LAsegONJgakmFdqVrvMUiU+sio
s8Ds4iHw3yqOqDel06PYTkn10J8vWgyP4Z1KT6wuSMdAYqnze4EQr4+36lGFpEll
QvvX/rjvydqKo2pxtVhOf7S4xQKBgQDlSi5eAn2MZXc7zi+QE/iK8TWdpKkeaDBR
AhiV7XGKwq0yBWdGYv11cVSKNpjJ9gCNcAYSFOoNNz6532Y/2DQvhAvfvkP4m08D
jU5HpPw5GEYUtXySbCJ1DkEPrX4lqkXA5Uw4DcMWmmA5YONgJ6BN0bd2zqSSoY2g
wTn/53d9kQKBgQDWmbvIjhqtvwrQ8djaafHAVkdYcoOUnDO9LuCv9pGsf3G48BpO
x8Idnjt9mhSdI9Vq5VA4GqTGdtdVzw9v8dpamxl7UjYJDgS8D3ssk6/BVabQKr4G
KbJ4ti1H5fOJuEjykL5NCRZ301qLRZoI443+NtFmWDVLUUp/CIZmh/NpAQKBgB5g
7LHB7LZsPxbqY3zYWIa4HJ1tUobX0Qb6mx1KH0/+KQpGkv9NYD1uLYA+aZHgiQQ0
Qmmk4bmshyADTD3LPGbLPPOA9up6UUasMyHk5xH9eFOIFCAmOY5+u/oCx4LgA2vi
NW37zMwy2ergPl/gACovTfpsuHtA8k3JLBEOrtMxAoGBAMXOs1j0+p1Y7gm7lppF
FXYtPt7sn+eROS9ACov4lrhXqIjgiLxBiQbO34dSy8X3sb18W8vIckeRrHE7zcLE
G/8wosvgIJ5zIqMZSeT3WFS82C9dk7ad2L1LEMbL/AHvXxgIr/sjNuReIBXFmp/t
P23pIjtEtEPNpGkXj0aB1RDq
-----END PRIVATE KEY-----"#;

struct TestExchanger;

impl TokenExchanger for TestExchanger {
    async fn exchange(&self, _account_url: &str, _jwt: &str) -> Result<ScopedToken> {
        Ok(ScopedToken {
            access_token: "fresh-token-from-exchange".into(),
            expires_at: Instant::now() + Duration::from_secs(3600),
        })
    }
}

impl<E: TokenExchanger> AuthManager<E> {
    fn inject_token_for_test(&self, access_token: String, ttl: std::time::Duration) {
        *self.cached_token.try_lock().unwrap() = Some(ScopedToken {
            access_token: access_token.into(),
            expires_at: Instant::now() + ttl,
        });
    }

    fn fingerprint(&self) -> &str {
        &self.key_fingerprint
    }
}

fn make_test_config(account_id: &str, username: &str) -> Config {
    Config::new(account_id, username, "TEST_DB", "PUBLIC")
        .expect("valid config")
        .with_private_key(TEST_PRIVATE_KEY, None)
}

fn make_test_manager() -> AuthManager<TestExchanger> {
    AuthManager::with_exchanger(make_test_config("TESTORG-TESTACCOUNT", "TESTUSER"), TestExchanger)
        .expect("AuthManager::with_exchanger")
}

fn make_test_manager_with_account(account_id: &str, username: &str) -> AuthManager<TestExchanger> {
    AuthManager::with_exchanger(make_test_config(account_id, username), TestExchanger)
        .expect("AuthManager::with_exchanger")
}

#[test]
fn jwt_claims() {
    let cases = [
        // (input_account, input_user, expected_account, expected_user).
        ("TESTORG-TESTACCOUNT", "TESTUSER", "TESTORG-TESTACCOUNT", "TESTUSER"),
        ("org-account", "my_user", "ORG-ACCOUNT", "MY_USER"),
    ];

    fn decode_jwt_claims(jwt: &str) -> serde_json::Value {
        let parts: Vec<&str> = jwt.split('.').collect();
        assert_eq!(parts.len(), 3, "JWT must have 3 dot-separated parts");
        let payload_bytes =
            base64_engine::URL_SAFE_NO_PAD.decode(parts[1]).expect("base64 decode payload");
        serde_json::from_slice(&payload_bytes).expect("json parse claims")
    }

    for (account, user, expect_account, expect_user) in cases {
        let manager = make_test_manager_with_account(account, user);
        let jwt = manager.generate_jwt().expect("generate_jwt");
        let claims = decode_jwt_claims(jwt.expose_secret());

        // Issuer must be ACCOUNT.USER.FINGERPRINT.
        let iss = claims["iss"].as_str().expect("iss");
        assert!(
            iss.starts_with(&format!("{expect_account}.{expect_user}.SHA256:")),
            "unexpected iss: {iss}"
        );

        // Subject must be ACCOUNT.USER.
        assert_eq!(claims["sub"], format!("{expect_account}.{expect_user}"));

        // Token must expire exactly TOKEN_LIFETIME_SECS after issuance.
        let iat = claims["iat"].as_u64().expect("iat");
        let exp = claims["exp"].as_u64().expect("exp");
        assert_eq!(exp, iat + TOKEN_LIFETIME_SECS);
    }
}

#[test]
fn key_fingerprint_format() {
    let manager = make_test_manager();

    // Auth sanitized config, by consuming PK and secret passphrase.
    assert!(manager.config().private_key().is_none());
    assert!(manager.config().private_key_passphrase().is_none());

    let fp = manager.fingerprint();

    // Fingerprint must use the SHA256: prefix per Snowflake convention.
    assert!(fp.starts_with("SHA256:"), "fingerprint missing SHA256 prefix");

    // The base64 payload must decode to exactly 32 bytes (SHA-256 digest).
    let b64_part = &fp["SHA256:".len()..];
    let decoded = base64_engine::STANDARD.decode(b64_part).expect("base64 decode fingerprint");
    assert_eq!(decoded.len(), 32, "SHA-256 digest must be 32 bytes");
}

#[test]
fn config_derives_account_url() {
    let config = Config::new("ORG-ACCT", "USER", "TEST_DB", "PUBLIC").expect("valid config");
    assert_eq!(config.account_url(), "https://ORG-ACCT.snowflakecomputing.com");
}

#[tokio::test]
async fn token_cache_hit() {
    let manager = make_test_manager();
    manager.inject_token_for_test(
        "cached-token-123".to_owned(),
        TOKEN_REFRESH_BUFFER + Duration::from_secs(60),
    );

    // A non-expired token should be returned directly from cache.
    let token = manager.get_token().await.expect("get_token");
    assert_eq!(token, "cached-token-123");
}

#[tokio::test]
async fn token_cache_expired_triggers_refresh() {
    let manager = make_test_manager();

    // Inject a token whose TTL is inside the refresh buffer.
    manager.inject_token_for_test(
        "stale-token".to_owned(),
        TOKEN_REFRESH_BUFFER - Duration::from_secs(30),
    );

    // get_token should detect the stale cache and call the exchanger.
    let token = manager.get_token().await.expect("get_token");

    // The fresh token from FakeExchanger must be returned
    assert_ne!(token, "stale-token", "still getting stale token");
    assert_eq!(token, "fresh-token-from-exchange", "unexpected refreshed token");

    // The cache must now hold the fresh token.
    {
        let cached = manager.cached_token.try_lock().unwrap();
        let entry = cached.as_ref().expect("cache should not be empty");
        assert_eq!(entry.access_token.expose_secret(), "fresh-token-from-exchange");
    }

    // Second call should return the cached fresh token without
    // re-exchanging.
    let token = manager.get_token().await.expect("get_token");
    assert_eq!(token, "fresh-token-from-exchange");
}
