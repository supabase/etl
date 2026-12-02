use secrecy::ExposeSecret;

use super::*;

const PRIVATE_KEY: &str = "fake-private-key";

#[test]
fn new_builds_account_url_for_valid_id() {
    let config = Config::new("myorg-myaccount", "USER", "DB", "PUBLIC").expect("valid id");
    assert_eq!(config.account_url(), "https://MYORG-MYACCOUNT.snowflakecomputing.com");
}

#[test]
fn new_rejects_injection_in_account_id() {
    for id in ["127.0.0.1:8443/x", "attacker.example/foo", "169.254.169.254#", "evil@host", ""] {
        assert!(
            Config::new(id, "USER", "DB", "PUBLIC").is_err(),
            "should reject account_id {id:?}"
        );
    }
}

#[test]
fn parses_connection_json() {
    for passphrase in [None, Some(""), Some(" \t"), Some("placeholder-passphrase")] {
        let connection = serde_json::json!({
            "account": "org-account",
            "user": "etl_user",
            "database": "ETL_DEV",
            "schema": "PUBLIC",
            "role": "ETL_TEST_ROLE",
            "private_key_passphrase": passphrase,
            "private_key": PRIVATE_KEY
        });
        let config =
            Config::parse_connection_json(&connection.to_string(), "Snowflake connection string")
                .unwrap();

        assert_eq!(config.account(), "org-account");
        assert_eq!(config.user(), "etl_user");
        assert_eq!(config.database(), "ETL_DEV");
        assert_eq!(config.schema(), "PUBLIC");
        assert_eq!(config.role(), Some("ETL_TEST_ROLE"));
        assert_eq!(config.private_key().unwrap().expose_secret(), PRIVATE_KEY);
        assert_eq!(
            config.private_key_passphrase().map(ExposeSecret::expose_secret),
            passphrase.filter(|passphrase| !passphrase.trim().is_empty())
        );
    }
}

#[test]
fn rejects_missing_required_fields() {
    for connection in [
        "{}",
        r#"{"account":"","user":"user","database":"db","schema":"schema","private_key":"key"}"#,
        r#"{"account":"org","user":"user","database":"db","schema":"schema","private_key":""}"#,
    ] {
        assert!(Config::parse_connection_json(connection, "Snowflake connection string").is_err());
    }
}

#[test]
fn clone_without_credentials_drops_private_key_material() {
    let config = Config::new("org-account", "etl_user", "ETL_DEV", "PUBLIC")
        .expect("valid config")
        .with_private_key("secret-key", Some("secret-passphrase".to_owned().into()));

    let sanitized = config.clone_without_credentials();

    assert_eq!(sanitized.account(), "org-account");
    assert!(sanitized.private_key().is_none());
    assert!(sanitized.private_key_passphrase().is_none());
}
