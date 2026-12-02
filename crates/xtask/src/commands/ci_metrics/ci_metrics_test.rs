use super::*;

#[test]
fn remote_hosts_require_verify_full() {
    let host = "pooler.example.com";
    assert!(require_verified_tls(host, PgSslMode::VerifyFull).is_ok());
    for mode in [
        PgSslMode::Disable,
        PgSslMode::Allow,
        PgSslMode::Prefer,
        PgSslMode::Require,
        PgSslMode::VerifyCa,
    ] {
        assert!(require_verified_tls(host, mode).is_err(), "{mode:?}");
    }
}

#[test]
fn local_hosts_may_skip_tls() {
    for host in ["localhost", "127.0.0.1", "::1", "[::1]", "/var/run/postgresql"] {
        assert!(require_verified_tls(host, PgSslMode::Disable).is_ok(), "{host}");
    }
    // A name that merely starts like a loopback host is remote.
    assert!(require_verified_tls("localhost.example.com", PgSslMode::Require).is_err());
    assert!(require_verified_tls("127.0.0.1.example.com", PgSslMode::Require).is_err());
}

/// The loopback exemption follows the dial address when the URL supplies a
/// pin.
#[test]
fn tls_policy_checks_the_pinned_address() {
    for (pin, local) in [("127.0.0.1", true), ("192.0.2.10", false), ("2001:db8::10", false)] {
        let url = format!("postgres://localhost/db?hostaddr={pin}&sslmode=disable");
        let (options, target) = database_options(&url).unwrap();

        assert_eq!(target, pin);
        assert_eq!(require_verified_tls(&target, options.get_ssl_mode()).is_ok(), local);
    }
}

#[test]
fn transaction_pooler_is_refused() {
    assert!(require_session_connection(TRANSACTION_POOLER_PORT).is_err());
    assert!(require_session_connection(5432).is_ok());
}

/// Mirrors the pooler's error for an unknown project.
#[test]
fn errors_hide_database_identifiers() {
    let identifiers = vec![
        "aws-0-region.pooler.example.com".to_owned(),
        "ci_writer.abcdefghijklmnopqrst".to_owned(),
        "abcdefghijklmnopqrst".to_owned(),
    ];
    let error = anyhow::anyhow!(
        "(ENOTFOUND) tenant/user ci_writer.abcdefghijklmnopqrst not found at \
         aws-0-region.pooler.example.com, ref abcdefghijklmnopqrst"
    )
    .context("Failed to connect to the CI metrics database");

    assert_eq!(
        redact(&error, &identifiers).to_string(),
        "Failed to connect to the CI metrics database: (ENOTFOUND) tenant/user <redacted> not \
         found at <redacted>, ref <redacted>"
    );
}
