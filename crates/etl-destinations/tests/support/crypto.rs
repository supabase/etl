//! Process-wide TLS provider setup for destination tests.

use std::sync::Once;

/// Attempts to install the AWS-LC provider once per test process.
pub(crate) fn install_crypto_provider() {
    static INIT_CRYPTO: Once = Once::new();
    INIT_CRYPTO.call_once(|| {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    });
}
