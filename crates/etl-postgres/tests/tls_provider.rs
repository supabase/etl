//! Isolate the process-wide rustls default, which can only be installed once.

#![cfg(feature = "tokio")]

use std::sync::Arc;

use etl_postgres::tokio::tls::tls_client_config;
use rustls::{
    RootCertStore,
    crypto::{CryptoProvider, aws_lc_rs},
};

#[test]
fn local_fallback_leaves_the_provider_choice_to_the_application() {
    let groups = |provider: &CryptoProvider| {
        provider.kx_groups.iter().map(|group| group.name()).collect::<Vec<_>>()
    };
    let aws_lc = aws_lc_rs::default_provider();
    let fallback = tls_client_config(RootCertStore::empty()).unwrap();

    assert!(CryptoProvider::get_default().is_none());
    assert_eq!(groups(fallback.crypto_provider()), groups(&aws_lc));

    aws_lc.install_default().unwrap();
    let installed = CryptoProvider::get_default().unwrap();
    let config = tls_client_config(RootCertStore::empty()).unwrap();

    assert!(Arc::ptr_eq(config.crypto_provider(), installed));
}
