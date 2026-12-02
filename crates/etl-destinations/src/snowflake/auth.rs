//! Key-pair JWT authentication for the Snowflake SQL and Streaming APIs.
//!
//! Flow:
//!   1. Load RSA private key from config, derive a public-key fingerprint
//!   2. Sign a short-lived JWT (1 h) identifying the account and user
//!   3. Exchange the JWT at `POST {account_url}/oauth/token` for a bearer token
//!      (~10 min TTL)
//!   4. Cache the bearer token; refresh proactively when < 2 min remain
//!
//! The `scope` parameter is intentionally omitted from the token exchange so
//! the resulting token is accepted by both the SQL REST API and the Snowpipe
//! Streaming REST API. Setting `scope=<ingest_host>` would restrict the token
//! to a single ingest host.
//!
//! Ref: <https://docs.snowflake.com/en/user-guide/key-pair-auth>
//! Ref: <https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-rest-api>

use std::{future::Future, time::Duration};

use aws_lc_rs::{encoding::AsDer, signature::KeyPair as _};
use base64::{Engine as _, engine::general_purpose as base64_engine};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use reqwest::StatusCode;
use secrecy::{ExposeSecret as _, SecretString, zeroize::Zeroizing};
use sha2::Digest as _;
use tokio::{sync::Mutex, time::Instant};
use tracing::warn;

use crate::snowflake::{
    Config, Error, Result,
    config::{HTTP_CONNECT_TIMEOUT, HTTP_REQUEST_TIMEOUT},
};

/// Self-signed JWT validity window (Snowflake rejects JWTs older than this).
const TOKEN_LIFETIME_SECS: u64 = 3600;

/// Refresh the scoped token this far before it expires to avoid mid-request
/// expiry. One request can run for [`HTTP_REQUEST_TIMEOUT`], so the buffer
/// must cover it.
const TOKEN_REFRESH_BUFFER: Duration = Duration::from_secs(120);
const _: () = assert!(TOKEN_REFRESH_BUFFER.as_secs() > HTTP_REQUEST_TIMEOUT.as_secs());

/// Token produced by Snowflake's `/oauth/token` endpoint.
///
/// "Scoped" in Snowflake's terminology refers to the token being a short-lived,
/// restricted derivative of the raw JWT, not the `scope` request parameter
/// (which controls host restriction and is optional; see module docs).
pub struct ScopedToken {
    pub(crate) access_token: SecretString,
    pub(crate) expires_at: Instant,
}

/// Abstracts the HTTP call that exchanges a self-signed JWT for a scoped token.
pub trait TokenExchanger: Send + Sync {
    fn exchange(
        &self,
        account_url: &str,
        jwt: &str,
    ) -> impl Future<Output = Result<ScopedToken>> + Send;
}

/// Provides a valid bearer token and supports invalidation.
pub trait TokenProvider: Send + Sync {
    /// Return a valid bearer token, refreshing it if necessary.
    fn get_token(&self) -> impl Future<Output = Result<String>> + Send;

    /// Invalidate any cached token, forcing a fresh exchange on the next
    /// [`get_token`](Self::get_token) call.
    fn invalidate_token(&self) -> impl Future<Output = ()> + Send;
}

/// Sends a request with the cached token and returns Snowflake's response.
///
/// When Snowflake answers 401, the token is invalidated and the request is
/// sent once more with a fresh token. A second 401 is returned to the caller,
/// so a bad credential stops for an operator instead of retrying.
pub(crate) async fn send_with_token_refresh<T: TokenProvider>(
    auth: &T,
    request: impl Fn(&str) -> reqwest::RequestBuilder,
) -> Result<reqwest::Response> {
    let mut refreshed = false;
    loop {
        let token = Zeroizing::new(auth.get_token().await?);
        let response = request(&token).send().await.map_err(Error::HttpTransport)?;
        if response.status() != StatusCode::UNAUTHORIZED || refreshed {
            return Ok(response);
        }

        warn!("snowflake rejected the token, invalidating it");
        auth.invalidate_token().await;
        refreshed = true;
    }
}

/// Production implementation that calls Snowflake's OAuth endpoint over HTTP.
pub struct HttpExchanger {
    http: reqwest::Client,
}

impl HttpExchanger {
    pub fn new(http: reqwest::Client) -> Self {
        Self { http }
    }
}

impl TokenExchanger for HttpExchanger {
    async fn exchange(&self, account_url: &str, jwt: &str) -> Result<ScopedToken> {
        let url = format!("{account_url}/oauth/token");
        let body =
            format!("grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer&assertion={jwt}");

        let response = self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(body)
            .send()
            .await?;

        let status = response.status();

        // Likely wrong key, non-retriable.
        if status == StatusCode::UNAUTHORIZED {
            return Err(Error::Auth("Token exchange rejected (401)".to_owned()));
        }

        // Transient failure, probably retriable error.
        if status.is_client_error() || status.is_server_error() {
            return Err(Error::HttpStatus { status, body: String::new() });
        }

        // Snowflake returns the scoped token as a raw JWT (RFC 7519).
        let body_text: SecretString = response.text().await?.into();
        let expires_at = decode_token_expiry(body_text.expose_secret())?;

        Ok(ScopedToken { access_token: body_text, expires_at })
    }
}

/// Manages key-pair authentication and scoped-token lifecycle.
///
/// Signs a JWT locally, exchanges it for a short-lived scoped token via
/// Snowflake's OAuth endpoint, and caches the result.
pub struct AuthManager<E = HttpExchanger> {
    config: Config,
    account: String,
    user: String,
    encoding_key: EncodingKey,
    key_fingerprint: String,
    cached_token: Mutex<Option<ScopedToken>>,
    exchanger: E,
}

impl AuthManager<HttpExchanger> {
    /// Build an `AuthManager` from Snowflake configuration.
    ///
    /// Creates its own internal `reqwest::Client` via `HttpExchanger`.
    pub fn new(config: Config) -> Result<Self> {
        Self::with_exchanger(
            config,
            HttpExchanger::new(
                reqwest::Client::builder()
                    .connect_timeout(HTTP_CONNECT_TIMEOUT)
                    .timeout(HTTP_REQUEST_TIMEOUT)
                    .build()
                    .expect("failed to build HTTP client"),
            ),
        )
    }
}

impl<E: TokenExchanger> AuthManager<E> {
    /// Build an `AuthManager` from Snowflake configuration.
    ///
    /// The public-key fingerprint is derived and reused for every JWT. Accepts
    /// PKCS#8 (encrypted or plain) and PKCS#1 PEM formats.
    pub fn with_exchanger(mut config: Config, exchanger: E) -> Result<Self> {
        let account = config.account_id.to_uppercase();
        let user = config.username.to_uppercase();
        let (private_key, passphrase) = config.take_credentials()?;
        let (pkcs1_der, key_pair) =
            decode_and_load_rsa_key(private_key.expose_secret(), passphrase.as_ref())?;

        // Snowflake identifies keys by SHA-256(DER-encoded public key).
        let pub_der = key_pair
            .public_key()
            .as_der()
            .map_err(|_| Error::Auth("failed to encode public key to DER".into()))?;
        let hash = sha2::Sha256::digest(pub_der.as_ref());
        let b64 = base64_engine::STANDARD.encode(hash);
        let key_fingerprint = format!("SHA256:{b64}");

        // jsonwebtoken's aws_lc_rs backend passes these bytes to
        // RsaKeyPair::from_der(), which expects PKCS#1 (raw RSA) DER.
        let encoding_key = EncodingKey::from_rsa_der(&pkcs1_der);

        Ok(Self {
            config,
            account,
            user,
            encoding_key,
            key_fingerprint,
            cached_token: Mutex::new(None),
            exchanger,
        })
    }

    /// Return sanitized Snowflake configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// Create a short-lived JWT (1 hour) used to request a scoped OAuth token.
    fn generate_jwt(&self) -> Result<SecretString> {
        #[derive(serde::Serialize)]
        struct JwtClaims {
            iss: String,
            sub: String,
            iat: u64,
            exp: u64,
        }

        let iat = jsonwebtoken::get_current_timestamp();
        let claims = JwtClaims {
            iss: format!("{}.{}.{}", self.account, self.user, self.key_fingerprint),
            sub: format!("{}.{}", self.account, self.user),
            iat,
            exp: iat + TOKEN_LIFETIME_SECS,
        };

        jsonwebtoken::encode(&Header::new(Algorithm::RS256), &claims, &self.encoding_key)
            .map(Into::into)
            .map_err(|e| Error::Auth(format!("failed to sign JWT: {e}")))
    }
}

impl<E: TokenExchanger> TokenProvider for AuthManager<E> {
    /// Return a valid scoped token, refreshing it if necessary.
    async fn get_token(&self) -> Result<String> {
        let mut cached = self.cached_token.lock().await;

        if let Some(ref token) = *cached
            && token.expires_at > Instant::now() + TOKEN_REFRESH_BUFFER
        {
            return Ok(token.access_token.expose_secret().to_owned());
        }

        tracing::debug!("refreshing snowflake scoped token");

        let jwt = self.generate_jwt()?;
        let scoped =
            self.exchanger.exchange(self.config.account_url(), jwt.expose_secret()).await?;
        let access_token = scoped.access_token.expose_secret().to_owned();
        *cached = Some(scoped);

        Ok(access_token)
    }

    /// Invalidate the cached scoped token.
    ///
    /// The next call to [`TokenProvider::get_token`] will perform a fresh token
    /// exchange.
    async fn invalidate_token(&self) {
        *self.cached_token.lock().await = None;
    }
}

/// Decode a PEM-encoded RSA private key, returning the PKCS#1 DER bytes (for
/// jsonwebtoken) and a loaded `KeyPair` (for fingerprint derivation).
///
/// Supports encrypted PKCS#8, plain PKCS#8, and PKCS#1 PEM formats.
fn decode_and_load_rsa_key(
    pem_text: &str,
    passphrase: Option<&secrecy::SecretString>,
) -> Result<(Zeroizing<Vec<u8>>, aws_lc_rs::rsa::KeyPair)> {
    use pkcs8::der::{Decode as _, SecretDocument};

    let der_bytes = Zeroizing::new(if let Some(pass) = passphrase {
        let (_, doc) = SecretDocument::from_pem(pem_text)
            .map_err(|e| Error::Auth(format!("failed to parse encrypted PEM: {e}")))?;
        let enc = pkcs8::EncryptedPrivateKeyInfoRef::try_from(doc.as_bytes())
            .map_err(|e| Error::Auth(format!("failed to parse encrypted key: {e}")))?;
        enc.decrypt(pass.expose_secret())
            .map_err(|e| Error::Auth(format!("failed to decrypt private key: {e}")))?
            .as_bytes()
            .to_vec()
    } else {
        let (_, doc) = SecretDocument::from_pem(pem_text)
            .map_err(|e| Error::Auth(format!("failed to parse private key PEM: {e}")))?;
        doc.as_bytes().to_vec()
    });

    // Try PKCS#8: extract the inner RSA key for jsonwebtoken, load via
    // from_pkcs8.
    if let Ok(pki) = pkcs8::PrivateKeyInfoRef::from_der(&der_bytes) {
        let key_pair = aws_lc_rs::rsa::KeyPair::from_pkcs8(&der_bytes)
            .map_err(|e| Error::Auth(format!("failed to load RSA key: {e}")))?;

        return Ok((Zeroizing::new(pki.private_key.as_bytes().to_vec()), key_pair));
    }

    // Raw PKCS#1 DER: use directly.
    let key_pair = aws_lc_rs::rsa::KeyPair::from_der(&der_bytes)
        .map_err(|e| Error::Auth(format!("failed to load RSA key: {e}")))?;
    Ok((der_bytes, key_pair))
}

/// Extract `exp` from a raw JWT (RFC 7519) and convert to monotonic Instant.
///
/// Returned value is adjusted accordingly to how much time remains for original
/// expiry to happen.
fn decode_token_expiry(token: &str) -> Result<Instant> {
    let payload = token
        .split('.')
        .nth(1)
        .ok_or_else(|| Error::Auth("scoped token is not a valid JWT (missing payload)".into()))?;

    let bytes = base64_engine::URL_SAFE_NO_PAD
        .decode(payload)
        .map_err(|e| Error::Auth(format!("scoped token payload is not valid base64: {e}")))?;

    let claims: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|e| Error::Auth(format!("scoped token payload is not valid JSON: {e}")))?;

    let exp = claims["exp"]
        .as_u64()
        .ok_or_else(|| Error::Auth("scoped token is missing the `exp` claim".into()))?;

    let remaining = exp.saturating_sub(jsonwebtoken::get_current_timestamp());

    Ok(Instant::now() + Duration::from_secs(remaining))
}

#[cfg(test)]
#[path = "auth_test.rs"]
mod tests;
