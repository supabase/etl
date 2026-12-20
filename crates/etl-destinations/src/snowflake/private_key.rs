use std::{error::Error, fmt};

use aws_lc_rs::{error::KeyRejected, rsa::KeyPair};
use pkcs8::{
    EncryptedPrivateKeyInfoRef, PrivateKeyInfoRef, SecretDocument,
    der::Decode as _,
    pkcs5::{self, EncryptionScheme, pbes2::Kdf},
};
use secrecy::{ExposeSecret as _, SecretString, zeroize::Zeroizing};

/// A PEM envelope for even an 8192-bit RSA private key fits within this limit.
const MAX_KEY_PEM_BYTES: usize = 16 * 1024;

/// Cap the PBKDF2 work of one encrypted private-key load.
const MAX_PBKDF2_ITERATIONS: u32 = 1_000_000;

/// Allow OpenSSL's default scrypt settings with scratch space.
const MAX_SCRYPT_MEMORY_BYTES: u64 = 20 * 1024 * 1024;

/// The supplied Snowflake credentials cannot be loaded as an RSA private key.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PrivateKeyValidationError {
    /// The RSA modulus is smaller than Snowflake's minimum.
    TooSmall,
    /// The supplied passphrase and encrypted PKCS#8 key could not be used
    /// together.
    Decryption,
    /// A passphrase was supplied for a recognized plain key.
    UnexpectedPassphrase,
    /// The encrypted envelope or its encryption scheme is unsupported.
    InvalidEncryption,
    /// The PEM size or decryption cost exceeds the validation budget.
    ValidationLimit,
    /// The input could not be loaded as a supported RSA key.
    InvalidKey,
}

impl PrivateKeyValidationError {
    /// Returns a customer-facing message that contains no credential material.
    pub fn message(&self) -> &'static str {
        match self {
            Self::TooSmall => "Snowflake requires an RSA private key of at least 2048 bits.",
            Self::Decryption => {
                "Provide the correct passphrase for an encrypted PKCS#8 private key."
            }
            Self::UnexpectedPassphrase => {
                "This private key is unencrypted. Clear the stored passphrase and try again."
            }
            Self::InvalidEncryption => {
                "Use an encrypted PKCS#8 private key with supported encryption, such as PBES2 with \
                 AES-256-CBC."
            }
            Self::ValidationLimit => {
                "The private key exceeds the supported size or decryption cost. Provide a smaller \
                 PEM or re-export the key with standard encryption settings."
            }
            Self::InvalidKey => {
                "Provide a valid RSA private key in PEM format and its passphrase if encrypted."
            }
        }
    }
}

impl fmt::Display for PrivateKeyValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl Error for PrivateKeyValidationError {}

/// AWS-LC enforces the modulus range. Its diagnostic only selects the
/// customer-facing message.
fn rsa_key_error(error: KeyRejected) -> PrivateKeyValidationError {
    match error.description_() {
        "TooSmall" => PrivateKeyValidationError::TooSmall,
        _ => PrivateKeyValidationError::InvalidKey,
    }
}

/// Accept only KDF parameters that fit the validation resource budget.
fn kdf_within_budget(kdf: &Kdf) -> bool {
    match kdf {
        Kdf::Pbkdf2(params) => (1..=MAX_PBKDF2_ITERATIONS).contains(&params.iteration_count),
        Kdf::Scrypt(params) => {
            let n = params.cost_parameter;
            let r = u64::from(params.block_size);
            let p = u64::from(params.parallelization);
            // Bound N first so products with the two u16 parameters fit u64.
            // Budget scratch space for every parallel block. This caps both
            // allocations and the total N * r * p work.
            (2..=MAX_SCRYPT_MEMORY_BYTES / 128).contains(&n)
                && n.is_power_of_two()
                && r > 0
                && p > 0
                && 128 * r * p * (n + 2) <= MAX_SCRYPT_MEMORY_BYTES
        }
        _ => false,
    }
}

/// New credentials have a per-key resource budget. Already configured keys
/// retain the connector's existing decryption behavior.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyUse {
    Validation,
    #[cfg(feature = "snowflake")]
    Configured,
}

/// Loads the RSA signing key and the PKCS#1 DER required by the JWT encoder.
pub(super) fn load_private_key(
    private_key: &SecretString,
    passphrase: Option<&SecretString>,
    key_use: KeyUse,
) -> Result<(Zeroizing<Vec<u8>>, KeyPair), PrivateKeyValidationError> {
    let pem = private_key.expose_secret();
    if key_use == KeyUse::Validation && pem.len() > MAX_KEY_PEM_BYTES {
        return Err(PrivateKeyValidationError::ValidationLimit);
    }

    let (_, document) =
        SecretDocument::from_pem(pem).map_err(|_| PrivateKeyValidationError::InvalidKey)?;
    let document = if let Some(passphrase) = passphrase {
        let der = document.as_bytes();
        let encrypted_key = EncryptedPrivateKeyInfoRef::try_from(der).map_err(|_| {
            if PrivateKeyInfoRef::from_der(der).is_ok() || KeyPair::from_der(der).is_ok() {
                PrivateKeyValidationError::UnexpectedPassphrase
            } else {
                PrivateKeyValidationError::InvalidEncryption
            }
        })?;
        if key_use == KeyUse::Validation {
            let EncryptionScheme::Pbes2(params) = &encrypted_key.encryption_algorithm else {
                return Err(PrivateKeyValidationError::InvalidEncryption);
            };
            if !kdf_within_budget(&params.kdf) {
                return Err(PrivateKeyValidationError::ValidationLimit);
            }
        }

        encrypted_key.decrypt(passphrase.expose_secret()).map_err(|error| match error {
            pkcs8::Error::EncryptedPrivateKey(
                pkcs5::Error::UnsupportedAlgorithm { .. }
                | pkcs5::Error::NoPbes1CryptSupport
                | pkcs5::Error::AlgorithmParametersInvalid { .. },
            ) => PrivateKeyValidationError::InvalidEncryption,
            _ => PrivateKeyValidationError::Decryption,
        })?
    } else {
        document
    };

    if let Ok(info) = PrivateKeyInfoRef::from_der(document.as_bytes()) {
        let key = KeyPair::from_pkcs8(document.as_bytes()).map_err(rsa_key_error)?;
        return Ok((Zeroizing::new(info.private_key.as_bytes().to_vec()), key));
    }

    let key = KeyPair::from_der(document.as_bytes()).map_err(rsa_key_error)?;
    Ok((document.to_bytes(), key))
}

/// Checks that a PEM private key can be loaded for Snowflake key-pair
/// authentication.
///
/// Supports plain PKCS#1 and PKCS#8 keys and passphrase-encrypted PKCS#8 keys.
/// The validator bounds the PEM size and key derivation work before decryption.
/// Key loading runs synchronously.
pub fn validate_private_key(
    private_key: &SecretString,
    passphrase: Option<&SecretString>,
) -> Result<(), PrivateKeyValidationError> {
    load_private_key(private_key, passphrase, KeyUse::Validation).map(drop)
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use pkcs8::{
        LineEnding,
        der::asn1::OctetStringRef,
        pkcs5::{
            pbes1,
            pbes2::{Parameters, Pbkdf2Params, ScryptParams},
        },
    };

    use super::*;

    /// Generate disposable PKCS#8 keys, including sizes rejected by AWS-LC.
    fn generate_key(algorithm: &str, parameter: &str) -> SecretDocument {
        let output = Command::new("openssl")
            .args(["genpkey", "-algorithm", algorithm, "-pkeyopt", parameter])
            .output()
            .expect("OpenSSL is required to generate test keys");
        assert!(output.status.success(), "OpenSSL key generation failed");
        let encoded = Zeroizing::new(output.stdout);
        SecretDocument::from_pem(str::from_utf8(&encoded).unwrap()).unwrap().1
    }

    fn pem(document: &SecretDocument, label: &'static str) -> SecretString {
        document.to_pem(label, LineEnding::LF).unwrap().as_str().into()
    }

    /// Check the same RSA key in every supported envelope, including its
    /// passphrase handling.
    fn check_envelopes(document: &SecretDocument, expected: Result<(), PrivateKeyValidationError>) {
        let info = PrivateKeyInfoRef::from_der(document.as_bytes()).unwrap();
        let pkcs1 = SecretDocument::try_from(info.private_key.as_bytes()).unwrap();
        let params =
            Parameters::generate_pbkdf2_sha256_aes256cbc(100, b"test salt", [0; 16]).unwrap();
        let passphrase = SecretString::from("test-passphrase");
        let encrypted = info.encrypt_with_params(params, passphrase.expose_secret()).unwrap();
        let encrypted_pem = pem(&encrypted, "ENCRYPTED PRIVATE KEY");

        assert_eq!(validate_private_key(&pem(document, "PRIVATE KEY"), None), expected);
        assert_eq!(validate_private_key(&pem(&pkcs1, "RSA PRIVATE KEY"), None), expected);
        assert_eq!(validate_private_key(&encrypted_pem, Some(&passphrase)), expected);
        assert!(validate_private_key(&encrypted_pem, None).is_err());
        assert_eq!(
            validate_private_key(&encrypted_pem, Some(&SecretString::from("wrong-passphrase"))),
            Err(PrivateKeyValidationError::Decryption),
        );
    }

    #[test]
    fn rejects_plain_key_with_passphrase() {
        let document = generate_key("RSA", "rsa_keygen_bits:2048");
        let info = PrivateKeyInfoRef::from_der(document.as_bytes()).unwrap();
        let pkcs1 = SecretDocument::try_from(info.private_key.as_bytes()).unwrap();
        let passphrase = SecretString::from("test-passphrase");

        for key in [pem(&document, "PRIVATE KEY"), pem(&pkcs1, "RSA PRIVATE KEY")] {
            assert_eq!(
                validate_private_key(&key, Some(&passphrase)),
                Err(PrivateKeyValidationError::UnexpectedPassphrase)
            );
        }
    }

    #[test]
    fn rejects_oversized_pem_before_parsing() {
        let key = SecretString::from(" ".repeat(MAX_KEY_PEM_BYTES + 1));
        assert_eq!(
            validate_private_key(&key, None),
            Err(PrivateKeyValidationError::ValidationLimit)
        );
    }

    #[test]
    fn rejects_envelope_over_budget_before_decryption() {
        let params = Parameters::generate_pbkdf2_sha256_aes256cbc(
            MAX_PBKDF2_ITERATIONS + 1,
            b"test salt",
            [0; 16],
        )
        .unwrap();
        let envelope = EncryptedPrivateKeyInfoRef {
            encryption_algorithm: params.into(),
            encrypted_data: OctetStringRef::new(b"placeholder data").unwrap(),
        };
        let document = SecretDocument::encode_msg(&envelope).unwrap();
        let key = pem(&document, "ENCRYPTED PRIVATE KEY");
        assert_eq!(
            validate_private_key(&key, Some(&SecretString::from("test"))),
            Err(PrivateKeyValidationError::ValidationLimit)
        );
    }

    #[test]
    fn rejects_unsupported_encryption_separately_from_wrong_passphrase() {
        let algorithm = pbes1::Algorithm {
            encryption: pbes1::EncryptionScheme::PbeWithSha1AndDesCbc,
            parameters: pbes1::Parameters { salt: [0; 8], iteration_count: 100 },
        };
        let envelope = EncryptedPrivateKeyInfoRef {
            encryption_algorithm: EncryptionScheme::Pbes1(algorithm),
            encrypted_data: OctetStringRef::new(b"placeholder data").unwrap(),
        };
        let document = SecretDocument::encode_msg(&envelope).unwrap();
        let key = pem(&document, "ENCRYPTED PRIVATE KEY");
        assert_eq!(
            validate_private_key(&key, Some(&SecretString::from("test"))),
            Err(PrivateKeyValidationError::InvalidEncryption)
        );
    }

    #[cfg(feature = "snowflake")]
    #[tokio::test]
    async fn connectivity_rejects_oversized_pem_before_authentication() {
        use crate::snowflake::{Client, Config, Error};

        let config = Config::new("example", "user", "database", "schema")
            .unwrap()
            .with_private_key(" ".repeat(MAX_KEY_PEM_BYTES + 1), None);
        let result = Client::validate_connectivity(config).await;
        assert!(
            matches!(result, Err(Error::Auth(message)) if message == PrivateKeyValidationError::ValidationLimit.message())
        );
    }

    #[test]
    fn pbkdf2_iteration_budget() {
        let mut params = Pbkdf2Params::hmac_sha256(MAX_PBKDF2_ITERATIONS, b"test salt").unwrap();
        assert!(kdf_within_budget(&Kdf::Pbkdf2(params)));
        params.iteration_count += 1;
        assert!(!kdf_within_budget(&Kdf::Pbkdf2(params)));
        params.iteration_count = 0;
        assert!(!kdf_within_budget(&Kdf::Pbkdf2(params)));
    }

    #[test]
    fn scrypt_memory_and_work_budgets() {
        let params = ScryptParams {
            salt: b"test salt".as_slice().try_into().unwrap(),
            cost_parameter: 1 << 14,
            block_size: 8,
            parallelization: 1,
            key_length: None,
        };
        assert!(kdf_within_budget(&Kdf::Scrypt(params)));
        assert!(!kdf_within_budget(&Kdf::Scrypt(ScryptParams { block_size: 16, ..params })));
        assert!(!kdf_within_budget(&Kdf::Scrypt(ScryptParams { parallelization: 2, ..params })));
        assert!(!kdf_within_budget(&Kdf::Scrypt(ScryptParams { cost_parameter: 0, ..params })));
    }

    #[test]
    fn accepts_2048_bit_rsa_keys() {
        let document = generate_key("RSA", "rsa_keygen_bits:2048");
        check_envelopes(&document, Ok(()));
    }

    #[test]
    fn rejects_1024_bit_rsa_keys() {
        let document = generate_key("RSA", "rsa_keygen_bits:1024");
        check_envelopes(&document, Err(PrivateKeyValidationError::TooSmall));
    }

    #[test]
    fn rejects_non_rsa_private_keys() {
        let document = generate_key("EC", "ec_paramgen_curve:prime256v1");
        let key = pem(&document, "PRIVATE KEY");
        assert_eq!(validate_private_key(&key, None), Err(PrivateKeyValidationError::InvalidKey));
    }

    #[test]
    fn rejects_malformed_pem_without_echoing_input() {
        let error =
            validate_private_key(&SecretString::from("malformed-test-input"), None).unwrap_err();
        assert_eq!(error, PrivateKeyValidationError::InvalidKey);
        assert!(!error.to_string().contains("malformed-test-input"));
    }
}
