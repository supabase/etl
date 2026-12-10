use std::{error::Error, fmt};

use aws_lc_rs::{error::KeyRejected, rsa::KeyPair};
use pkcs8::{EncryptedPrivateKeyInfoRef, PrivateKeyInfoRef, SecretDocument, der::Decode as _};
use secrecy::{ExposeSecret as _, SecretString, zeroize::Zeroizing};

/// The supplied Snowflake credentials cannot be loaded as an RSA private key.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PrivateKeyValidationError {
    /// The RSA modulus is smaller than Snowflake's minimum.
    TooSmall,
    /// The supplied passphrase and encrypted PKCS#8 key could not be used
    /// together.
    Decryption,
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

/// Loads the RSA signing key and the PKCS#1 DER required by the JWT encoder.
pub(super) fn load_private_key(
    private_key: &SecretString,
    passphrase: Option<&SecretString>,
) -> Result<(Zeroizing<Vec<u8>>, KeyPair), PrivateKeyValidationError> {
    let (_, document) = SecretDocument::from_pem(private_key.expose_secret())
        .map_err(|_| PrivateKeyValidationError::InvalidKey)?;
    let document = if let Some(passphrase) = passphrase {
        let encrypted_key = EncryptedPrivateKeyInfoRef::try_from(document.as_bytes())
            .map_err(|_| PrivateKeyValidationError::Decryption)?;
        encrypted_key
            .decrypt(passphrase.expose_secret())
            .map_err(|_| PrivateKeyValidationError::Decryption)?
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
/// Key loading and password-based decryption run synchronously. Callers
/// accepting untrusted encrypted keys should bound decryption parameters before
/// calling.
pub fn validate_private_key(
    private_key: &SecretString,
    passphrase: Option<&SecretString>,
) -> Result<(), PrivateKeyValidationError> {
    load_private_key(private_key, passphrase).map(drop)
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use pkcs8::{LineEnding, pkcs5::pbes2::Parameters};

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
