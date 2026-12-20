use std::fmt;

use thiserror::Error;

/// Environment variable name containing the environment identifier.
const APP_ENVIRONMENT_ENV_NAME: &str = "APP_ENVIRONMENT";

/// Production environment identifier.
const PROD_ENV_NAME: &str = "prod";

/// Staging environment identifier.
const STAGING_ENV_NAME: &str = "staging";

/// Development environment identifier.
const DEV_ENV_NAME: &str = "dev";

/// An unsupported runtime environment was supplied.
#[derive(Debug, Error)]
#[error(
    "Unsupported environment. Expected `{PROD_ENV_NAME}`, `{STAGING_ENV_NAME}`, or \
     `{DEV_ENV_NAME}`."
)]
pub struct EnvironmentError;

/// Runtime environment for the application.
///
/// Used to distinguish between development, staging, and production modes for
/// configuration loading and feature toggles.
#[derive(Debug, Clone, Copy)]
pub enum Environment {
    /// Production environment.
    Prod,
    /// Staging environment.
    Staging,
    /// Development environment.
    Dev,
}

impl Environment {
    /// Loads the environment from the `APP_ENVIRONMENT` environment variable.
    ///
    /// Defaults to [`Environment::Prod`] if the variable is not set.
    /// Non-Unicode values also default to production.
    ///
    /// # Errors
    ///
    /// Returns [`EnvironmentError`] for unsupported environment names.
    pub fn load() -> Result<Environment, EnvironmentError> {
        std::env::var(APP_ENVIRONMENT_ENV_NAME).unwrap_or_else(|_| PROD_ENV_NAME.into()).try_into()
    }

    /// Sets the `APP_ENVIRONMENT` environment variable to this environment's
    /// value.
    ///
    /// Prefer configuring child processes with [`std::process::Command::env`].
    ///
    /// # Safety
    ///
    /// The caller must uphold the safety requirements of [`std::env::set_var`].
    /// On non-Windows platforms, no other thread may concurrently read or write
    /// the process environment outside [`mod@std::env`], including through
    /// library calls. In practice, only call this before starting any other
    /// threads.
    pub unsafe fn set(&self) {
        // SAFETY: The caller guarantees the environment access requirements.
        unsafe { std::env::set_var(APP_ENVIRONMENT_ENV_NAME, self.to_string()) }
    }

    /// Returns whether this is a production-like environment.
    ///
    /// Returns `true` for both [`Environment::Prod`] and
    /// [`Environment::Staging`].
    pub fn is_prod(&self) -> bool {
        matches!(self, Self::Prod | Self::Staging)
    }

    /// Returns the Supabase domain for the given environment.
    ///
    /// We can assume that this URL is stable and thus encoding it in code is
    /// enough.
    #[cfg(feature = "supabase")]
    pub fn get_supabase_domain(&self) -> &'static str {
        match self {
            Environment::Prod => "supabase.co",
            Environment::Staging | Environment::Dev => "supabase.red",
        }
    }
}

impl fmt::Display for Environment {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Environment::Prod => write!(f, "{PROD_ENV_NAME}"),
            Environment::Staging => write!(f, "{STAGING_ENV_NAME}"),
            Environment::Dev => write!(f, "{DEV_ENV_NAME}"),
        }
    }
}

impl TryFrom<String> for Environment {
    type Error = EnvironmentError;

    /// Creates an [`Environment`] from a string, case-insensitively.
    ///
    /// Accepts "dev", "staging", or "prod". Returns an error for unsupported
    /// values.
    fn try_from(s: String) -> Result<Self, Self::Error> {
        match s.to_lowercase().as_str() {
            PROD_ENV_NAME => Ok(Self::Prod),
            STAGING_ENV_NAME => Ok(Self::Staging),
            DEV_ENV_NAME => Ok(Self::Dev),
            _ => Err(EnvironmentError),
        }
    }
}

#[cfg(test)]
mod tests {
    //! Tests case-insensitive environment parsing and invalid names.

    use super::{Environment, EnvironmentError};

    #[test]
    fn parses_environment_names_case_insensitively() {
        assert!(matches!(Environment::try_from(String::from("PrOd")), Ok(Environment::Prod)));
        assert!(matches!(Environment::try_from(String::from("STAGING")), Ok(Environment::Staging)));
        assert!(matches!(Environment::try_from(String::from("dev")), Ok(Environment::Dev)));
    }

    #[test]
    fn rejects_unsupported_names_without_echoing_input() {
        for name in [" dev ", "placeholder-secret"] {
            let error: EnvironmentError = Environment::try_from(name.to_owned()).unwrap_err();
            assert!(!error.to_string().contains(name));
        }
    }
}
