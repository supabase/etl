//! Validators for destination identifiers that are interpolated into URLs.

use super::ValidationError;

const SNOWFLAKE_ACCOUNT_ID_MAX_LEN: usize = 63;
const SUPABASE_PROJECT_REF_LEN: usize = 20;

/// Validates a Snowflake account identifier.
///
/// Accepts two forms:
/// - Org-account: `ORGNAME-ACCOUNTNAME` (preferred).
/// - Legacy single-part locator: `xy12345` (ASCII alphanumeric, starts with a
///   letter).
///
/// See <https://docs.snowflake.com/en/user-guide/admin-account-identifier> for details.
pub fn validate_snowflake_account_id(account_id: &str) -> Result<(), ValidationError> {
    let invalid = || ValidationError::InvalidFieldValue {
        field: "account_id".to_owned(),
        constraint: "must be a valid Snowflake account identifier: either orgname-accountname \
                     (e.g. MYORG-MYACCOUNT) or a single-part account locator (e.g. xy12345); max \
                     63 characters"
            .to_owned(),
    };

    if account_id.is_empty() || account_id.len() > SNOWFLAKE_ACCOUNT_ID_MAX_LEN {
        return Err(invalid());
    }

    if let Some((org, account)) = account_id.split_once('-') {
        if org.is_empty()
            || !org.starts_with(|c: char| c.is_ascii_alphabetic())
            || !org.chars().all(|c| c.is_ascii_alphanumeric())
        {
            return Err(invalid());
        }

        if account.is_empty()
            || !account.starts_with(|c: char| c.is_ascii_alphabetic())
            || !account.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            || account.ends_with('_')
        {
            return Err(invalid());
        }
    } else if !account_id.starts_with(|c: char| c.is_ascii_alphabetic())
        || !account_id.chars().all(|c| c.is_ascii_alphanumeric())
    {
        return Err(invalid());
    }

    Ok(())
}

/// Validates a Supabase project reference.
///
/// A project ref is exactly 20 lowercase ASCII alphanumeric characters forming
/// a single label (no dots).
pub fn validate_supabase_project_ref(project_ref: &str) -> Result<(), ValidationError> {
    let is_valid = project_ref.len() == SUPABASE_PROJECT_REF_LEN
        && project_ref.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit());

    if is_valid {
        Ok(())
    } else {
        Err(ValidationError::InvalidFieldValue {
            field: "project_ref".to_owned(),
            constraint: "must be exactly 20 lowercase alphanumeric characters".to_owned(),
        })
    }
}

#[cfg(test)]
#[path = "validators_test.rs"]
mod tests;
