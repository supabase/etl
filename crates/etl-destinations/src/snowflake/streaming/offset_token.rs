use std::{fmt, str::FromStr};

use etl::schema::PgLsn;

use crate::snowflake::{Error, Result};

/// An offset token encoding a WAL position as a hex string.
///
/// Format: `{commit_lsn:016x}/{tx_ordinal:016x}`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OffsetToken(String);

impl OffsetToken {
    /// The zero offset token, used for initial copy rows before any WAL
    /// position.
    pub fn zero() -> Self {
        Self("0000000000000000/0000000000000000".into())
    }

    /// Encode a WAL position as an offset token.
    pub fn new(commit_lsn: PgLsn, tx_ordinal: u64) -> Self {
        Self(format!("{:016x}/{:016x}", u64::from(commit_lsn), tx_ordinal))
    }

    /// Decode the token back to `(commit_lsn, tx_ordinal)`.
    pub fn decode(&self) -> Result<(PgLsn, u64)> {
        let token = self.0.as_str();
        let (lsn_hex, ord_hex) = token
            .split_once('/')
            .ok_or_else(|| Error::Channel(format!("invalid offset token format: {token}")))?;

        let lsn = u64::from_str_radix(lsn_hex, 16)
            .map_err(|e| Error::Channel(format!("invalid LSN hex in offset token: {e}")))?;

        let ord = u64::from_str_radix(ord_hex, 16)
            .map_err(|e| Error::Channel(format!("invalid ordinal hex in offset token: {e}")))?;

        Ok((PgLsn::from(lsn), ord))
    }
}

/// Written out so [`Clone::clone_from`] reuses the existing buffer, which a
/// derived implementation would replace with a new allocation.
impl Clone for OffsetToken {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }

    fn clone_from(&mut self, source: &Self) {
        self.0.clone_from(&source.0);
    }
}

impl Default for OffsetToken {
    fn default() -> Self {
        Self::zero()
    }
}

impl fmt::Display for OffsetToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for OffsetToken {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for OffsetToken {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        if !is_canonical_offset_token(s) {
            return Err(Error::Channel(format!("invalid offset token format: {s}")));
        }

        // The width and digit checks guarantee both components fit in a u64.
        Ok(Self(s.to_owned()))
    }
}

/// Returns whether `s` is exactly what [`OffsetToken::new`] renders.
///
/// Uppercase hex is rejected because tokens compare as strings and `A`-`F`
/// sort below `a`-`f`, which would break WAL order.
fn is_canonical_offset_token(s: &str) -> bool {
    let Some((lsn_hex, ordinal_hex)) = s.split_once('/') else {
        return false;
    };
    let is_lower_hex = |byte: u8| matches!(byte, b'0'..=b'9' | b'a'..=b'f');

    lsn_hex.len() == 16
        && ordinal_hex.len() == 16
        && lsn_hex.bytes().all(is_lower_hex)
        && ordinal_hex.bytes().all(is_lower_hex)
}

#[cfg(test)]
#[path = "offset_token_test.rs"]
mod tests;
