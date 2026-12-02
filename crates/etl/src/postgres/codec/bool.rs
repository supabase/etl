use crate::{
    bail,
    error::{ErrorKind, EtlResult},
};

/// Parses a Postgres boolean value from its text format representation.
///
/// Postgres represents boolean values in text format as single characters:
/// - `"t"` → `true` (exactly one lowercase 't')
/// - `"f"` → `false` (exactly one lowercase 'f')
pub(crate) fn parse_bool(s: &str) -> EtlResult<bool> {
    if s == "t" {
        Ok(true)
    } else if s == "f" {
        Ok(false)
    } else {
        bail!(ErrorKind::InvalidData, "Invalid boolean value", "Boolean value must be 't' or 'f'");
    }
}

#[cfg(test)]
#[path = "bool_test.rs"]
mod tests;
