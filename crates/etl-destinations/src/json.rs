//! BigQuery protobuf bytes and ClickHouse RowBinary strings both prefix
//! the payload with its unsigned base-128 byte length.

use etl::{data::Json, error::EtlResult};

/// Number of seven-bit groups in an unsigned length, including zero.
fn prefix_width(len: usize) -> usize {
    (usize::BITS - (len | 1).leading_zeros()).div_ceil(7) as usize
}

/// Appends a length-prefixed document directly to the row. The heap size
/// predicts only the width of the prefix. Always encode the actual byte
/// count, moving the payload only if it crossed a power of 128.
pub(crate) fn write_prefixed_json(value: &Json, row: &mut Vec<u8>) -> EtlResult<()> {
    let start = row.len();
    let payload = start + prefix_width(value.heap_bytes());
    row.resize(payload, 0);
    value.write_compact(row)?;

    let len = row.len() - payload;
    let offset = start + prefix_width(len);
    if offset != payload {
        let end = row.len();
        if offset > payload {
            row.resize(offset + len, 0);
        }
        row.copy_within(payload..end, offset);
        row.truncate(offset + len);
    }

    let mut remaining = len;
    for byte in &mut row[start..offset] {
        *byte = (remaining & 0x7f) as u8;
        remaining >>= 7;
        if remaining != 0 {
            *byte |= 0x80;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_use_encoded_length_even_when_the_estimate_crosses_a_boundary() {
        for (size, prefix) in
            [(127, &[127][..]), (128, &[128, 1]), (16383, &[255, 127]), (16384, &[128, 128, 1])]
        {
            let input = format!(r#""{}""#, "x".repeat(size - 2));
            let mut row = vec![42];
            write_prefixed_json(&input.parse().unwrap(), &mut row).unwrap();

            assert_eq!(row, [&[42], prefix, input.as_bytes()].concat());
        }

        // Inline integers take more space in nodes than in the encoded array.
        let input = format!("[{}]", ["0"; 32].join(","));
        let mut row = vec![42];
        write_prefixed_json(&input.parse().unwrap(), &mut row).unwrap();

        assert_eq!(row, [&[42, 65][..], input.as_bytes()].concat());
    }
}
