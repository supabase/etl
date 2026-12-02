use super::{QualifiedTable, make_payload, parse_size};

#[test]
fn parses_decimal_and_binary_sizes() {
    assert_eq!(parse_size("450gb").unwrap(), 450_000_000_000);
    assert_eq!(parse_size("1GiB").unwrap(), 1_073_741_824);
}

#[test]
fn qualifies_table_names() {
    let table = QualifiedTable::new("public", "load_test").unwrap();
    assert_eq!(table.display(), "public.load_test");
    assert_eq!(table.quoted(), "public.load_test");
}

#[test]
fn payload_uses_csv_safe_ascii() {
    let payload = make_payload(1024, 42);
    assert_eq!(payload.len(), 1024);
    assert!(!payload.contains(','));
    assert!(!payload.contains('"'));
    assert!(!payload.contains('\n'));
}
