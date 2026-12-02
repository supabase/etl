use super::*;

#[test]
fn worker_names_include_their_identity() {
    let base = "supabase_etl_replicator_replication";

    assert_eq!(apply_worker_application_name(base, 42), format!("{base}:apply:42"));
    assert_eq!(
        table_sync_worker_application_name(base, 42, TableId::new(16384)),
        format!("{base}:table_sync:42:16384")
    );
}

#[test]
fn name_fits_without_clamping_up_to_15_combined_id_digits() {
    // --- GIVEN: the longest in-repo base with pipeline id and table oid
    // summing to 15 digits, the documented no-clamp bound ---
    let base = "supabase_etl_replicator_replication";
    let name = table_sync_worker_application_name(base, 99_999, TableId::new(u32::MAX));

    // --- THEN: the name fits the Postgres limit with the base intact ---
    assert!(name.len() <= MAX_APPLICATION_NAME_LENGTH);
    assert!(name.starts_with(base));
}

#[test]
fn name_beyond_no_clamp_bound_keeps_suffix_and_prefix_filterable_base() {
    // --- GIVEN: the longest in-repo base with ids one digit past the
    // no-clamp bound ---
    let base = "supabase_etl_replicator_replication";
    let name = table_sync_worker_application_name(base, 999_999, TableId::new(u32::MAX));

    // --- THEN: the base clamps but the suffix and the etl prefix survive
    // ---
    assert_eq!(name.len(), MAX_APPLICATION_NAME_LENGTH);
    assert!(name.ends_with(&format!(":table_sync:999999:{}", u32::MAX)));
    assert!(name.starts_with("supabase_etl_"));
}

#[test]
fn overlong_base_is_clamped_with_suffix_preserved() {
    // --- GIVEN: a base longer than the Postgres limit allows ---
    let base = "x".repeat(80);
    let name = table_sync_worker_application_name(&base, u64::MAX, TableId::new(u32::MAX));

    // --- THEN: the name fits and the full worker suffix survives ---
    assert_eq!(name.len(), MAX_APPLICATION_NAME_LENGTH);
    assert!(name.ends_with(&format!(":table_sync:{}:{}", u64::MAX, u32::MAX)));
}

#[test]
fn clamping_respects_multibyte_char_boundaries() {
    // --- GIVEN: an overlong base of multibyte characters ---
    let base = "é".repeat(60);
    let name = apply_worker_application_name(&base, u64::MAX);

    // --- THEN: clamping does not split a character and the suffix survives
    // ---
    assert!(name.len() <= MAX_APPLICATION_NAME_LENGTH);
    assert!(name.ends_with(&format!(":apply:{}", u64::MAX)));
}
