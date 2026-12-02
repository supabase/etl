use super::*;

#[test]
fn publication_name_contains_pipeline_id() {
    assert_eq!(etl_publication_name(42), "supabase_etl_publication_42");
    assert!(etl_publication_name(i64::MAX).len() <= 63);
}
