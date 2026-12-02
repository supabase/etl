use crate::fuzzing::check_pgoutput_relation_materialization;

#[test]
fn relation_fuzz_oracle_handles_type_modifier_mismatch() {
    // 1 column: name=0 ("a"), type=0 (INT4), attnum_step=1 (attnum=1),
    // typmod=5 (stored=4 != relation=-1), flags=0; relreplident=0 ("d");
    // relation: replident=0, count=1, name=0 ("a"), type=0 (INT4), flags=0.
    check_pgoutput_relation_materialization(&[0, 0, 0, 1, 5, 0, 0, 0, 1, 0, 0, 0]);
}

#[test]
fn relation_fuzz_generator_keeps_first_column_attnum_positive() {
    check_pgoutput_relation_materialization(&[0, 0, 0, 0, 0, 4, 2]);
}
