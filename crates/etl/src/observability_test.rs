use crate::observability::ddl_command_tag_label;

/// Preserves supported labels and bounds unexpected tag values.
#[test]
fn ddl_command_tag_labels_are_bounded() {
    assert_eq!(ddl_command_tag_label("ALTER TABLE"), "ALTER TABLE");
    assert_eq!(ddl_command_tag_label("ALTER PUBLICATION"), "ALTER PUBLICATION");

    for command_tag in [
        "",
        "alter table",
        "ALTER TABLE ",
        "ALTER PUBLICATION extra",
        "CREATE TABLE",
        "ALTER TABLE\0",
        "変更",
        &"x".repeat(4096),
    ] {
        assert_eq!(ddl_command_tag_label(command_tag), "unknown");
    }
}
