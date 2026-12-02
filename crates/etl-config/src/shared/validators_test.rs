use super::*;

#[test]
fn snowflake_account_id() {
    let at_limit = format!("{}-{}", "a".repeat(31), "b".repeat(31));
    assert_eq!(at_limit.len(), 63);
    let over_limit = format!("{}-{}", "a".repeat(31), "b".repeat(32));
    assert_eq!(over_limit.len(), 64);

    let cases: &[(&str, bool)] = &[
        // Valid org-account identifiers.
        ("myorg-myaccount", true),
        ("ORGNAME-ACCOUNTNAME", true),
        ("org123-my_test_account", true),
        ("a-b", true),
        ("Acme-test_aws_us_east_2", true),
        (&at_limit, true),
        // Empty.
        ("", false),
        // SSRF injection payloads.
        ("127.0.0.1:8443/x", false),
        ("attacker.example/foo", false),
        ("169.254.169.254#", false),
        ("evil@host", false),
        ("https://evil.com", false),
        ("host?x=1", false),
        ("a b", false),
        ("abc%2f", false),
        // Valid legacy single-part locators.
        ("xy12345", true),
        ("abc123", true),
        // Legacy locator must start with a letter.
        ("123abc", false),
        // Underscores not allowed in locators.
        ("xy_12345", false),
        // Dotted locators rejected: URL host and JWT claim need different values.
        ("xy12345.us-east-2.aws", false),
        ("xy12345.us-east-1.aws", false),
        // Locator with injection characters.
        ("xy12345/us", false),
        ("xy12345:443", false),
        ("xy12345#", false),
        // Org must start with a letter.
        ("1org-account", false),
        // Account must start with a letter.
        ("org-1account", false),
        // Account must not end with underscore.
        ("org-account_", false),
        // Underscore not allowed in org name.
        ("my_org-acct", false),
        // Dots not allowed.
        ("org-acct.test", false),
        // Empty org or account.
        ("-account", false),
        ("org-", false),
        // Exceeds 63-character limit.
        (&over_limit, false),
    ];

    for (id, expected) in cases {
        let result = validate_snowflake_account_id(id);
        assert_eq!(result.is_ok(), *expected, "account_id {id:?}");
    }
}

#[test]
fn supabase_project_ref() {
    let cases: &[(&str, bool)] = &[
        // Valid project refs.
        ("abcdefghijklmnopqrst", true),
        ("a1b2c3d4e5f6g7h8i9j0", true),
        ("00000000000000000000", true),
        // Empty.
        ("", false),
        // Wrong length.
        ("tooshort", false),
        ("abcdefghijklmnopqrstu", false), // 21 chars
        // Disallowed characters.
        ("ABCDEFGHIJKLMNOPQRST", false), // uppercase
        ("abcdefghij_lmnopqrst", false), // underscore
        ("abcdefghij.lmnopqrst", false), // dot
        // SSRF injection payloads.
        ("attacker.example/foo", false),
        ("169.254.169.254#", false),
        ("127.0.0.1:8443/x123x", false),
    ];

    for (input, expected) in cases {
        let result = validate_supabase_project_ref(input);
        assert_eq!(result.is_ok(), *expected, "project_ref {input:?}");
    }
}
