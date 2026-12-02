use super::*;

#[test]
fn only_api_urls_receive_credentials() {
    assert!(is_github_api_url("https://api.github.com/repos/supabase/etl/actions/artifacts/1/zip"));
    for url in [
        "https://api.github.com.example.org/repos/x",
        "https://api.github.com@example.org/repos/x",
        "https://user@api.github.com/repos/x",
        "http://api.github.com/repos/x",
        "https://api.github.com:8443/repos/x",
        "https://example.org/https://api.github.com/",
        "",
        "not a url",
    ] {
        assert!(!is_github_api_url(url), "{url}");
    }
}

#[test]
fn next_link_is_read_from_the_link_header() {
    assert_eq!(
        parse_next_link(
            "<https://api.github.com/repositories/1/dependabot/alerts?per_page=2&after=Y3Vy>; \
             rel=\"next\""
        ),
        Some("https://api.github.com/repositories/1/dependabot/alerts?per_page=2&after=Y3Vy")
    );
    assert_eq!(
        parse_next_link(
            "<https://api.github.com/x?page=1>; rel=\"prev\", <https://api.github.com/x?page=3>; \
                 rel=\"next\", <https://api.github.com/x?page=9>; rel=\"last\""
        ),
        Some("https://api.github.com/x?page=3")
    );
    for link in ["", "<https://api.github.com/x?page=1>; rel=\"prev\"", "garbage; rel=\"next\""] {
        assert_eq!(parse_next_link(link), None, "{link}");
    }
}
