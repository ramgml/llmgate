//! Adversarial config validation tests for provider headers, URLs and limits.

use std::path::Path;

use llmgate::config::Config;

fn provider_fields(base_url: &str, extra: &str) -> String {
    format!("    base_url: \"{base_url}\"\n    auth: none\n{extra}")
}

fn config_with_fields(fields: &str) -> String {
    format!(
        r#"
version: 1
providers:
  - id: p
{fields}
routes:
  - id: r
    match: "m"
    provider: p
    upstream_model: "m"
tokens:
  - id: t
    token: "token-0123456789abcdef"
    allowed_routes: ["r"]
"#
    )
}

fn parse_err(yaml: &str) -> String {
    match Config::parse_with_env(yaml, |_| None) {
        Ok(_) => panic!("config unexpectedly accepted:\n{yaml}"),
        Err(err) => format!("{err:#}"),
    }
}

fn parse_ok(yaml: &str) -> Config {
    Config::parse_with_env(yaml, |_| None).expect("config should validate")
}

#[test]
fn forbidden_provider_headers_are_rejected_case_insensitively() {
    let names = [
        "authorization",
        "Authorization",
        "x-api-key",
        "cookie",
        "Set-Cookie",
        "HOST",
        "content-length",
        "Content-Type",
        "transfer-encoding",
        "connection",
        "keep-alive",
        "proxy-authorization",
        "proxy-connection",
        "proxy-custom-header",
        "te",
        "trailer",
        "upgrade",
        "forwarded",
        "via",
        "x-forwarded-for",
        "x-forwarded-host",
        "x-forwarded-proto",
    ];
    for name in names {
        let extra = format!("    headers:\n      \"{name}\": \"value\"\n");
        let yaml = config_with_fields(&provider_fields("http://127.0.0.1:1/v1", &extra));
        let err = parse_err(&yaml);
        assert!(
            err.contains("reserved/forbidden"),
            "header {name} rejected with unexpected message: {err}"
        );
    }
}

#[test]
fn identifying_provider_header_names_and_values_are_rejected() {
    let names = [
        "x-llmgate-trace",
        "x-litellm-id",
        "x-llmproxy-debug",
        "x-llm-proxy-debug",
    ];
    for name in names {
        let extra = format!("    headers:\n      \"{name}\": \"value\"\n");
        let yaml = config_with_fields(&provider_fields("http://127.0.0.1:1/v1", &extra));
        let err = parse_err(&yaml);
        assert!(
            err.contains("identify the gateway/proxy"),
            "header {name} rejected with unexpected message: {err}"
        );
    }

    let values = ["llmgate", "built by LiteLLM", "llmproxy/1.0", "LLM-PROXY"];
    for value in values {
        let extra = format!("    headers:\n      \"x-custom\": \"{value}\"\n");
        let yaml = config_with_fields(&provider_fields("http://127.0.0.1:1/v1", &extra));
        let err = parse_err(&yaml);
        assert!(
            err.contains("identify the gateway/proxy"),
            "header value {value} rejected with unexpected message: {err}"
        );
    }
}

#[test]
fn invalid_provider_header_names_and_values_are_rejected() {
    let bad_names = ["bad name", "x-bad:name", "x-\nheader", ""];
    for name in bad_names {
        let escaped = name.replace('\n', "\\n");
        let extra = format!("    headers:\n      \"{escaped}\": \"value\"\n");
        let yaml = config_with_fields(&provider_fields("http://127.0.0.1:1/v1", &extra));
        let err = parse_err(&yaml);
        assert!(
            err.contains("invalid header name"),
            "header name {name:?} rejected with unexpected message: {err}"
        );
    }

    // YAML double-quoted escapes produce actual CR/LF in the header value.
    let bad_values = [r"line1\nline2", r"bad\rvalue"];
    for value in bad_values {
        let extra = format!("    headers:\n      \"x-custom\": \"{value}\"\n");
        let yaml = config_with_fields(&provider_fields("http://127.0.0.1:1/v1", &extra));
        let err = parse_err(&yaml);
        assert!(
            err.contains("invalid value for header"),
            "header value {value:?} rejected with unexpected message: {err}"
        );
    }
}

#[test]
fn x_opencode_session_and_requires_session_rules() {
    let valid_extra = "    requires_session: true\n    headers:\n      \"x-opencode-session\": \"{session_id}\"\n      \"User-Agent\": \"opencode/2.5.1\"\n";
    let cfg = parse_ok(&config_with_fields(&provider_fields(
        "http://127.0.0.1:1/v1",
        valid_extra,
    )));
    assert!(cfg.providers[0].requires_session);

    // Case-insensitive header name still accepted when value is exact.
    let extra = "    requires_session: true\n    headers:\n      \"X-OpenCode-Session\": \"{session_id}\"\n";
    parse_ok(&config_with_fields(&provider_fields(
        "http://127.0.0.1:1/v1",
        extra,
    )));

    // requires_session=true without the session header is rejected.
    let extra =
        "    requires_session: true\n    headers:\n      \"User-Agent\": \"opencode/2.5.1\"\n";
    let err = parse_err(&config_with_fields(&provider_fields(
        "http://127.0.0.1:1/v1",
        extra,
    )));
    assert!(err.contains("requires_session"), "error: {err}");

    // requires_session absent/false without header is accepted.
    parse_ok(&config_with_fields(&provider_fields(
        "http://127.0.0.1:1/v1",
        "    requires_session: false\n",
    )));

    // Any value other than exactly `{session_id}` is rejected.
    let bad_values = [
        "ses_fixed",
        "{token_id}",
        "{session_id}-suffix",
        "{{session_id}}",
        "",
    ];
    for value in bad_values {
        let extra = format!(
            "    requires_session: true\n    headers:\n      \"x-opencode-session\": \"{value}\"\n"
        );
        let yaml = config_with_fields(&provider_fields("http://127.0.0.1:1/v1", &extra));
        let err = parse_err(&yaml);
        assert!(
            err.contains("x-opencode-session"),
            "session value {value:?} rejected with unexpected message: {err}"
        );
    }
}

#[test]
fn base_url_rejects_userinfo_query_fragment_and_dotdot() {
    for good in [
        "http://127.0.0.1:1/v1",
        "https://example.com/api/v1/",
        "http://localhost:8080",
    ] {
        parse_ok(&config_with_fields(&provider_fields(good, "")));
    }

    for bad in [
        "http://user:pass@127.0.0.1:1/v1",
        "http://user@127.0.0.1:1/v1",
        "http://127.0.0.1:1/v1?token=secret",
        "http://127.0.0.1:1/v1#fragment",
        "http://127.0.0.1:1/v1/../v2",
        "http://127.0.0.1:1/v1/..",
        "http://127.0.0.1:1/../v2",
        "ftp://127.0.0.1:1/v1",
    ] {
        let yaml = config_with_fields(&provider_fields(bad, ""));
        let err = parse_err(&yaml);
        assert!(!err.is_empty(), "base_url {bad} should be rejected");
    }
}

fn config_with_limits(limits_yaml: &str) -> String {
    format!(
        r#"
version: 1
limits:
{limits_yaml}providers:
  - id: p
    base_url: "http://127.0.0.1:1/v1"
    auth: none
routes:
  - id: r
    match: "m"
    provider: p
    upstream_model: "m"
tokens:
  - id: t
    token: "token-0123456789abcdef"
    allowed_routes: ["r"]
"#
    )
}

#[test]
fn timeout_and_size_limits_are_bounded() {
    let timeout_fields = [
        "max_response_secs",
        "connect_timeout_secs",
        "upstream_idle_timeout_secs",
        "provider_timeout_secs",
    ];
    for field in timeout_fields {
        for bad in [0u64, 86_401, 1_000_000] {
            let yaml = config_with_limits(&format!("  {field}: {bad}\n"));
            let err = parse_err(&yaml);
            assert!(
                err.contains(field),
                "limits.{field}={bad} error should name field: {err}"
            );
        }
        for good in [1u64, 86_400] {
            let yaml = config_with_limits(&format!("  {field}: {good}\n"));
            parse_ok(&yaml);
        }
    }

    for field in ["timeout_secs", "idle_timeout_secs"] {
        for bad in [0u64, 86_401, 1_000_000] {
            let extra = format!("    {field}: {bad}\n");
            let yaml = config_with_fields(&provider_fields("http://127.0.0.1:1/v1", &extra));
            let err = parse_err(&yaml);
            assert!(
                err.contains(field),
                "provider {field}={bad} error should name field: {err}"
            );
        }
        for good in [1u64, 86_400] {
            let extra = format!("    {field}: {good}\n");
            parse_ok(&config_with_fields(&provider_fields(
                "http://127.0.0.1:1/v1",
                &extra,
            )));
        }
    }

    parse_err(&config_with_limits("  max_request_bytes: 0\n"));
    parse_err(&config_with_limits("  max_response_bytes: 0\n"));
    parse_err(&config_with_limits("  global_max_concurrent: 0\n"));
}

#[test]
fn example_config_validates_with_fake_env() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("config.example.yaml");
    let text = std::fs::read_to_string(&path).expect("read config.example.yaml");
    let cfg = Config::parse_with_env(&text, |key| match key {
        "OPENCODE_API_KEY" => Some("oc-fake-key".to_string()),
        "OPENROUTER_API_KEY" => Some("or-fake-key".to_string()),
        "DEEPSEEK_API_KEY" => Some("ds-fake-key".to_string()),
        "LLMGATE_TOKEN_PI" => Some("lgt_fake_pi_0123456789abcdef".to_string()),
        "LLMGATE_TOKEN_OPENCODE" => Some("lgt_fake_oc_0123456789abcdef".to_string()),
        _ => None,
    })
    .expect("config.example.yaml should validate with env vars");
    assert_eq!(cfg.providers.len(), 3);
    assert_eq!(cfg.routes.len(), 7);
    assert_eq!(cfg.tokens.len(), 2);
    let opencode_go = cfg.provider("opencode-go").expect("opencode-go provider");
    assert!(opencode_go.requires_session);
    assert_eq!(
        opencode_go
            .headers
            .get("x-opencode-session")
            .map(String::as_str),
        Some("{session_id}")
    );
    assert_eq!(
        opencode_go.base_url,
        "https://opencode.ai/inference/go/openai/v1"
    );
}
