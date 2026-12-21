# llmgate design (v0.1)

Lightweight self-hosted LLM proxy in Rust, replacing LiteLLM for the
`hermes-orenda` setup. Single binary, no admin UI, OpenAI-compatible ingress,
multi-token access control, usage accounting in SQLite.

## Scope (v1)

Endpoints:

- `POST /v1/chat/completions` — primary, transparent passthrough (streaming and non-streaming)
- `POST /v1/responses` — transparent passthrough (OpenAI Responses API)
- `POST /v1/messages` — transparent passthrough (Anthropic Messages API; accepts `Authorization: Bearer` or `x-api-key`)
- `GET /v1/models` — OpenAI-compatible model list, filtered by token permissions
- `GET /v1/model/info` — LiteLLM-compatible model info (used by opencode's provider discovery; best-effort)
- `GET /healthz` — process/config/DB readiness only; never calls upstream providers

Deferred: embeddings, admin HTTP endpoints, mid-stream continuation, provider health checks.

## Module ownership

Lead owns: `src/config.rs`, `src/state.rs`, `src/error.rs`, `src/main.rs`, `Cargo.toml`, docs, example config, deploy files.

Core worker owns: `src/server.rs`, `src/proxy.rs`, `src/usage.rs`.

Control worker owns: `src/auth.rs`, `src/limits.rs`, `src/db.rs`, `src/cli.rs`.

Shared interfaces (do not change signatures without telling the lead):

- `config::Config::load(&Path)`, `Config::resolve_route(&str) -> Option<RouteResolution>`,
  `Config::resolve_route_id(&str) -> Option<RouteResolution>`, `Config::normalize_model`,
  `TokenConfig::allows_route(&self, route_id)`.
- `state::AppState { config(), replace_config(Config), db: Db, limits: Arc<LimitTracker>, http: reqwest::Client }`.
- `auth::authenticate(&Config, &HeaderMap) -> Result<TokenCtx, AuthError>`:
  read `Authorization: Bearer <token>` or `x-api-key: <token>`; constant-time
  compare of SHA-256 against all configured tokens (`subtle::ConstantTimeEq`);
  check `enabled` and `expires_at` (unix seconds); return `TokenCtx`.
- `limits::LimitTracker::new(&LimitsConfig)`, `check_and_acquire(&TokenConfig, &LimitsConfig)
  -> Result<LimitGuard, LimitError>`: sliding-window RPM + per-token and global
  concurrency (returns a permit guard released on drop). `LimitError { status, message, retry_after }`.
- `db::Db::open(&Path) -> Result<Db>`, `check_monthly_budget(token_id, token_budget, usd_budget)
  -> Result<(), BudgetExceeded>`, `insert_usage(NewUsage)` (best effort, never panics;
  uses an internal writer task/connection with bounded channel or mutex, WAL,
  busy_timeout; all blocking sqlite work must not block tokio runtime long).
- `cli::cmd_usage(&Path, token, month, json)`, `cli::cmd_hash_token()` (reads one line from stdin).
- `usage::UsageParser` (core worker) parses upstream responses/SSE for token usage.

## Request flow (`/v1/chat/completions`, `/v1/responses`, `/v1/messages`)

1. Check `Content-Length`/body size against `limits.max_request_bytes`.
2. Parse JSON body as `serde_json::Value` (object). Require top-level string `model`.
   Rewrite ONLY `model`: keep all other fields/unknown fields untouched.
   Do not forward the original `Content-Length`; recompute.
3. `auth::authenticate` -> `TokenCtx` (401 on failure).
   - For `/v1/messages`, accept `x-api-key` too.
4. `config.normalize_model(requested)` (strips optional `litellm/` prefix) and
   `config.resolve_route(normalized)` -> `RouteResolution` (404/400 with OpenAI-style error if unknown).
5. Authorization: `token.allows_route(route.route.id)` must be true for every route
   actually attempted, including fallbacks.
6. Limits: `token` RPM/concurrency via `limits.check_and_acquire`; monthly budget via
   `db.check_monthly_budget` (429 with `Retry-After` where applicable).
7. Build upstream request:
   - URL = provider.base_url + endpoint suffix (`/chat/completions`, `/responses`, `/messages`).
     For `ProviderApi::Anthropic` and endpoint `/v1/messages`, suffix is `/messages`.
   - Replace model with `upstream_model`.
   - Headers: forward an explicit safe allowlist from client (`content-type`, `accept`,
     `anthropic-version`, `anthropic-beta`, `openai-beta`); NEVER forward `authorization`,
     `x-api-key`, `cookie`, `host`, `content-length`, `transfer-encoding`, `connection`,
     or proxy headers. Inject provider auth:
     `bearer` -> `Authorization: Bearer <key>`, `x_api_key` -> `x-api-key: <key>`,
     `none` -> none. Add provider `headers` and expand placeholders in their values:
     `{session_id}` -> stable per-token OpenCode-like session id (`ses_<32 hex>` derived
     from sha256("llmgate-session:" + token id)), `{token_id}` -> client token id,
     `{request_id}` -> random hex request id. No provider should see `llmgate`,
     `litellm`, or proxy-identifying headers; outbound User-Agent/session come from
     provider config only.
   - Timeouts: connect timeout, provider timeout; idle timeout between chunks.
8. Send request. Fallback policy (route-specific `fallbacks`, in order):
   - fallback on connect/DNS/timeout errors, HTTP 429, or HTTP 5xx BEFORE any bytes
     are sent to the client; also re-check token authorization for fallback route.
   - never fallback on 4xx (other than 429); never after response bytes were sent;
     never retry an uncertain request beyond the configured fallback chain.
9. Response:
   - Propagate upstream status and safe response headers (`content-type`, `request-id`,
     `x-request-id`, `retry-after` on errors, `cache-control` if present). Strip hop-by-hop
     headers and `content-length` (axum/body handles framing).
   - Stream body raw bytes to client without buffering (SSE passthrough). Tee a copy
     into `usage::UsageParser`; parse OpenAI final usage chunk (and Anthropic message
     events) best-effort. Never modify bytes sent to client.
   - Propagate client disconnect/cancellation to upstream (drop upstream stream).
   - Record one usage row in `db.insert_usage` at completion: `outcome` = `ok`,
     `error`, `incomplete` (stream ended without `[DONE]`/finish), or `rejected`.
     Missing usage => `None` (unknown), not 0. Cost computed from route `costs` if set.
10. Error responses before forwarding use `error::openai_error` OpenAI-style JSON.

`GET /v1/models`: list exact-match routes allowed by the token, normalized id
(without `litellm/`), metadata from route (`display_name`, `context_window`,
`max_output_tokens`, `input_modalities`, `costs`, provider id as `owned_by`).
`GET /v1/model/info`: same entries in LiteLLM-like `{"data":[{...}]}` with
`model_name`, `litellm_params.model`, `model_info` (context_window, max_tokens,
supports_vision, input_modalities, costs). Prefix routes are not enumerated.

## Config & reload

`Config` schema is defined in `src/config.rs`; see `config.example.yaml` and
`docs/DESIGN.md`. Secrets only via `env:VAR` or `token_sha256`; never log them
nor tokens. Client tokens are hashed at load; config contains no plaintext
secrets when using env refs.

`SIGHUP`: reload config from disk; if parse/resolve/validate fails, log error and
keep old config. On success atomically `state.replace_config(new_cfg)`
(tokens, routes, providers swapped together). DB and limits tracker persist.

## Database

SQLite (WAL, busy_timeout, file 0600), path from `config.database`. No prompts,
tool args, images or response bodies are stored.

Table `usage`:
`id INTEGER PRIMARY KEY AUTOINCREMENT, started_at INTEGER NOT NULL (unix ms),
finished_at INTEGER, token_id TEXT NOT NULL, route_id TEXT, requested_model TEXT NOT NULL,
upstream_model TEXT, provider TEXT, endpoint TEXT NOT NULL, status INTEGER,
stream INTEGER NOT NULL DEFAULT 0, outcome TEXT NOT NULL, input_tokens INTEGER,
output_tokens INTEGER, cache_read_tokens INTEGER, cost_usd REAL, duration_ms INTEGER,
error TEXT`.
Indexes: `(token_id, started_at)`, `(started_at)`.

Monthly budget window = current calendar month UTC. Budget check sums
`coalesce(input_tokens,0)+coalesce(output_tokens,0)` and `coalesce(cost_usd,0)`.
`llmgate usage` prints per-token / per-model aggregates for a month, optionally filtered by token.

## CLI

```
llmgate serve --config /opt/llmgate/config.yaml
llmgate validate-config --config /opt/llmgate/config.yaml
llmgate usage --config ... [--token ID] [--month YYYY-MM] [--json]
printf 'lgt_...' | llmgate hash-token
```

## CLI / tokens

`llmgate hash-token` reads a token from stdin and prints sha256 hex; config uses
`token_sha256: "<hex>"`. For local convenience `token: "env:VAR"` is resolved and
hashed at load. Token fields: `id`, `name`, `enabled`, `expires_at`,
`allowed_routes` (route id exact or trailing `*` prefix), `rpm`, `max_concurrent`,
`monthly_token_budget`, `monthly_usd_budget`.

## Deployment (hermes-orenda)

- Binary `/opt/llmgate/llmgate`, config `/opt/llmgate/config.yaml` (root:llmgate 0640),
  env `/opt/llmgate/env` (0600), data dir `/var/lib/llmgate` owned by service user.
- systemd unit `llmgate.service` (dedicated user, `NoNewPrivileges=true`,
  `PrivateTmp=true`, `ProtectSystem=strict`, `ReadWritePaths=/var/lib/llmgate`,
  `ExecReload=/bin/kill -HUP $MAINPID`, `EnvironmentFile=/opt/llmgate/env`).
- Listens on `127.0.0.1:4010`; Caddy on `aero-omni-5659.duckdns.org:9446` is switched
  from `127.0.0.1:4000` (LiteLLM) to `127.0.0.1:4010` only after live verification.
  LiteLLM stays installed/stopped as rollback.

## Acceptance criteria

- `cargo test` passes (unit + integration with mock upstream).
- `cargo build --release` succeeds; binary starts with `config.example.yaml`
  when env vars are provided; `validate-config` works; `hash-token` works.
- Mock-upstream integration tests cover: model rewrite, passthrough of unknown
  fields/multimodal parts, SSE streaming byte-for-byte, auth 401, route allowlist 403,
  RPM/concurrency 429, budget 429, fallback on 5xx/connect before bytes, no fallback
  after stream started, usage row recorded, `/v1/models` filtered by token.
- Live smoke on hermes-orenda against real OpenCode Go / OpenRouter models via new port.
