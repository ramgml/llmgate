# Deploy to hermes-orenda (staged cutover from LiteLLM)

Target: `llmgate` on `127.0.0.1:4010`, then Caddy site
`aero-omni-5659.duckdns.org:9446` switches `127.0.0.1:4000` (LiteLLM) → `127.0.0.1:4010`.
LiteLLM stays installed and stopped for rollback.

## 1. Build and copy binary

```sh
cargo build --release
scp target/release/llmgate hermes-orenda:/tmp/llmgate.new
```

## 2. Server layout

On `hermes-orenda` (root):

```sh
useradd --system --home-dir /var/lib/llmgate --shell /usr/sbin/nologin llmgate
install -d -o root -g llmgate -m 0750 /opt/llmgate
install -d -o llmgate -g llmgate -m 0750 /var/lib/llmgate
install -o root -g root -m 0755 /tmp/llmgate.new /opt/llmgate/llmgate
```

Config: `/opt/llmgate/config.yaml` (`root:llmgate 0640`) based on `config.example.yaml`,
with tokens hashed or referenced via env. Env: `/opt/llmgate/env` (`root:root 0600`)
with `OPENCODE_API_KEY`, `OPENROUTER_API_KEY`, `DEEPSEEK_API_KEY` copied from
`/opt/litellm/env`, plus new client tokens `LLMGATE_TOKEN_PI`, `LLMGATE_TOKEN_OPENCODE`
(generate e.g. `openssl rand -hex 24` prefixed `lgt_`).

```sh
# validate config with the real env before starting anything
set -a; . /opt/llmgate/env; set +a
/opt/llmgate/llmgate validate-config --config /opt/llmgate/config.yaml
```

## 3. systemd

Install `deploy/llmgate.service` to `/etc/systemd/system/llmgate.service`:

```sh
install -m 0644 deploy/llmgate.service /etc/systemd/system/llmgate.service
systemctl daemon-reload
systemctl enable --now llmgate
systemctl status --no-pager llmgate
journalctl -u llmgate -n 50 --no-pager
```

## 4. Staged verification on 127.0.0.1:4010 (LiteLLM untouched)

```sh
curl -s http://127.0.0.1:4010/healthz
TOKEN="$LLMGATE_TOKEN_PI"
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:4010/v1/models | head -c 500
# non-streaming real request through OpenCode Go
curl -s -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  http://127.0.0.1:4010/v1/chat/completions \
  -d '{"model":"go/deepseek-v4.1-flash","messages":[{"role":"user","content":"2+2?"}],"max_tokens":16}'
# streaming real request
curl -N -s -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  http://127.0.0.1:4010/v1/chat/completions \
  -d '{"model":"go/deepseek-v4.1-flash","stream":true,"messages":[{"role":"user","content":"count 1..3"}]}'
# OpenRouter + fallback route + auth failure
curl -s -o /dev/null -w '%{http_code}\n' -H "Authorization: Bearer wrong" \
  http://127.0.0.1:4010/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"go/deepseek-v4.1-flash","messages":[]}'   # expect 401
curl -s -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  http://127.0.0.1:4010/v1/chat/completions \
  -d '{"model":"openrouter/google/gemini-4-hydrogen","messages":[{"role":"user","content":"ping"}],"max_tokens":8}'
```

Check DB/usage:

```sh
set -a; . /opt/llmgate/env; set +a
/opt/llmgate/llmgate usage --config /opt/llmgate/config.yaml --json | head -c 1000
ls -l /var/lib/llmgate/usage.sqlite   # expect 0600
```

## 5. Cutover Caddy

```sh
cp -p /etc/caddy/Caddyfile /etc/caddy/Caddyfile.bak-$(date +%Y%m%d-%H%M%S)
# replace only the 9446 site's reverse_proxy target 127.0.0.1:4000 -> 127.0.0.1:4010
caddy validate --config /etc/caddy/Caddyfile
systemctl reload caddy
systemctl stop litellm   # keep disabled? keep enabled for rollback, stop only
```

Verify externally with the same staged curl commands against
`https://aero-omni-5659.duckdns.org:9446`, and check pi/opencode smoke requests.

## 6. Rollback

```sh
cp -p /etc/caddy/Caddyfile.bak-<timestamp> /etc/caddy/Caddyfile
systemctl reload caddy
systemctl start litellm
systemctl stop llmgate
```

## 7. DB backup

```sh
sqlite3 /var/lib/llmgate/usage.sqlite ".backup '/var/backups/llmgate-usage-$(date +%F).sqlite'"
```
