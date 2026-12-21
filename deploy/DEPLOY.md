# Deploy to hermes-orenda

1. Build `cargo build --release`; copy `target/release/llmgate` to `/opt/llmgate/llmgate`.
2. Create service user `llmgate`, dirs `/opt/llmgate` (root:llmgate 0750) and
   `/var/lib/llmgate` (llmgate:llmgate 0750).
3. `/opt/llmgate/config.yaml` (root:llmgate 0640), `/opt/llmgate/env` (root:llmgate 0640 or 0600).
4. Install `deploy/llmgate.service` to `/etc/systemd/system/llmgate.service`;
   `systemctl daemon-reload && systemctl enable --now llmgate`.
5. Verify on `127.0.0.1:4010`: `/healthz`, `/v1/models`, streaming chat completions
   against OpenCode Go, OpenRouter and DeepSeek direct.
6. Switch Caddy site `aero-omni-5659.duckdns.org:9446` from `127.0.0.1:4000` to
   `127.0.0.1:4010`, `systemctl reload caddy`. Keep LiteLLM installed and stopped
   for rollback (reverse the upstream port and reload Caddy).
