# thyca-discord-mcp (v0.2.0)

Local MCP server that connects one Discord guild to a Thyca bot via Thyca's
encrypted Vault and Per-Bot MCP isolation (`bots/<bot_id>/mcp.json`).

All secrets (`DISCORD_TOKEN`, `DECISION_API_KEY`) live in Thyca's encrypted
Vault (`secrets.db`) and are injected into this process at spawn time via
opaque `{{key:...}}` handles. Project `.env` files are **never** read at
runtime.

## Quick start (Thyca Vault + Per-Bot MCP)

1. **Install**
   ```bash
   cd /path/to/thyca-discord-mcp
   uv sync
   ```

2. **Add keys in Thyca Vault**
   In Thyca WebUI (`Hồ sơ → <bot_id> → Chìa khóa`, or via `request_key`), store:
   - `discord_token` with target `mcp:discord` (**required**)
   - `decision_api_key` with target `mcp:discord` (**optional** — needed only for live auto-reply; omit for Tools + Outbox mode)

3. **Generate your per-bot `mcp.json` snippet**
   ```bash
   uv run tdp mcp --bot march7th \
     --owner-uid <your-discord-uid> \
     --guild-id <your-guild-id> \
     --default-channel-id <your-channel-id>
   ```
   Paste the output into Thyca WebUI (`Hồ sơ → <bot_id> → MCP riêng`) or
   `~/.thyca/bots/<bot_id>/mcp.json` (see [`mcp.example.json`](mcp.example.json)).

> **Important:** Configure this server in **per-bot** `bots/<bot_id>/mcp.json`,
> **not** global `config.json`. Thyca only resolves `{{key:...}}` handles for
> per-bot MCP servers; if an unresolved `{{key:...}}` string reaches this
> process, startup fails fast with a clear diagnostic.

## Modes

- **Full Auto-Reply Mode** (`DISCORD_TOKEN` + `DECISION_API_KEY` set):
  - Runs all 33 Discord MCP tools, realtime/poll outbox capture, `heartbeat`,
    and the `auto-reply` / `auto-reply-recovery` worker loops against Thyca
    (`THYCA_BASE_URL`, default `http://127.0.0.1:19502`, DM endpoints
    `/api/bots/<bot_id>/dm` and `/api/bots/<bot_id>/dm/turn`).
  - If Thyca's Vault is locked (`HTTP 423`), worker ticks defer/requeue safely
    until unlocked.
- **Tools + Outbox Mode** (`DISCORD_TOKEN` set, `DECISION_API_KEY` unset/empty):
  - Starts cleanly with all 33 MCP tools, outbox capture (`on_message`), and
    `heartbeat`; `auto-reply` and `auto-reply-recovery` stay disabled with a
    stderr notice and are reported by `auto_reply_status`.
  - During the session, the agent must first confirm the System One-compatible
    provider URL and model with the user (searching docs/web if unsure), then
    call `configure_auto_reply` with `enabled=True`, `decision_base_url`,
    `decision_model`, and `decision_api_key`. The server immediately runs one
    live System One probe before saving the config in RAM or starting auto-reply
    (never persisted to `state.db`, disk, or `audit.jsonl`; if the probe fails,
    the error is returned and auto-reply stays off).

## CLI & Configuration Reference

```bash
uv run tdp          # show CLI help
uv run tdp mcp      # generate per-bot mcp.json + Vault key checklist (--json for raw JSON)
uv run tdp check    # validate current environment variables without starting the server
```

Non-secret configuration can be passed via CLI flags on `thyca-discord-mcp`
(visible unmasked in Thyca WebUI) or environment variables:

| Setting / Flag | Default | Purpose |
|---|---|---|
| `TARGET_BOT_ID` / `--target-bot-id` | `march7th` | Target Thyca bot ID (also scopes default state dir) |
| `OWNER_UID` / `--owner-uid` | *(required)* | Discord owner user ID |
| `GUILD_ID` / `--guild-id` | *(required)* | Scoped Discord guild ID |
| `DEFAULT_CHANNEL_ID` / `--default-channel-id` | *(required)* | Default Discord channel ID |
| `WATCH_CHANNEL_IDS` / `--watch-channel-id` | `[DEFAULT_CHANNEL_ID]` | Additional channels captured into outbox |
| `THYCA_BASE_URL` / `--thyca-base-url` | `http://127.0.0.1:19502` | Thyca loopback HTTP server URL |
| `DECISION_BASE_URL` / `--decision-base-url` | `https://api.typesafe.ai` | Decision API base URL |
| `DECISION_MODEL` / `--decision-model` | `jev-1.13.0` | Decision model ID |
| `DATA_DIR` / `--data-dir` | `data/<TARGET_BOT_ID>` | Per-bot isolated directory for `state.db`, `audit.jsonl`, `.discord_mcp.lock` |
| `DB_PATH` / `--db-path` | `<DATA_DIR>/state.db` | SQLite state store override |
| `AUDIT_PATH` / `--audit-path` | `<DATA_DIR>/audit.jsonl` | Append-only audit log override |

### Multi-bot isolation & single-instance lock

- Each bot defaults to its own isolated directory `data/<target_bot_id>/`,
  holding `state.db`, `audit.jsonl`, and `.discord_mcp.lock` (`0600`). Multiple
  bots can run concurrently without lock contention.
- Starting a second process against the same `DB_PATH` exits with code `2`.

### Migrating from 0.1.0 (`.env`)

`0.2.0` stops reading `.env` at runtime. If a legacy `.env` still contains
plaintext `DISCORD_TOKEN` or `DECISION_API_KEY`, startup and `tdp` emit a
non-secret warning on `stderr`. Move those keys into Thyca Vault (`secrets.db`),
configure `bots/<bot_id>/mcp.json` via `tdp mcp`, and remove the old `.env`.

## What the agent can do

33 MCP tools: guild inspection, messages, outbox, correlated send / no-reply,
auto-reply status / RAM session control, tasks, and admin (channels, members,
roles, moderation).

- Tool contracts: [`docs/TOOLS.md`](docs/TOOLS.md)
- Conversation context: [`docs/CONTEXT.md`](docs/CONTEXT.md)

## Safety

- Secrets are never read from `.env` and never passed as CLI arguments.
- `audit.jsonl` redacts sensitive fields (`token`, `secret`, `password`,
  `authorization`, `api_key`, `apikey`, `credential`).
- Administrator bot: tools run without confirm. Check `audit.jsonl`.
- Delivery is best-effort (rare duplicate/drop on crash mid-update).
