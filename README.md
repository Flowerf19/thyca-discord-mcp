# thyca-discord-mcp

Local MCP server that connects one Discord guild to a Thyca agent. Watched
channel messages are classified by a decision model (`respond` / `observe`);
when a reply is needed, Thyca owns the turn and sends through MCP tools.

This is a Thyca integration, not a standalone chat bot.

## Prerequisites

1. Python 3.10+ and [uv](https://docs.astral.sh/uv/)
2. A Discord application + bot token
   ([portal](https://discord.com/developers/applications))
3. Bot invited to your guild with **Administrator**
4. Privileged intents enabled: **Message Content** and **Server Members**
5. Discord Developer Mode on (Settings → Advanced), then copy:
   - your user ID
   - server (guild) ID
   - default channel ID
6. Thyca agent reachable on loopback (default `http://127.0.0.1:8765`)
7. A decision API key (provider `typesafe`, model id like `jev-1.13.0`)

## Install

```bash
cd /path/to/thyca-discord-mcp
uv sync
```

Add `--extra dev` only if you also run tests or lint.

## Configure

```bash
uv run tdp config
```

Interactive setup writes project `.env` with mode `0600`. Re-running resets
all values by default.

Useful variants:

```bash
uv run tdp                # list commands
uv run tdp help
uv run tdp config --show  # current values (secrets masked)
uv run tdp config --keep  # edit; Enter keeps the current value
uv run tdp config --decision-model jev-1.14.0
uv run tdp config --discord-token '…' --owner-uid 1 --guild-id 2 --default-channel-id 3
```

Required fields: `DISCORD_TOKEN`, `OWNER_UID`, `GUILD_ID`, `DEFAULT_CHANNEL_ID`.

For live auto-reply you also need `DECISION_API_KEY` (and usually
`DECISION_PROVIDER` / `DECISION_MODEL`; defaults are `typesafe` /
`jev-1.13.0`).

Optional knobs (`DB_PATH`, watch channels, Thyca URL, timeouts) are listed in
[`.env.example`](.env.example).

## Run

Always use `PYTHONPATH=src` so the live `src/` tree is used (not editable
copies under site-packages):

```bash
PYTHONPATH=src uv run thyca-discord-mcp
```

The process speaks MCP over **stdio**. Point your MCP client at the same
command, for example:

```json
{
  "mcpServers": {
    "discord": {
      "command": "uv",
      "args": [
        "run",
        "--no-sync",
        "--project",
        "/absolute/path/to/thyca-discord-mcp",
        "thyca-discord-mcp"
      ],
      "env": {
        "PYTHONPATH": "/absolute/path/to/thyca-discord-mcp/src"
      }
    }
  }
}
```

Only one instance may run: startup takes an exclusive lock beside `state.db`.
A second start exits with code 2. Stop the running process before starting
another.

State lives in `state.db` (plus `-wal` / `-shm`). Actions are appended to
`audit.jsonl`. Do not point `DB_PATH` and the audit log at the same file.

First live start expects a seeded native session in `state.db` (the responder
does not auto-create one). Keep Thyca up so the worker can adopt the target
bot DM (`TARGET_BOT_ID`, default `march7th`) on later ticks.

## What the agent can do

31 MCP tools cover guild inspection, messages, outbox pull/ACK, correlated
send / no-reply, background tasks, and admin actions (channels, members,
roles, moderation). Full contracts: [`docs/TOOLS.md`](docs/TOOLS.md).

Conversation snapshot and memory rules: [`docs/CONTEXT.md`](docs/CONTEXT.md).

## Safety

- The bot has Administrator. Tools run without a confirm step; use
  `audit.jsonl` to review what happened.
- Keep `DISCORD_TOKEN` and `DECISION_API_KEY` only in local `.env` (gitignored).
  Regenerate the Discord token if it leaks.
- MCP callers are not authenticated. Scope is hard-limited to the configured
  guild (and job correlation for auto-replies).
- Delivery is best-effort: a crash between a Discord send / Thyca POST and its
  state update can rarely duplicate or drop one reply. Jobs left `submitted`
  become `failed` on restart; `queued` jobs resume.
