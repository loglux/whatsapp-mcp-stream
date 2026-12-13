# WhatsApp MCP Stream

[![CI](https://github.com/loglux/whatsapp-mcp-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/loglux/whatsapp-mcp-stream/actions/workflows/ci.yml)

An MCP server that connects an AI assistant to your WhatsApp account. It speaks **Streamable HTTP** at `/mcp`, uses **[Baileys](https://github.com/WhiskeySockets/Baileys)** to link to WhatsApp as a companion device (like WhatsApp Web), and comes with a web admin UI.

What an assistant can do through it:

- **Catch up**: unread chats with their new messages in one call, history and search
- **Reply** with quotes, **@mention** people in groups, **react** with emoji, **mark chats read**
- **Edit or delete** your own messages
- **Polls** (anonymous, limited answers, added options, end time) and **events** with going / not going / maybe, with results by name
- **Schedule** messages for later
- **Notifications**: a live stream of new incoming messages, filtered by chat, for assistants and scripts
- **Media**: send and download images, video, audio and documents
- **Audit groups**: shared members, members without a direct chat or missing from contacts

**Documentation:** [docs/](docs/README.md). The same pages are served to the assistant as MCP resources.

## How it works

```mermaid
flowchart TB
    client["AI assistant<br/>(MCP client)"] --> gateway["Auth gateway<br/>(recommended)"]
    browser["Browser"]

    subgraph server["whatsapp-mcp-stream (Docker)"]
        tools["MCP tools<br/>/mcp"]
        admin["Admin UI + REST API<br/>/admin, /api"]
        wa["WhatsApp service"]
        baileys["Baileys"]
        store[("store.sqlite<br/>chats, messages, polls")]
        media[("media/<br/>files")]
        auth[("auth.sqlite<br/>session keys")]
        tools --> wa
        admin --> wa
        wa --> store
        wa --> media
        wa --> baileys
        baileys --> auth
    end

    gateway -->|"Streamable HTTP"| tools
    browser --> admin
    baileys <-->|"linked device"| whatsapp["WhatsApp servers"]
    whatsapp <--> phone["Your phone"]
```

The server is linked to your account as an extra device, the same way WhatsApp Web is. Your phone keeps working as usual. Messages the server sees are stored locally in SQLite, so the assistant can read history without asking WhatsApp each time.

## Quick start

```bash
git clone https://github.com/loglux/whatsapp-mcp-stream.git
cd whatsapp-mcp-stream
docker compose pull && docker compose up -d
```

1. Open `http://localhost:3003/admin`, click **Get QR Code** and scan it in WhatsApp → **Settings → Linked devices → Link a device**.
2. Connect an MCP client to `http://localhost:3003/mcp`, for example `claude mcp add --transport http whatsapp http://localhost:3003/mcp`.

Images for `linux/amd64` and `linux/arm64` are published to `ghcr.io/loglux/whatsapp-mcp-stream` for every [release](https://github.com/loglux/whatsapp-mcp-stream/releases) (`latest`, `1.13`, `1.13.0`, …). Details: [Getting started](docs/getting-started.md).

> **Security:** there is no built-in authentication on `/mcp`, `/admin` or `/api/*`. Do not expose port 3003 directly; put an authenticating gateway in front of it, for example [authmcp-gateway](https://github.com/loglux/authmcp-gateway). See [Security](docs/security.md).

## Tools

39 tools. The [tool reference](docs/README.md#tool-reference) has parameters, limits and examples; [Workflows](docs/workflows.md) shows how they fit together.

| Area | Tools |
| --- | --- |
| [Messages](docs/tools/messages.md) | `get_unread_digest`, `list_messages`, `search_messages`, `get_message_by_id`, `get_message_context`, `get_last_interaction`, `send_message` (`reply_to`, `mentions`), `send_reaction`, `edit_message`, `delete_message`, `mark_read` |
| [Scheduled messages](docs/tools/scheduling.md) | `schedule_message`, `list_scheduled_messages`, `cancel_scheduled_message` |
| [Polls](docs/tools/polls.md) | `send_poll`, `get_poll_results` |
| [Events](docs/tools/events.md) | `send_event`, `get_event_responses` |
| [Media](docs/tools/media.md) | `send_media`, `stage_media`, `download_media` |
| [Chats and contacts](docs/tools/chats-contacts.md) | `list_chats`, `list_groups`, `list_system_chats`, `get_chat_by_id`, `get_chat_by_contact`, `get_direct_chat_by_contact_number`, `search_contacts`, `resolve_contact`, `get_contact_by_id`, `get_profile_pic`, `get_group_info`, `analyze_group_overlaps`, `find_members_without_direct_chat`, `find_members_not_in_contacts`, `run_group_audit` |
| [Notifications](docs/tools/notifications.md) | `get_notification_settings`, `update_notification_settings`, plus the `/api/events` stream |
| [Account](docs/tools/account.md) | `get_qr_code`, `check_auth_status`, `logout`, `force_resync`, `ping` |

![A poll in a group chat and what get_poll_results returns for it](screenshots/polls.svg)

## More

- [Claude Code channel](docs/channel.md): an assistant that is woken by new messages, with ready-made config files
- [Configuration](docs/configuration.md): environment variables and admin UI settings
- [Data and reliability](docs/data-and-reliability.md): storage, backups, recovery, duplicate protection
- [Troubleshooting](docs/troubleshooting.md)

## Development

Requires Node.js 22.

```bash
npm ci
npm run build          # TypeScript → dist/
npm run lint           # ESLint, no warnings allowed
npm run format:check   # Prettier
npm test               # Vitest
```

CI also runs the official MCP conformance suite; see [conformance/](conformance/README.md).

Smoke test against a running server (default `http://localhost:3003`):

```bash
MCP_BASE_URL=http://localhost:3003 npm run smoke:mcp
```

`make help` lists container and diagnostics shortcuts. CI runs install, build, lint, format check, tests, the conformance suite and a Docker build on every pull request and every push to `main`.

## License

MIT
