# Getting started

## 1. Run the server

The server runs in Docker. Prebuilt images are published for `linux/amd64` and `linux/arm64`.

```bash
git clone https://github.com/loglux/whatsapp-mcp-stream.git
cd whatsapp-mcp-stream
docker compose pull
docker compose up -d
```

To build from source instead, run `docker compose up -d --build`. Images are published to `ghcr.io/loglux/whatsapp-mcp-stream` for every [release](https://github.com/loglux/whatsapp-mcp-stream/releases) (`latest`, `MAJOR.MINOR`, `MAJOR.MINOR.PATCH`); pin a version in `docker-compose.yml` if you prefer.

**Updating:** `git pull && docker compose pull && docker compose up -d`. Data and the WhatsApp session live in Docker volumes and are kept. Reconnect your MCP client afterwards so it sees new tools.

## 2. Link your WhatsApp account

Open the admin UI at `http://localhost:3003/admin` and click **Get QR Code**. On your phone, open WhatsApp → **Settings → Linked devices → Link a device** and scan the code. The status changes to *Authenticated*.

The server is now an extra linked device, like WhatsApp Web. Your phone keeps working as usual.

## 3. Connect an MCP client

Point any client that supports Streamable HTTP at `http://localhost:3003/mcp`. For example, in Claude Code:

```bash
claude mcp add --transport http whatsapp http://localhost:3003/mcp
```

Clients must send `Accept: application/json, text/event-stream` on `initialize` and reuse the returned `mcp-session-id` header.

On connect the server sends the assistant short instructions: ID formats, common flows and safety rules. The full tool reference is available to it as MCP resources (`docs://…`), which it reads when it needs details. Clients that support MCP prompts also get four ready-made workflows (see [Workflows](workflows.md#ready-made-prompts)).

## Endpoints

| Endpoint | Purpose |
| --- | --- |
| `/mcp` | MCP (Streamable HTTP; protocol revisions 2025-03-26 to 2025-11-25 and 2026-07-28) |
| `/admin` | Admin UI |
| `/media/<file>` | Downloaded and uploaded media |
| `/healthz` | Health check (used by Docker) |
| `/api/status` | Detailed status: connection, recovery, queues |

Before exposing any of this beyond your machine, read [Security](security.md).

## Next

- [Workflows](workflows.md): what to ask the assistant.
- [Tool reference](README.md#tool-reference).
