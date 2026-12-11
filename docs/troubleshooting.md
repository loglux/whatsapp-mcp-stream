# Troubleshooting

**No QR code in the admin UI.** Click **Get QR Code**; the code is not loaded automatically when the page opens. If the area is still blank, wait a few seconds after the container starts, refresh the page and try again. `docker compose logs` shows whether the client started.

**No connectivity on hosts with `--iptables=false`** (some NAS systems, for example ASUSTOR). Docker's embedded DNS (`127.0.0.11`) does not work in containers there. Copy `resolv.conf.example` to `resolv.conf` and mount it in a local `docker-compose.override.yml` (not committed):

```yaml
services:
  mcp-whatsapp:
    volumes:
      - ./resolv.conf:/etc/resolv.conf:ro
```

`docker compose up` picks up the override automatically.

**Slow responses.** Each `/mcp` request is logged in `logs/mcp-whatsapp.log` from entry to HTTP `finish` / `close`. Use these entries to tell whether the time is spent in this server or in the gateway or client.

**A poll is "sent" but never appears, with error 479 in the event log.** WhatsApp refuses polls with extra settings (anonymous, added options, limits, end time) in the "Message yourself" chat. Send them to a real chat.

**The assistant does not see new tools after an upgrade.** MCP clients cache the tool list. Reconnect the client to the server.

**Unread counts look wrong.** Counts are tracked from WhatsApp events since version 1.4.0; older unread state is not recovered. Reading a chat on any device resets it.
