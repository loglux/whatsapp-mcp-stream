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

**"WhatsApp rejected the message (error 479)".** WhatsApp refused this kind of message in this chat. A common case: polls with extra settings (anonymous, added options, limits, end time) cannot be sent to the "Message yourself" chat; send them to a real chat. Other codes are shown the same way; the message was not delivered and is not kept in the archive.

**The assistant does not see new tools after an upgrade.** MCP clients cache the tool list. Reconnect the client to the server.

**Unread counts look wrong.** Counts are tracked from WhatsApp events since version 1.4.0; older unread state is not recovered. Reading a chat on any device resets it.

**A group member shows only a phone number, but the phone shows a name.** WhatsApp sends a member's profile name with their messages and with the name list your phone gives a newly linked device, not when a group is listed. Until that person writes in a chat the server can see, only the number is known. See [Names of group members](tools/chats-contacts.md#names-of-group-members).
