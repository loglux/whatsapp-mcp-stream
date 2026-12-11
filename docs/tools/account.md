# Account

| Tool | What it does |
| --- | --- |
| `get_qr_code` | The current QR code, as an image, to link the account. Same as **Get QR Code** in the admin UI. |
| `check_auth_status` | Whether the client is linked and ready. |
| `logout` | Logs out and clears the session keys. **Message history is kept.** Linking again needs a new QR scan. Use only when you mean it. Takes an optional `idempotency_key`. |
| `force_resync` | Clears WhatsApp app state and reconnects. For chats that are clearly out of sync; the server also does this by itself when it detects a broken state. |
| `ping` | Returns `pong`; checks that the MCP connection works. |

See [Data and reliability](../data-and-reliability.md) for what logout keeps and how the server recovers from disconnects.
