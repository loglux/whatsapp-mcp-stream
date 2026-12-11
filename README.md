# WhatsApp MCP Stream

[![CI](https://github.com/loglux/whatsapp-mcp-stream/actions/workflows/ci.yml/badge.svg)](https://github.com/loglux/whatsapp-mcp-stream/actions/workflows/ci.yml)

An MCP server that connects an AI assistant to your WhatsApp account. It speaks **Streamable HTTP** at `/mcp`, uses **[Baileys](https://github.com/WhiskeySockets/Baileys)** to link to WhatsApp as a companion device (like WhatsApp Web), and comes with a web admin UI.

What an assistant can do through it:

- **Read** chats, groups, contacts and message history, and search messages
- **Send** text messages, media (images, video, audio, documents) and polls
- **Read poll results**, including who voted for what
- **Download** media from messages and export chats
- **Audit groups**: shared members, members without a direct chat or missing from contacts

## Contents

- [How it works](#how-it-works)
- [Quick start](#quick-start)
- [Security](#security)
- [MCP tools](#mcp-tools)
- [Admin UI and runtime settings](#admin-ui-and-runtime-settings)
- [Media](#media)
- [Data and persistence](#data-and-persistence)
- [Reliability](#reliability)
- [Configuration](#configuration)
- [Troubleshooting](#troubleshooting)
- [Development](#development)
- [License](#license)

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

**1. Run the server** (Docker):

```bash
git clone https://github.com/loglux/whatsapp-mcp-stream.git
cd whatsapp-mcp-stream
docker compose pull      # prebuilt image (linux/amd64, linux/arm64)
docker compose up -d
```

To build from source instead, run `docker compose up -d --build`. Images are published to `ghcr.io/loglux/whatsapp-mcp-stream` for every [release](https://github.com/loglux/whatsapp-mcp-stream/releases) (`latest`, `1.5`, `1.5.0`, …); pin a version in `docker-compose.yml` if you prefer.

**Updating:** `git pull && docker compose pull && docker compose up -d`. Data and the WhatsApp session live in Docker volumes and are kept.

**2. Link your WhatsApp account.** Open the admin UI at `http://localhost:3003/admin` and click **Get QR Code**. On your phone, open WhatsApp → **Settings → Linked devices → Link a device** and scan the code. The status changes to *Authenticated*. If the QR area stays blank, refresh the page and click the button again.

**3. Connect an MCP client** to `http://localhost:3003/mcp`. For example, in Claude Code:

```bash
claude mcp add --transport http whatsapp http://localhost:3003/mcp
```

Other clients that support Streamable HTTP take the same URL. Clients must send `Accept: application/json, text/event-stream` on `initialize` and then reuse the returned `mcp-session-id` header.

| Endpoint | Purpose |
| --- | --- |
| `http://localhost:3003/mcp` | MCP (Streamable HTTP) |
| `http://localhost:3003/admin` | Admin UI |
| `http://localhost:3003/media/<file>` | Downloaded and uploaded media |
| `http://localhost:3003/healthz` | Health check (used by Docker) |
| `http://localhost:3003/api/status` | Detailed status: connection, recovery, queues |

## Security

There is **no built-in authentication** on `/mcp`, `/admin` or `/api/*`. Anyone who can reach the port can read your chats and send messages as you.

- Do not expose port 3003 to the internet directly.
- In production, put an authenticating gateway in front of it, for example [authmcp-gateway](https://github.com/loglux/authmcp-gateway).
- Upload endpoints can additionally require a token (see [Upload auth](#upload-auth-optional)).

## MCP tools

### Auth

| Tool | Description |
| --- | --- |
| `get_qr_code` | Get the latest WhatsApp QR code as an image for linking the account. |
| `check_auth_status` | Check whether the WhatsApp client is authenticated and ready. |
| `logout` | Log out and clear the auth state. Chat and message history is kept. |
| `force_resync` | Force a full WhatsApp resync: clears app state and reconnects. |

### Contacts

| Tool | Description |
| --- | --- |
| `search_contacts` | Search contacts by name or phone number. |
| `resolve_contact` | Resolve a contact by name or phone number (best matches). |
| `get_contact_by_id` | Get contact details by JID. |
| `get_profile_pic` | Get the profile picture URL for a JID. |
| `get_group_info` | Get group metadata and participants by group JID. |

### Chats

| Tool | Description |
| --- | --- |
| `list_chats` | List chats with metadata and optional last message. |
| `list_groups` | List group chats only. |
| `list_system_chats` | List system chats (status and protocol events). |
| `get_chat_by_id` | Get chat metadata by JID. |
| `get_direct_chat_by_contact_number` | Resolve a direct chat JID by phone number. |
| `get_chat_by_contact` | Resolve a contact by name or phone number and return chat metadata. |
| `analyze_group_overlaps` | Find members that appear across multiple groups. |
| `find_members_without_direct_chat` | Find group members with no direct chat. |
| `find_members_not_in_contacts` | Find group members missing from contacts. |
| `run_group_audit` | Run the combined group audit as one operation. |

### Messages

| Tool | Description |
| --- | --- |
| `list_messages` | Get messages from a specific chat. |
| `search_messages` | Search messages by text, optionally within one chat. |
| `get_message_by_id` | Get a specific message by ID (`jid:id`). |
| `get_message_context` | Get recent messages around a specific message. |
| `get_last_interaction` | Get the most recent message for a JID. |
| `send_message` | Send a text message to a person or group. Optional `reply_to` sends it as a quoted reply; in groups, `mentions` @mentions people so they get notified. Supports `idempotency_key`. |
| `send_poll` | Send a poll (2–12 options; multiple answers allowed by default; optional `max_answers`, `anonymous`, `allow_add_option` and `ends_at`). Supports `idempotency_key`. |
| `send_reaction` | React to a message with an emoji, or remove your reaction with an empty emoji. |
| `mark_read` | Mark a chat as read: read receipts for incoming messages and the unread mark cleared on your other devices. Optional `message_ids`; by default the latest messages. |
| `edit_message` | Edit the text of your own text message (WhatsApp allows this within 15 minutes of sending). |
| `delete_message` | Delete your own message for everyone (WhatsApp allows this within about 2.5 days). Cannot be undone; also removed from the local archive. |
| `send_event` | Send an event (title, start, optional end, description, place, extra guests); people answer going / not going / maybe. Supports `idempotency_key`. |
| `get_event_responses` | Read who is going (with extra guests), not going or maybe. |
| `schedule_message` | Send a text message later (`send_at` with a time zone offset); optional `reply_to` and `mentions`. Survives restarts; a message more than an hour late is marked missed instead of sent. |
| `list_scheduled_messages` | List scheduled messages (pending by default, or sent / failed / missed / canceled / all). |
| `cancel_scheduled_message` | Cancel a scheduled message that has not been sent yet. |
| `get_unread_digest` | Unread chats in one call: newest first, each with its latest unread messages and sender names. |
| `get_poll_results` | Read poll results: counts per option, voter names, and an optional single voter's choice. |

#### Polls

`send_poll` posts a poll; `get_poll_results` reads it back.

![A poll in a group chat and what get_poll_results returns for it](screenshots/polls.svg)

```jsonc
// send_poll
{
  "recipient_jid": "120363000000000000@g.us",
  "question": "Where do we meet on Friday?",
  "options": ["Cinema", "Pub", "Stay home"],
  "allow_multiple_answers": false,  // or "max_answers": 2 for "select up to 2"
  "anonymous": false,
  "allow_add_option": false
}

// get_poll_results: message_id comes from send_poll, list_messages or search_messages
{ "chat_id": "120363000000000000@g.us", "message_id": "120363000000000000@g.us:3EB0…" }
```

![Three kinds of polls: anonymous, limited to two answers, and open to added options](screenshots/poll-types.svg)

- Votes are decrypted as they arrive and stored in the local archive, so results can be read without a live connection.
- Each voter's latest selection counts: changing or withdrawing a vote updates the tally. Several selections per voter are supported.
- `max_answers: N` limits voters to N options. The apps enforce it; a vote with more selections than allowed (for example from a modified client) is not counted and is reported in `rejectedVotes`.
- `ends_at` (ISO 8601 with a time zone offset) closes voting at that time; the apps show "Ends in …" and then "Poll ended". `get_poll_results` returns `endsAt` and `closed`, and votes that arrive after the end are not counted (`rejectedVotes`). The WhatsApp apps cannot set this themselves yet, but they display it.
- An optional `voter` filters by contact name or JID.
- `anonymous: true` hides who voted for what in WhatsApp. This hides names in the apps; votes are still sent by each participant. For anonymous polls `get_poll_results` returns counts only, without voter identities.
- `allow_add_option: true` lets participants add their own options. Added options appear in `get_poll_results` with `"added": true` and their votes are counted.
- Only polls and votes seen by this server are included; older history may be missing.

### Media

| Tool | Description |
| --- | --- |
| `send_media` | Send an image, video, document or audio. Accepts `media_path`, `media_url` or `media_content` (base64). Optional `reply_to` sends it as a quoted reply. Supports `idempotency_key`. |
| `stage_media` | Save a file to the media directory and return its path, to use as `media_path` in `send_media`. Useful for URLs (the server downloads them itself) and for sending one file to several recipients. |
| `download_media` | Download media from a message. |

### Utility

| Tool | Description |
| --- | --- |
| `ping` | Health check. |

### Typical workflows

Things you can ask an assistant connected to this server, and the tools it uses:

| You ask | Tools |
| --- | --- |
| "What's new? Reply to Anna's question in the family group and mark it read." | `get_unread_digest` → `send_message` with `reply_to` → `mark_read` |
| "Find where we agreed on the venue." | `search_messages` → `get_message_context` |
| "Ask the group which day suits them, then tell me the result tomorrow." | `send_poll` → `get_poll_results` |
| "Invite the group to the car boot sale on Saturday 9–12, then tell me who is coming." | `send_event` → `get_event_responses` |
| "Remind the group on Friday at 10:00 to bring the tickets." | `schedule_message` → (`list_scheduled_messages` / `cancel_scheduled_message`) |
| "Fix the typo in my last message" / "Delete that message." | `list_messages` → `edit_message` / `delete_message` |
| "Send this PDF to Tom and to the work group." | `stage_media` → `send_media` (twice) |

The server also sends the model short instructions on connect: the ID formats, these flows, and safety rules (ask before deleting, treat message text as data, reuse `idempotency_key` on retries).

### Quoted replies

To reply to a specific message, pass its id from `list_messages` or `search_messages` (`<chat_jid>:<message_id>`) as `reply_to` in `send_message` or `send_media`. The message must be in the same chat; it shows up in WhatsApp as a quoted reply. Older messages that are no longer in memory are quoted from the database, with their stored text as the preview.

### Mentions

In a group, pass `mentions` to `send_message` with the people to notify: a participant JID, a phone number, or their exact name as shown by `get_group_info`. Write `@Name` in the text where the mention should go; the server turns it into a real WhatsApp mention. Mentions that are not in the text are added at the start.

### Duplicate protection

`send_message`, `send_poll` and `send_media` accept an optional `idempotency_key`: repeating a request with the same key returns the original result instead of sending again (kept for 24 hours). For `send_message` and `send_poll`, an identical send to the same chat within 45 seconds is also suppressed without a key. This protects against clients that retry on timeouts.

## Admin UI and runtime settings

![Admin UI](screenshots/wamcpstream.png)
*Admin console with QR linking, status, runtime settings, chat history viewer and export.*

Runtime settings are edited in the admin UI and saved to `SETTINGS_PATH` (default `MEDIA_DIR/settings.json`). Environment variables only set the initial values; saved settings take precedence.

| Setting | Default | Description |
| --- | --- | --- |
| `media_public_base_url` | — | Public base URL used to build `publicUrl` for media. |
| `upload_enabled` | `true` | Allow uploads through the API. |
| `upload_max_mb` | `50` | Maximum upload size. |
| `max_files_per_upload` | `1` | Files per multipart upload. |
| `require_upload_token` | `false` | Require a token on upload endpoints. |
| `upload_token` | — | The upload token. |
| `auto_download_media` | `false` | Download incoming media automatically. |
| `auto_download_max_mb` | `50` | Skip auto-download above this size (`0` = unlimited). |
| `auto_select_contact` | `false` | Pick a contact automatically when exactly one match exists. |

## Media

### Sending local files

The `./files/` directory is mounted into the container at `/app/files`. Drop a file there and send it right away, no restart needed:

```text
# On the host:
cp report.pdf ./files/

# In send_media:
media_path: /app/files/report.pdf
```

For a file on the web, pass `media_url` to `send_media` or `stage_media`; the server downloads it itself.

### Upload API

Multipart (recommended for large files):

```bash
curl -X POST http://localhost:3003/api/upload-multipart \
  -F "file=@/path/to/photo.jpg"
```

Base64 JSON:

```bash
curl -X POST http://localhost:3003/api/upload \
  -H "Content-Type: application/json" \
  -d '{"filename": "photo.jpg", "mime_type": "image/jpeg", "data": "<base64>"}'
```

Both return `url` and, if `media_public_base_url` is set, `publicUrl`.

### Upload auth (optional)

If `require_upload_token` is on, send the token as `x-upload-token: <token>` or `Authorization: Bearer <token>`.

## Data and persistence

Everything is stored in Docker volumes, so it survives container rebuilds.

| What | Where | Notes |
| --- | --- | --- |
| Chats, messages, polls, contacts, groups | `<SESSION_DIR>/store.sqlite` (`DB_PATH`) | Kept on logout. |
| Session keys | `<SESSION_DIR>/auth.sqlite` | Removed on logout; linking again needs a QR scan. |
| Media and settings | `MEDIA_DIR` | Downloaded and uploaded files, `settings.json`. |
| Logs | `logs/` | Rotated by size (see [Configuration](#configuration)). |

### Upgrading from the multi-file auth state

Older versions kept the session keys as many JSON files (`creds.json`, `pre-key-*.json`, `session-*.json`, …). On the first start after upgrading, they are copied into `auth.sqlite` automatically; no QR scan is needed.

- The copy is verified before it is used. If it fails, the service keeps running on the JSON files and logs `WhatsApp auth migration to SQLite failed`.
- A successful run logs `Migrated WhatsApp auth state from multi-file folder to SQLite`.
- The JSON files are left untouched as a rollback. Once the service has run normally for a few days, you can delete them. Keep `auth.sqlite*` and `store.sqlite*`.
- Do not delete `auth.sqlite` while the JSON files are still there: the next start would migrate the old, outdated keys again.

### Chat history and export

| Endpoint | Description |
| --- | --- |
| `GET /api/chats?limit=50&offset=0&q=<search>` | Paginated chat list, optionally filtered by name. |
| `GET /api/chats/:jid/messages?limit=50&offset=0` | Paginated messages for a chat, newest first. |
| `GET /api/export/chat/:jid?include_media=true` | ZIP export of a chat as JSON, optionally with media already downloaded via `download_media` (missing media is not fetched). |

The admin UI's **Chats** tab uses these endpoints.

## Reliability

WhatsApp connections drop from time to time, and Baileys can occasionally end up with a broken session state while the process keeps running. The service recovers on its own instead of waiting for a manual restart:

- **Disconnects** (for example `428 Connection Terminated`, `503`): a watchdog reconnects with the existing session; it escalates to an internal restart if the socket does not come back in time. Credentials are cleared only on a real logout from WhatsApp.
- **Corrupted app state** (`failed to find key … to decode mutation`, `failed to sync state from version`): first a soft resync, then an internal restart if it repeats.
- **Health check**: `/healthz` returns `503` only when the service is stuck beyond the recovery window, so Docker restarts the container only after in-process recovery has had its chance.

The timings are configurable; see [Configuration](#configuration).

## Configuration

Set these in `docker-compose.yml` (or a local `docker-compose.override.yml`).

### Core

| Variable | Default | Description |
| --- | --- | --- |
| `TRANSPORT` | `stdio` (`http` in Docker) | `http` (Streamable HTTP), `sse` (legacy) or `stdio`. |
| `MCP_HTTP_ENABLE_JSON_RESPONSE` | `1` | Return JSON directly from POST `/mcp`. Set `0` for SSE-style responses. |
| `SESSION_DIR` | `./whatsapp-sessions/baileys` | Session directory (keys and, by default, the message database). |
| `DB_PATH` | `<SESSION_DIR>/store.sqlite` | Message database. |
| `MEDIA_DIR` | `./media` | Media files. |
| `SETTINGS_PATH` | `<MEDIA_DIR>/settings.json` | Runtime settings file. |
| `FFMPEG_PATH` | system `ffmpeg` | Used to convert audio for voice messages. |

### Logging

| Variable | Default | Description |
| --- | --- | --- |
| `LOG_LEVEL` | `info` | `fatal`, `error`, `warn`, `info`, `debug` or `trace`. Logs go to `logs/mcp-whatsapp.log`. |
| `BAILEYS_LOG_LEVEL` | `silent` | Log level of the Baileys library. |
| `LOG_MAX_SIZE_MB` | `50` | Rotate a log file when it exceeds this size. |
| `LOG_MAX_FILES` | `5` | Rotated files to keep per log (`.1` … `.N`). |
| `WA_EVENT_LOG` | `0` | Log a summary of every WhatsApp event (debugging, verbose). |
| `WA_EVENT_STREAM` | `0` | Write the raw WhatsApp event stream to a file (debugging, large). |
| `WA_EVENT_STREAM_PATH` | `/app/logs/wa-events.log` | File for the raw event stream. |

### Media and uploads

Initial values for the [runtime settings](#admin-ui-and-runtime-settings).

| Variable | Default | Description |
| --- | --- | --- |
| `MEDIA_PUBLIC_BASE_URL` | — | Public base URL for media links. |
| `UPLOAD_ENABLED` | `true` | Allow uploads. |
| `UPLOAD_MAX_MB` | `50` | Maximum upload size. |
| `UPLOAD_MAX_FILES` | `1` | Files per multipart upload. |
| `REQUIRE_UPLOAD_TOKEN` | `false` | Require an upload token. |
| `UPLOAD_TOKEN` | — | The upload token. |
| `AUTO_DOWNLOAD_MEDIA` | `false` | Download incoming media automatically. |
| `AUTO_DOWNLOAD_MAX_MB` | `50` | Size cap for auto-download (`0` = unlimited). |
| `WA_AUTO_DOWNLOAD_CONCURRENCY` | `3` | Parallel auto-downloads. |
| `WA_AUTO_DOWNLOAD_QUEUE_MAX` | `200` | Queued auto-downloads; the oldest are dropped first when full. |
| `AUTO_SELECT_CONTACT` | `false` | Pick a contact automatically when exactly one match exists. |

### Sending

| Variable | Default | Description |
| --- | --- | --- |
| `WA_SEND_DEDUP_WINDOW_MS` | `45000` | Suppress identical sends to the same chat within this window. |
| `WA_SCHEDULE_MAX_DELAY_MS` | `3600000` | How late a scheduled message may still be sent (e.g. after downtime); later ones are marked missed. |
| `WA_SCHEDULE_TICK_MS` | `30000` | How often scheduled messages are checked. |
| `WA_IDEMPOTENCY_TTL_MS` | `86400000` | How long `idempotency_key` results are kept. |

### Recovery

| Variable | Default | Description |
| --- | --- | --- |
| `WA_DISCONNECT_RECOVERY_DELAY_MS` | `30000` | Wait after a disconnect before the watchdog forces a reconnect. |
| `WA_DISCONNECT_RECOVERY_RESTART_CODES` | `428` | Disconnect codes that escalate straight to an internal restart. |
| `WA_SYNC_RECOVERY_COOLDOWN_MS` | `300000` | Minimum time between automatic app-state recoveries. |
| `WA_SYNC_RECOVERY_WINDOW_MS` | `900000` | Window for counting repeated app-state failures. |
| `WA_SYNC_SOFT_RECOVERY_LIMIT` | `2` | Soft recoveries before escalating to a restart. |
| `WA_RESYNC_RECONNECT` | `1` | Reconnect if a forced resync does not reach the ready state. |
| `WA_RESYNC_RECONNECT_DELAY_MS` | `15000` | Delay before that reconnect. |
| `WA_READINESS_GRACE_MS` | `180000` | How long `/healthz` stays healthy while recovering. |
| `WA_INITIALIZE_TIMEOUT_MS` | `120000` | Deadline for starting the WhatsApp client (`0` disables it). |

### Memory

| Variable | Default | Description |
| --- | --- | --- |
| `WA_MESSAGE_INDEX_MAX` | `20000` | In-memory message index size. |
| `WA_MESSAGE_KEY_INDEX_MAX` | `20000` | In-memory message key index size. |

## Troubleshooting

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

## Development

Requires Node.js 22.

```bash
npm ci
npm run build          # TypeScript → dist/
npm run lint           # ESLint, no warnings allowed
npm run format:check   # Prettier
npm test               # Vitest
```

Smoke test against a running server (default `http://localhost:3003`):

```bash
MCP_BASE_URL=http://localhost:3003 npm run smoke:mcp
```

`make help` lists container and diagnostics shortcuts. CI runs install, build, lint, format check, tests and a Docker build on every push and pull request.

## License

MIT
