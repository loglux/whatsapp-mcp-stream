# Configuration

Set these in `docker-compose.yml` (or a local `docker-compose.override.yml`).

## Core

| Variable | Default | Description |
| --- | --- | --- |
| `TRANSPORT` | `stdio` (`http` in Docker) | `http` (Streamable HTTP), `sse` (legacy) or `stdio`. |
| `MCP_HTTP_ENABLE_JSON_RESPONSE` | `1` | Return JSON directly from POST `/mcp`. Set `0` for SSE-style responses. |
| `MCP_SERVE_2026` | `1` | Also serve MCP protocol 2026-07-28 on `/mcp` (requests without `initialize` or a session). Clients on 2025-03-26 to 2025-11-25 are served as before either way. Set `0` to serve only those older revisions. |
| `ALLOWED_HOSTS` | — | Extra host names (comma-separated) under which the admin UI, API and `/media` may be opened, for example a reverse proxy's domain. Names of the local network and IP addresses always work. `*` turns the Host and Origin checks off. See [Security](security.md). |
| `SESSION_DIR` | `./whatsapp-sessions/baileys` | Session directory (keys and, by default, the message database). |
| `DB_PATH` | `<SESSION_DIR>/store.sqlite` | Message database. |
| `MEDIA_DIR` | `./media` | Media files. |
| `NOTIFICATIONS_PATH` | `<SESSION_DIR>/config/notifications.json` | Notification filters (see [Notifications](tools/notifications.md)). |
| `SETTINGS_PATH` | `<SESSION_DIR>/config/settings.json` | Runtime settings file. Older versions kept it in `MEDIA_DIR`; it is moved on start. |
| `FILES_DIR` | `/app/files` | Folder besides `MEDIA_DIR` that `media_path` may point into. |
| `MEDIA_FETCH_MAX_MB` | `64` | Largest download for `media_url`. |
| `MEDIA_FETCH_ALLOWED_HOSTS` | — | Comma-separated host names `media_url` may reach even if they resolve to private addresses. |
| `MEDIA_FETCH_ALLOW_PRIVATE` | `0` | Set `1` to let `media_url` reach private addresses. |
| `FFMPEG_PATH` | system `ffmpeg` | Used to convert audio for voice messages. |

## Logging

| Variable | Default | Description |
| --- | --- | --- |
| `LOG_LEVEL` | `info` | `fatal`, `error`, `warn`, `info`, `debug` or `trace`. Logs go to `logs/mcp-whatsapp.log`. |
| `BAILEYS_LOG_LEVEL` | `silent` | Log level of the Baileys library. |
| `LOG_MAX_SIZE_MB` | `50` | Rotate a log file when it exceeds this size. |
| `LOG_MAX_FILES` | `5` | Rotated files to keep per log (`.1` … `.N`). |
| `WA_EVENT_LOG` | `0` | Log a summary of every WhatsApp event (debugging, verbose). |
| `WA_EVENT_STREAM` | `0` | Write the raw WhatsApp event stream to a file (debugging, large). |
| `WA_EVENT_STREAM_PATH` | `/app/logs/wa-events.log` | File for the raw event stream. |
| `WA_RAW_STANZA_LOG` | `0` | Write the packets WhatsApp sends about groups, participants and notifications to a file exactly as received, before Baileys parses them (debugging). Message packets are never written. |
| `WA_RAW_STANZA_PATH` | `/app/logs/wa-stanzas.log` | File for the raw packets. |

## Media and uploads

Initial values for the [runtime settings](#admin-ui-runtime-settings).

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

## Sending

| Variable | Default | Description |
| --- | --- | --- |
| `WA_SEND_DEDUP_WINDOW_MS` | `45000` | Suppress identical sends to the same chat within this window. |
| `WA_SCHEDULE_MAX_DELAY_MS` | `3600000` | How late a scheduled message may still be sent (e.g. after downtime); later ones are marked missed. |
| `WA_SCHEDULE_TICK_MS` | `30000` | How often scheduled messages are checked. |
| `WA_SEND_ACK_TIMEOUT_MS` | `3000` | How long a send waits for WhatsApp's server acknowledgement. A rejected message fails with the reason; no answer in time counts as sent. `0` disables the wait. |
| `WA_IDEMPOTENCY_TTL_MS` | `86400000` | How long `idempotency_key` results are kept. |

## Recovery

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

## Memory

| Variable | Default | Description |
| --- | --- | --- |
| `WA_MESSAGE_INDEX_MAX` | `20000` | In-memory message index size. |
| `WA_MESSAGE_KEY_INDEX_MAX` | `20000` | In-memory message key index size. |

## Admin UI runtime settings

![Admin UI](../screenshots/wamcpstream.png)
*Admin console with QR linking, status, runtime settings, chat history viewer and export.*

Runtime settings are edited in the admin UI and saved to `SETTINGS_PATH` (default `SESSION_DIR/config/settings.json`). Environment variables only set the initial values; saved settings take precedence.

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
