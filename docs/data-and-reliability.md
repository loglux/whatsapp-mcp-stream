# Data and reliability

## What is stored where

Everything is stored in Docker volumes, so it survives container rebuilds.

| What | Where | Notes |
| --- | --- | --- |
| Chats, messages, polls, contacts, groups | `<SESSION_DIR>/store.sqlite` (`DB_PATH`) | Kept on logout. |
| Session keys | `<SESSION_DIR>/auth.sqlite` | Removed on logout; linking again needs a QR scan. |
| Media and settings | `MEDIA_DIR` | Downloaded and uploaded files, `settings.json`. |
| Logs | `logs/` | Rotated by size (see [Configuration](configuration.md#logging)). |

The message database keeps text, and for photos, videos, voice notes, documents and stickers also WhatsApp's download key, so the admin chat view and `download_media` can fetch a file on request, also after a restart. View-once media gets no key. Messages received before 1.11.0 have none and can only be fetched until the next restart. WhatsApp removes files from its servers after a while; the phone is then asked to upload them again, which needs the phone online and still holding the file. Turn on auto-download to keep your own copies in `MEDIA_DIR`; they stay there also when the message is later deleted.

## Upgrading from the multi-file auth state

Older versions kept the session keys as many JSON files (`creds.json`, `pre-key-*.json`, `session-*.json`, …). On the first start after upgrading, they are copied into `auth.sqlite` automatically; no QR scan is needed.

- The copy is verified before it is used. If it fails, the service keeps running on the JSON files and logs `WhatsApp auth migration to SQLite failed`.
- A successful run logs `Migrated WhatsApp auth state from multi-file folder to SQLite`.
- The JSON files are left untouched as a short-term rollback. Once the service has run normally for a day or two, delete them and keep only `auth.sqlite*` and `store.sqlite*`. Do not delete `auth.sqlite` while the JSON files are still there: the next start would migrate the old, outdated keys again.

## Backups

The session volume holds both the keys and the message database. A tarball of it is a full backup; `make backup-session` writes one, and `make restore-session FILE=…` restores it. Take one before upgrades that change the database.

## Chat history and export

| Endpoint | Description |
| --- | --- |
| `GET /api/chats?limit=50&offset=0&q=<search>` | Paginated chat list, optionally filtered by name. |
| `GET /api/chats/:jid/messages?limit=50&offset=0` | Paginated messages for a chat, newest first. |
| `GET /api/export/chat/:jid?include_media=true` | ZIP export of a chat as JSON, optionally with media already downloaded via `download_media` (missing media is not fetched). |

The admin UI's **Chats** tab uses these endpoints.

## Recovery

WhatsApp connections drop from time to time, and Baileys can occasionally end up with a broken session state while the process keeps running. The service recovers on its own instead of waiting for a manual restart:

- **Disconnects** (for example `428 Connection Terminated`, `503`): a watchdog reconnects with the existing session; it escalates to an internal restart if the socket does not come back in time. Credentials are cleared only on a real logout from WhatsApp.
- **Corrupted app state** (`failed to find key … to decode mutation`, `failed to sync state from version`): first a soft resync, then an internal restart if it repeats.
- **Health check**: `/healthz` returns `503` only when the service is stuck beyond the recovery window, so Docker restarts the container only after in-process recovery has had its chance.

The timings are configurable; see [Configuration](configuration.md#recovery).

## Duplicate protection

`send_message`, `send_media`, `send_poll` and `send_event` accept an optional `idempotency_key`: repeating a request with the same key returns the original result instead of sending again (kept for 24 hours, `WA_IDEMPOTENCY_TTL_MS`). For `send_message`, `send_poll` and `send_event`, an identical send to the same chat within 45 seconds (`WA_SEND_DEDUP_WINDOW_MS`) is also suppressed without a key. This protects against clients that retry on timeouts. Scheduled messages use their own key per job.

After sending, these tools wait briefly for WhatsApp's server acknowledgement (`WA_SEND_ACK_TIMEOUT_MS`, default 3 s). If WhatsApp rejects the message, the tool returns an error with the code and a short explanation, no idempotency record is stored, and the message is not archived.
