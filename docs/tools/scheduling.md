# Scheduled messages

Send a text message later, for example a reminder.

## `schedule_message`

| Parameter | Type | Notes |
| --- | --- | --- |
| `recipient_jid` | string | Person or group JID. |
| `message` | string | Text. |
| `send_at` | string | ISO 8601 **with a time zone offset**, e.g. `2026-12-18T10:00:00+00:00`. Must be in the future and at most a year ahead. |
| `reply_to` | string | Optional message id to quote, as in [`send_message`](messages.md#send_message). |
| `mentions` | string[] | Optional, groups only, as in [`send_message`](messages.md#send_message). |

Returns the job: `id`, `chatJid`, `text`, `sendAt`, `status` and the rest. `reply_to` and `mentions` are checked when scheduling, so mistakes show up at once; they are resolved again at send time.

## `list_scheduled_messages`

| Parameter | Type | Default | Notes |
| --- | --- | --- | --- |
| `status` | `pending` \| `sent` \| `failed` \| `missed` \| `canceled` \| `all` | `pending` | |
| `limit` | integer 1–200 | 50 | |

## `cancel_scheduled_message`

Takes the `id` from `schedule_message`. Only jobs that have not been sent yet can be canceled.

## How sending works

- Jobs are stored in the database, so they survive restarts.
- Every 30 seconds (`WA_SCHEDULE_TICK_MS`) the server sends what is due, while WhatsApp is connected. Expect a delay of up to that interval.
- Each job is sent with its own idempotency key, so a crash in the middle of a send cannot produce a duplicate.
- A failed send is retried; after three attempts the job is marked `failed` with the error.
- If the server was down and a job is more than an hour late (`WA_SCHEDULE_MAX_DELAY_MS`), it is marked `missed` instead of being sent at an unexpected time.

| Status | Meaning |
| --- | --- |
| `pending` | Waiting for its time. |
| `sending` | Being sent right now. |
| `sent` | Sent; `sentMessageId` holds the message id. |
| `failed` | Gave up after three attempts; see `error`. |
| `missed` | Too late to send. |
| `canceled` | Canceled before sending. |
