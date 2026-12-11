# Events

A WhatsApp event is a meeting with a date that people answer: going, not going or maybe.

## `send_event`

| Parameter | Type | Default | Notes |
| --- | --- | --- | --- |
| `recipient_jid` | string | required | Person or group JID. |
| `name` | string (≤255) | required | Title. |
| `start` | string | required | ISO 8601 **with a time zone offset**, e.g. `2026-12-12T09:00:00+00:00`. |
| `end` | string | — | Same format; must be after `start`. |
| `description` | string (≤2048) | — | |
| `location` | string (≤512) | — | A place name or address. |
| `allow_extra_guests` | boolean | `false` | Let people say they bring others. |
| `idempotency_key` | string | — | See [duplicate protection](../data-and-reliability.md#duplicate-protection). |

Returns `messageId`, `start`, `end`. The time zone offset is required so the event cannot shift by the server's own time zone.

## `get_event_responses`

| Parameter | Type | Notes |
| --- | --- | --- |
| `chat_id` | string | Chat the event is in. |
| `message_id` | string | The event's message id. |

Returns the event (`name`, `description`, `start`, `end`, `location`, `canceled`, `extraGuestsAllowed`), `counts` (`going`, `extraGuests`, `not_going`, `maybe`) and `responses` with names.

- Each person's latest answer counts, across LID and phone-number aliases and restarts.
- Like in WhatsApp, the organizer counts as going (marked `organizer: true`). The organizer cannot answer their own event in the apps.
- Only answers seen by this server are counted.
