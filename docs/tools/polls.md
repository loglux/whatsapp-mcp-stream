# Polls

`send_poll` posts a poll; `get_poll_results` reads the votes back.

![A poll in a group chat and what get_poll_results returns for it](../../screenshots/polls.svg)

## `send_poll`

| Parameter | Type | Default | Notes |
| --- | --- | --- | --- |
| `recipient_jid` | string | required | Person or group JID. |
| `question` | string (≤255) | required | |
| `options` | string[] (2–12) | required | Each unique. |
| `allow_multiple_answers` | boolean | `true` | `false` means one answer per voter. |
| `max_answers` | integer 1–12 | — | "Select up to N"; overrides `allow_multiple_answers`. Must not exceed the number of options. |
| `anonymous` | boolean | `false` | WhatsApp hides who voted for what. |
| `allow_add_option` | boolean | `false` | Participants may add options (mobile apps; WhatsApp Web does not show the button yet). |
| `ends_at` | string | — | When voting closes, ISO 8601 with a time zone offset. Must be in the future. |
| `idempotency_key` | string | — | See [duplicate protection](../data-and-reliability.md#duplicate-protection). |

Returns `messageId`; keep it for `get_poll_results`.

```jsonc
{
  "recipient_jid": "120363000000000000@g.us",
  "question": "Which days suit you?",
  "options": ["Friday", "Saturday", "Sunday"],
  "max_answers": 2,
  "ends_at": "2026-12-18T18:00:00+00:00"
}
```

![Three kinds of polls: anonymous, limited to two answers, and open to added options](../../screenshots/poll-types.svg)

Notes on the settings:

- `ends_at`: the apps show "Ends in …" and then "Poll ended", and stop voting. The WhatsApp apps cannot set an end time themselves yet, but they display one sent by this server.
- WhatsApp does not accept polls with these extra settings in the "Message yourself" chat (error 479); use a real chat.
- A poll cannot be edited after sending, so check single or multiple choice before sending.

## `get_poll_results`

| Parameter | Type | Notes |
| --- | --- | --- |
| `chat_id` | string | Chat the poll is in. |
| `message_id` | string | The poll's message id. |
| `voter` | string | Optional: a contact name or JID, to see one person's choice. |

Returns the question, `options[]` with `count` and `voters` (names; not for anonymous polls), `distinctVoters`, `maxAnswers`, `endsAt`, `closed`, `rejectedVotes`, and, with `voter`, that person's status and selections.

- Votes are decrypted as they arrive and stored, so results can be read without a live connection.
- Each voter's latest selection counts; changing or withdrawing a vote updates the tally.
- Added options appear with `"added": true`.
- **Protection:** a vote with more selections than `max_answers`, or one that arrives after `ends_at` (for example from a modified client), is not counted and is reported in `rejectedVotes` (voter status `over_limit` or `after_end`).
- For anonymous polls only counts are returned, without voter identities.
- Only polls and votes seen by this server are included; votes cast while it was offline may be missing.
