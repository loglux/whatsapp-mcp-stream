# Messages

Reading, searching, sending, replying, mentioning, reacting, editing, deleting and marking chats read.

Message ids have the form `<chat_jid>:<message_key_id>`, for example `120363000000000000@g.us:3EB0C299265A75570EB303`. Take them from `list_messages`, `search_messages`, `get_unread_digest` or the result of a send; pass them unchanged.

## Reading

### `list_messages`

Recent messages from one chat, newest first.

| Parameter | Type | Default | Notes |
| --- | --- | --- | --- |
| `chat_id` | string | required | Chat JID. |
| `limit` | integer | 50 | |
| `include_media` | boolean | false | Also fetch metadata (and optionally data) for media messages. |
| `include_full_data` | boolean | false | With `include_media`, include base64 data. |
| `media_limit` | integer | 5 | Max media messages to enrich per call. |

Each message has `id`, `body` (text, caption, poll question or event title), `from`, `to`, `timestamp` (milliseconds), `fromMe`, `hasMedia` and `type` (for example `conversation`, `imageMessage`, `pollCreationMessage`, `eventMessage`).

### `search_messages`

Search stored messages by text.

| Parameter | Type | Default | Notes |
| --- | --- | --- | --- |
| `query` | string | required | |
| `chat_id` | string | — | Limit to one chat. |
| `limit` | integer | 20 | |

### `get_message_by_id`, `get_message_context`, `get_last_interaction`

- `get_message_by_id(message_id)`: one message.
- `get_message_context(message_id, limit = 20)`: recent messages around a message in its chat.
- `get_last_interaction(jid)`: the latest message with a person or group.

### `get_unread_digest`

"What's new" in one call: chats with unread messages, or marked unread by hand, newest first.

| Parameter | Type | Default | Notes |
| --- | --- | --- | --- |
| `max_chats` | integer 1–100 | 20 | |
| `messages_per_chat` | integer 1–20 | 5 | |

Returns `totalChats` and `chats[]`, each with `id`, `name`, `isGroup`, `unreadCount` (a number, or `null` when the chat was only marked unread), `markedUnread`, `timestamp` and `messages[]` (incoming only, oldest first, each with `senderName`). Poll votes, reactions and protocol messages are left out. LID and phone-number aliases of the same chat are merged.

Unread counts follow WhatsApp's own state: new messages add up, reading the chat on any device resets the count, and "Mark as unread" on the phone shows up as `markedUnread`.

## Sending

### `send_message`

| Parameter | Type | Default | Notes |
| --- | --- | --- | --- |
| `recipient_jid` | string | required | Person or group JID. |
| `message` | string | required | Text. |
| `reply_to` | string | — | Message id to quote. Must be in the same chat. |
| `mentions` | string[] (1–50) | — | Groups only. People to @mention: a participant JID, a phone number, or their exact name as shown by `get_group_info`. |
| `idempotency_key` | string (≤200) | — | See [duplicate protection](../data-and-reliability.md#duplicate-protection). |

Returns `messageId`, `timestamp`, `deduplicated`, `replyTo`, `mentions`.

**Quoted replies.** The quoted message is taken from memory, or rebuilt from the database for older messages (the preview then shows the stored text or caption). A message from another chat is refused before anything is sent.

**Mentions.** Each entry is matched to the person's JID in the group (a LID in LID-addressed groups). Write `@Name` in the text where the mention should appear; the server replaces it with a real mention, which WhatsApp shows with the name from the reader's contacts. Mentions not found in the text are added at the start. Unknown or ambiguous names are refused before sending.

```json
{
  "recipient_jid": "120363000000000000@g.us",
  "message": "@Dmitry, are you coming on Saturday?",
  "mentions": ["Dmitry"]
}
```

### `send_reaction`

| Parameter | Type | Notes |
| --- | --- | --- |
| `chat_jid` | string | Chat the message is in. |
| `message_id` | string | Message to react to. |
| `emoji` | string | One emoji (composed ones like 👍🏽 or 🇬🇧 work). An empty string removes your reaction. |

A new reaction replaces your previous one on that message, so repeating the call is harmless. Plain text is refused, because WhatsApp would silently not show it.

## Changing your own messages

### `edit_message`

| Parameter | Type | Notes |
| --- | --- | --- |
| `chat_jid` | string | |
| `message_id` | string | Your own text message. |
| `new_text` | string | |

Limits (refused up front, since WhatsApp apps would silently ignore them otherwise): your own messages only, text messages only (not polls, photos or captions), within **15 minutes** of sending. Recipients see the message marked as edited. The stored copy is updated at once.

### `delete_message`

| Parameter | Type | Notes |
| --- | --- | --- |
| `chat_jid` | string | |
| `message_id` | string | Your own message, any type. |

Deletes the message **for everyone**; recipients see "This message was deleted". **Cannot be undone.** Allowed for your own messages within about **2.5 days** of sending. The message is also removed from the local archive (for a poll, together with its votes). The tool is marked destructive, so MCP clients can ask for confirmation.

## Marking read

### `mark_read`

| Parameter | Type | Notes |
| --- | --- | --- |
| `chat_jid` | string | |
| `message_ids` | string[] (1–100) | Optional. Without it, the latest 20 messages of the chat are used. |

Does two things:

1. Sends read receipts for incoming messages. Senders see blue ticks only if read receipts are enabled in your WhatsApp privacy settings.
2. Clears the unread mark on all your devices (phone, WhatsApp Web).

Returns `receiptsSent`, `chatMarkedRead` and `chatMarkError`. The second step is best effort: if it fails, the receipts were still sent and the tool reports the reason instead of failing.
