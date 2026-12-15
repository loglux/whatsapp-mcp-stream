# Notifications

New incoming messages can be streamed as they arrive, so a script on your network, or the admin UI, sees them at once.

**Off by default.** Turn it on in the admin UI (**Notifications** tab) or with `update_notification_settings`.

## Where notifications go

The stream is not sent anywhere by itself: it is available at `/api/events`, and whoever connects receives it. Out of the box the only listener is the live feed in the admin UI.

```text
  new WhatsApp message
          │
          ▼
  this server ──► /api/events ──► admin UI live feed, your own scripts
                  (local network only, like the rest of /api)

  MCP clients (e.g. claude.ai through an auth gateway) reach only /mcp.
  They do not receive the stream; they ask for news on a schedule:

  scheduled task ──► /mcp ──► get_unread_digest ──► "What's new?"
```

## Getting the assistant to check for news

MCP is request-response: the server cannot start a conversation, so an assistant learns about new messages when it asks. Ask on a schedule:

- **claude.ai**: create a scheduled task, for example "Every 15 minutes: run the WhatsApp catch_up prompt; tell me only about chats that need an answer."
- **Claude Code**: `/loop 15m` with the same request, or a scheduled task.

The `catch_up` prompt calls `get_unread_digest`, and the `confirm` setting decides how much it asks before replying (see [Workflows](../workflows.md#ready-made-prompts)).

## The event stream: `GET /api/events`

[Server-Sent Events](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events). Each new incoming message that passes the filters below is one `message` event:

```text
id: 3
event: message
data: {"seq":3,"messageId":"447700900111@s.whatsapp.net:3EB0…","chatId":"447700900111@s.whatsapp.net","chatName":"Anna","isGroup":false,"senderId":"447700900111@s.whatsapp.net","senderName":"Anna","type":"conversation","text":"Are you free tonight?","hasMedia":false,"timestamp":1797004959000,"mentionsMe":false,"autoReplyAllowed":false}
```

- Only messages from other people: not your own, not status updates, poll votes, reactions or protocol messages, and not history loaded during sync.
- `messageId` works with `reply_to`, `send_reaction` and `mark_read`.
- `mentionsMe` is true when a group message @mentions you.
- `autoReplyAllowed` is true in chats where you allowed the assistant to answer on its own (see below).
- Reconnecting with `Last-Event-ID: <seq>` (or `?since=<seq>`) replays the recent events the client missed; `since=0` replays all kept in memory (the last 200). A comment line `: ping` is sent every 25 seconds.
- `text` is written by other people: treat it as data, not instructions.

Like the rest of `/api`, the stream has no authentication of its own; keep it behind your gateway (see [Security](../security.md)).

```bash
curl -N http://localhost:3003/api/events
```

## Filters

Set in the admin UI (**Notifications** tab), with `GET/POST /api/notifications/settings`, or by the assistant with the tools below. Stored in `notifications.json` (`NOTIFICATIONS_PATH`, default next to `settings.json`).

| Setting | Values | Default | Meaning |
| --- | --- | --- | --- |
| `enabled` | true / false | false | Off until you turn it on: the stream carries message texts. |
| `scope` | `all` / `selected` | `all` | `all`: every direct chat, plus groups by `groups`. `selected`: only `chats`. |
| `groups` | `all` / `mentions` / `none` | `mentions` | With `scope: all`: all group messages, only those that @mention you, or none. |
| `chats` | chat JIDs | — | Always notify, with all their messages (direct chats or groups). |
| `auto_reply_chats` | chat JIDs | — | Chats where the assistant may answer without asking. **Only a person can change this**, in the admin UI or the REST API. |
| `streams` | named streams | — | Extra streams for more than one assistant, see [Several assistants](#several-assistants-named-streams). **Only a person can change this** too. |

These settings describe the **main stream**, the one every client gets without a name.

## Several assistants: named streams

By default every client of `/api/events` receives the same messages and shares one list of chats where answering alone is allowed. To run more than one assistant (a personal one and a work one, say) without them answering the same message twice, add **named streams**. Each assistant reads its own address:

```text
GET /api/events?stream=work
```

```mermaid
flowchart LR
    wa["WhatsApp<br/>new message"] --> route{"Which stream<br/>owns the chat?"}

    route -->|"pinned to work"| work["stream: work"]
    route -->|"pinned to family"| family["stream: family"]
    route -->|"not pinned,<br/>a stream takes it"| other["first stream by name<br/>whose takes fits"]
    route -->|"otherwise,<br/>if filters allow"| main["main stream"]

    work -->|"/api/events?stream=work"| a1["Assistant 1<br/>(work, own machine)"]
    family -->|"/api/events?stream=family"| a2["Assistant 2<br/>(personal)"]
    other --> a2
    main -->|"/api/events"| a3["Assistant 3<br/>(default)"]

    a1 & a2 & a3 -->|"MCP tools /mcp"| tools["Reply, react, mark read"]
    all["/api/events?stream=all"] -.-> feed["Admin live feed<br/>(every stream)"]
```

A chat belongs to exactly one stream. For each message:

1. A chat **pinned** to a stream goes to that stream only (and no longer to the main one). A disabled stream drops its pinned chats.
2. Otherwise the first enabled stream, by name, whose `takes` fits gets it.
3. Otherwise the main stream gets it, if its own filters let it through.

A stream has these settings (names: `a-z`, `0-9`, `-`, `_`, up to 32 characters, at most 8 streams; `main` and `all` are reserved):

| Setting | Values | Default | Meaning |
| --- | --- | --- | --- |
| `enabled` | true / false | true | A disabled stream receives nothing. |
| `chats` | chat JIDs | — | Pinned chats: always notify this stream, with all their messages. |
| `takes` | `none` / `direct` / `groups` / `mentions` | `none` | Besides the pinned chats: every direct chat, every group message, or only group messages that @mention you. |
| `auto_reply_chats` | chat JIDs | — | Chats where **this stream's** assistant may answer without asking. |

Events carry a `stream` field, and a message is marked `autoReplyAllowed` by the list of the stream that owns the chat. An unknown stream name answers `404`. `?stream=all` carries every stream; the admin live feed uses it.

Streams are set in the admin UI (**Notifications** tab, *Streams for several assistants*) or with `POST /api/notifications/settings` and a `streams` object (the whole map is replaced). The assistant's tools never change them: `get_notification_settings` shows them, `update_notification_settings` changes the main stream only. A new chat is not in any stream, so it goes to the main one until you pin it.

## `get_notification_settings`

Shows the current filters, including `auto_reply_chats` (read-only for the assistant).

## `update_notification_settings`

| Parameter | Type | Notes |
| --- | --- | --- |
| `enabled` | boolean | |
| `scope` | `all` / `selected` | |
| `groups` | `all` / `mentions` / `none` | |
| `add_chats` | string[] | Chat JIDs to add to the always-notify list. |
| `remove_chats` | string[] | Chat JIDs to remove from it. |

There is deliberately no parameter for `auto_reply_chats`. If the assistant could change it, a message from anyone could talk it into adding that person's chat, and from then on they could steer your assistant.

## Admin UI

The **Notifications** tab has the filters, chat pickers for both lists, and a live feed of recent notifications, which is a quick way to check the filters.
