# Chats and contacts

## Chats

| Tool | Parameters | Returns |
| --- | --- | --- |
| `list_chats` | `limit` (20), `include_last_message` (true) | People and groups, most recent first, with JIDs, names, unread counts and the last message. |
| `list_groups` | `limit` (20), `include_last_message` (true) | Groups only. |
| `list_system_chats` | `limit` (20) | Status and protocol chats, usually not needed. |
| `get_chat_by_id` | `jid` | One chat. |
| `get_chat_by_contact` | `query`, `max_candidates` (5) | Finds a contact by name or number and returns their chat. |
| `get_direct_chat_by_contact_number` | `phone_number` | Direct chat JID for a number; less reliable than a known JID. |

## Contacts

| Tool | Parameters | Returns |
| --- | --- | --- |
| `search_contacts` | `query` | Contacts matching a name or number. |
| `resolve_contact` | `query`, `limit` (5) | Best matches for a name or number. |
| `get_contact_by_id` | `jid` | One contact, with LID and phone aliases merged. |
| `get_profile_pic` | `jid` | Profile picture URL of a person or group. |
| `get_group_info` | `group_jid` | Group name, description and participants (`id`, `phoneNumber`, `name`, `admin`). Use the names here for [mentions](messages.md#send_message). |

Group names are loaded when the server connects and kept up to date when groups are renamed.

### Names of group members

`get_group_info` can only show a participant's name when the server has learned it. WhatsApp does not send these names when a group is listed; a profile name (the one shown with a `~` in the official apps) reaches the server in two ways:

- from a message or reaction that person sends, or from a group change they make (adding or removing a member, renaming the group); the name is part of the packet, and
- from the list of names your phone sends to a linked device when the device is first linked.

So a member who has not written anything since you linked the server may show only a phone number, even when the official apps show a name. This is a limit of the protocol as far as is known, not a missing lookup: the request the official apps use to open "Group info" returns no names either. A person's name appears as soon as they write. Setting `WA_RAW_STANZA_LOG=1` (see [configuration](../configuration.md)) records the raw group packets if you want to check what WhatsApp sent.

## Group audit

These read group memberships and cross-check them with your contacts and chats.

| Tool | What it finds |
| --- | --- |
| `analyze_group_overlaps` | People who are in several of your groups (`min_shared_groups`, default 2). |
| `find_members_without_direct_chat` | Group members you have never chatted with directly. |
| `find_members_not_in_contacts` | Group members missing from your contacts. |
| `run_group_audit` | All three in one call. |

Common parameters: `group_limit` (200) and `refresh_group_info` (false; `true` fetches fresh member lists from WhatsApp, which is slower).
