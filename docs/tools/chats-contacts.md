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

## Group audit

These read group memberships and cross-check them with your contacts and chats.

| Tool | What it finds |
| --- | --- |
| `analyze_group_overlaps` | People who are in several of your groups (`min_shared_groups`, default 2). |
| `find_members_without_direct_chat` | Group members you have never chatted with directly. |
| `find_members_not_in_contacts` | Group members missing from your contacts. |
| `run_group_audit` | All three in one call. |

Common parameters: `group_limit` (200) and `refresh_group_info` (false; `true` fetches fresh member lists from WhatsApp, which is slower).
