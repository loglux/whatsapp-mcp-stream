# Documentation

For people setting up and using whatsapp-mcp-stream. The same pages are served to the assistant as MCP resources (`docs://workflows`, `docs://tools/polls`, …), so both read the same text.

## Start here

- [Getting started](getting-started.md): run the server, link WhatsApp, connect an MCP client.
- [Claude Code channel](channel.md): an always-on assistant that is woken by new messages (ready-made config files in `examples/claude-code-channel/`).
- [Workflows](workflows.md): what you can ask an assistant, and which tools it uses.

## Tool reference

| Page | Tools |
| --- | --- |
| [Messages](tools/messages.md) | `list_messages`, `search_messages`, `get_message_by_id`, `get_message_context`, `get_last_interaction`, `get_unread_digest`, `send_message` (with `reply_to` and `mentions`), `send_reaction`, `edit_message`, `delete_message`, `mark_read` |
| [Scheduled messages](tools/scheduling.md) | `schedule_message`, `list_scheduled_messages`, `cancel_scheduled_message` |
| [Polls](tools/polls.md) | `send_poll`, `get_poll_results` |
| [Events](tools/events.md) | `send_event`, `get_event_responses` |
| [Media](tools/media.md) | `send_media`, `stage_media`, `download_media`, upload API |
| [Chats and contacts](tools/chats-contacts.md) | `list_chats`, `list_groups`, `list_system_chats`, `get_chat_by_id`, `get_chat_by_contact`, `get_direct_chat_by_contact_number`, `search_contacts`, `resolve_contact`, `get_contact_by_id`, `get_profile_pic`, `get_group_info`, group audit tools |
| [Notifications](tools/notifications.md) | `/api/events` stream, `get_notification_settings`, `update_notification_settings` |
| [Account](tools/account.md) | `get_qr_code`, `check_auth_status`, `logout`, `force_resync`, `ping` |

## Running it

- [Configuration](configuration.md): environment variables and admin UI settings.
- [Data and reliability](data-and-reliability.md): what is stored where, backups, recovery, duplicate protection.
- [Security](security.md)
- [Troubleshooting](troubleshooting.md)
