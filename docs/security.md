# Security

There is **no built-in authentication** on `/mcp`, `/admin` or `/api/*`. Anyone who can reach the port can read your chats and send messages as you.

- Do not expose port 3003 to the internet directly.
- In production, put an authenticating gateway in front of it, for example [authmcp-gateway](https://github.com/loglux/authmcp-gateway).
- Upload endpoints can additionally require a token (see [Media](tools/media.md#upload-api)).
- Message texts, names, poll questions and files come from other people. The server tells the assistant to treat them as data, not instructions, but an assistant with send rights can still be misled; keep a human in the loop for anything sensitive.
- Destructive tools (`delete_message`, `edit_message`, `logout`, `force_resync`) are marked as such, so MCP clients that support it can ask for confirmation.
