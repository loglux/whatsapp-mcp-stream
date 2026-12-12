# Security

There is **no built-in authentication** on `/mcp`, `/admin` or `/api/*`. Anyone who can reach the port can read your chats and send messages as you.

- Do not expose port 3003 to the internet directly.
- In production, put an authenticating gateway in front of it, for example [authmcp-gateway](https://github.com/loglux/authmcp-gateway).
- Web pages open in your browser are kept out, even on a local network:
  - State-changing requests whose `Origin` does not match `Host` are refused (cross-site requests).
  - The `Host` name must be an IP address, `localhost`, a single-label name (`nas`, a Docker service name), a `.local`, `.lan`, `.home.arpa`, `.internal` or `.localhost` name, the host of the public media URL, or one listed in `ALLOWED_HOSTS` (DNS rebinding). On `/mcp` this applies only to requests sent by a browser.
  - This is not authentication: any program or person that can reach the port still has full access.
- Upload endpoints can additionally require a token (see [Media](tools/media.md#upload-api)).
- Message texts, names, poll questions and files come from other people. The server tells the assistant to treat them as data, not instructions, but an assistant with send rights can still be misled; keep a human in the loop for anything sensitive.
- What the assistant asks the server to fetch or read is limited, because those arguments can be steered by text in an incoming message:
  - `media_url` (in `send_media` and `stage_media`) must be a public `http(s)` address. Loopback, private, link-local (cloud metadata) and similar addresses are refused for the request and for every redirect, downloads time out and are size-limited (`MEDIA_FETCH_MAX_MB`, default 64). To allow your own internal hosts, set `MEDIA_FETCH_ALLOWED_HOSTS` (exact host names) or `MEDIA_FETCH_ALLOW_PRIVATE=1`.
  - `media_path` must point to a file inside the media folder (`MEDIA_DIR`) or the files folder (`FILES_DIR`, default `/app/files`). Symlinks that leave those folders and the runtime configuration files are refused.
  - `/media` serves staged and downloaded files with `nosniff` and a sandboxing policy, HTML/SVG/XML/JS as downloads, and never serves `settings.json` or `notifications.json`. These now live in `<SESSION_DIR>/config/` (files left in `MEDIA_DIR` by older versions are moved there on start).
- Destructive tools (`delete_message`, `edit_message`, `logout`, `force_resync`) are marked as such, so MCP clients that support it can ask for confirmation.
