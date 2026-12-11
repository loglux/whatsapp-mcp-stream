# Security policy

## Reporting a vulnerability

Please report security problems **privately**, not in a public issue:

**[Report a vulnerability](https://github.com/loglux/whatsapp-mcp-stream/security/advisories/new)** (Security tab → *Report a vulnerability*).

Include what you found, how to reproduce it, the version (`package.json` or the image tag), and, if you have one, a suggested fix. I will reply as soon as I can, usually within a few days, and we can agree on a fix and a disclosure date together. This is a one-person, volunteer project: there is no bounty, but credit in the release notes is welcome if you want it.

## Supported versions

Only the latest release gets fixes. Please check that the problem exists in the latest version before reporting.

## What the server is designed to be

Some things are deliberate, so a report that only points at them is not a vulnerability. See [Security](docs/security.md) for the full picture:

- **No built-in authentication** on `/mcp`, `/admin` and `/api/*`. The server is meant to run on a trusted network, behind an authenticating gateway such as [authmcp-gateway](https://github.com/loglux/authmcp-gateway), and must not be exposed to the internet directly.
- Whoever can reach those endpoints can read your chats and send messages as you. That is the product's purpose, not a flaw.

## What is in scope

Reports that show a way around those assumptions or harm beyond them are very welcome, for example:

- someone **without** access to the endpoints reaching them (path traversal, SSRF, request smuggling, DNS rebinding, missing origin checks);
- an **incoming WhatsApp message** (text, names, polls, files) making the server or an assistant do something the owner did not ask for: code execution, reading other files, sending messages, changing settings, such as the list of chats where an assistant may reply on its own;
- stored data being exposed or altered through the admin UI or the upload and media endpoints;
- secrets (session keys, tokens) leaking through logs, errors or exports;
- vulnerabilities in dependencies that are reachable in this project.

## Handling

I will confirm the report, reproduce it, prepare a fix and release it before details are made public. If the report is valid, you will be credited in the release notes unless you prefer otherwise.
