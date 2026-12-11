#!/usr/bin/env sh
# Start the WhatsApp assistant (Claude Code with the channel) in a tmux
# session, so it keeps running when you close the terminal.
#
# Put .mcp.json (from .mcp.json.example) and CLAUDE.md (from CLAUDE.md.example)
# next to this script, then run it from anywhere.
set -eu

SESSION="${SESSION:-whatsapp-assistant}"
DIR="$(cd "$(dirname "$0")" && pwd)"

if [ ! -f "$DIR/.mcp.json" ]; then
  echo "Missing $DIR/.mcp.json (copy .mcp.json.example and fill in the server address)." >&2
  exit 1
fi
if ! command -v tmux >/dev/null 2>&1; then
  echo "tmux is not installed. Run in a normal terminal instead:" >&2
  echo "  cd $DIR && claude --dangerously-load-development-channels server:whatsapp-channel" >&2
  exit 1
fi
if tmux has-session -t "$SESSION" 2>/dev/null; then
  echo "Already running. Attach with: tmux attach -t $SESSION"
  exit 0
fi

tmux new-session -d -s "$SESSION" -c "$DIR" \
  "claude --dangerously-load-development-channels server:whatsapp-channel"
echo "Started in tmux session '$SESSION'."
echo "Attach:  tmux attach -t $SESSION      Detach: Ctrl+b, then d"
echo "The first start asks you to trust the folder and to confirm the channel flag: answer those yourself."
