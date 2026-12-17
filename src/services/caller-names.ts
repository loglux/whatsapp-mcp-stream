import type { BinaryNode } from "baileys";

/**
 * A call packet carries the display name of the caller in its `notify`
 * attribute and the caller's JID in `from`. The official client stores the
 * name; Baileys builds its call event without it, so a person who only calls
 * stayed without a name. Only the name is read: call audio is never touched.
 */
export function callerName(
  node: BinaryNode | null | undefined,
): { jid: string; name: string } | null {
  if (!node || node.tag !== "call") return null;
  const attrs = node.attrs ?? {};
  const name = typeof attrs.notify === "string" ? attrs.notify.trim() : "";
  const jid = typeof attrs.from === "string" ? attrs.from : "";
  if (!name || !jid) return null;
  if (jid.endsWith("@g.us") || jid.endsWith("@broadcast")) return null;
  return { jid, name };
}

/** Listens for call packets and hands over each caller name. */
export function attachCallerNames(
  ws: { on: (event: string, fn: (node: BinaryNode) => void) => void },
  learn: (jid: string, name: string) => void,
): void {
  ws.on("CB:call", (node) => {
    const found = callerName(node);
    if (found) learn(found.jid, found.name);
  });
}
