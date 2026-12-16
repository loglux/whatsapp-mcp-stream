import type { BinaryNode } from "baileys";

/**
 * A group notification (someone created the group, added or removed a member,
 * renamed it, ...) carries the display name of the person who did it in its
 * `notify` attribute and that person's JID in `participant`. The official
 * WhatsApp Web client stores this name; Baileys builds its message from the
 * notification without it, so the name was lost.
 */
export function groupNotificationAuthorName(
  node: BinaryNode | null | undefined,
): { jid: string; name: string } | null {
  if (!node || node.tag !== "notification") return null;
  const attrs = node.attrs ?? {};
  if (attrs.type !== "w:gp2") return null;
  const name = typeof attrs.notify === "string" ? attrs.notify.trim() : "";
  const jid = typeof attrs.participant === "string" ? attrs.participant : "";
  if (!name || !jid) return null;
  if (jid.endsWith("@g.us") || jid.endsWith("@broadcast")) return null;
  return { jid, name };
}

/** Listens on the socket's websocket and hands over each author name. */
export function attachGroupNotificationNames(
  ws: { on: (event: string, fn: (node: BinaryNode) => void) => void },
  learn: (jid: string, name: string) => void,
): void {
  ws.on("CB:notification,type:w:gp2", (node) => {
    const found = groupNotificationAuthorName(node);
    if (found) learn(found.jid, found.name);
  });
}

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
