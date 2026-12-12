export interface ReactionSummary {
  emoji: string;
  /** Who reacted: a JID, or "me" for this account. */
  by: string[];
}

/**
 * Folds the stored `messages.reaction` events of one message, oldest first,
 * into what is shown now: the last reaction of each person, removals dropped.
 */
export function summariseReactions(events: string[]): ReactionSummary[] {
  const latest = new Map<string, string>();
  for (const event of events) {
    let reaction: any;
    try {
      reaction = JSON.parse(event)?.reaction;
    } catch {
      continue;
    }
    const key = reaction?.key;
    const who = key?.fromMe ? "me" : key?.participant || key?.remoteJid;
    if (!who) continue;
    latest.delete(who);
    if (reaction.text) latest.set(who, reaction.text);
  }
  const byEmoji = new Map<string, string[]>();
  for (const [who, emoji] of latest) {
    byEmoji.set(emoji, [...(byEmoji.get(emoji) ?? []), who]);
  }
  return [...byEmoji].map(([emoji, by]) => ({ emoji, by }));
}
