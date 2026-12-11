/** A group participant as returned by getGroupInfo. */
export interface MentionCandidate {
  id: string;
  phoneNumber?: string | null;
  name?: string | null;
}

export interface ResolvedMention {
  input: string;
  jid: string;
  token: string;
  name: string | null;
}

const userPart = (jid: string) => jid.split("@")[0].split(":")[0];
const digits = (s: string) => s.replace(/\D/g, "");

/**
 * Match each requested mention (a JID, a phone number or an exact display
 * name) to a participant of the group. WhatsApp mentions use the JID under
 * which the person is in the group (a LID in LID groups), and the text
 * must contain "@<user part of that JID>" for the mention to render.
 */
export function resolveMentions(
  participants: MentionCandidate[],
  inputs: string[],
): ResolvedMention[] {
  const resolved: ResolvedMention[] = [];
  for (const raw of inputs) {
    const input = raw.trim().replace(/^@/, "");
    const lower = input.toLowerCase();
    const inputDigits = digits(input);
    const matches = participants.filter((p) => {
      if (p.id.toLowerCase() === lower) return true;
      if (p.phoneNumber && p.phoneNumber.toLowerCase() === lower) return true;
      if (
        inputDigits.length >= 6 &&
        inputDigits === input.replace(/^\+/, "").replace(/[\s-]/g, "") &&
        (userPart(p.id) === inputDigits ||
          (p.phoneNumber && userPart(p.phoneNumber) === inputDigits))
      ) {
        return true;
      }
      return Boolean(p.name && p.name.trim().toLowerCase() === lower);
    });
    if (matches.length === 0) {
      throw new Error(`No group participant matches mention "${raw}"`);
    }
    if (matches.length > 1) {
      throw new Error(
        `Mention "${raw}" matches several participants; use a JID or phone number`,
      );
    }
    const p = matches[0];
    if (!resolved.some((r) => r.jid === p.id)) {
      resolved.push({
        input,
        jid: p.id,
        token: `@${userPart(p.id)}`,
        name: p.name || null,
      });
    }
  }
  return resolved;
}

/**
 * Put the mention tokens into the text: "@<name>" or "@<input>" written by
 * the caller is replaced with the token; mentions not present in the text
 * are added at the start.
 */
export function applyMentionTokens(
  text: string,
  mentions: ResolvedMention[],
): string {
  let out = text;
  const missing: string[] = [];
  for (const m of mentions) {
    if (out.includes(m.token)) continue;
    const aliases = [m.name, m.input].filter(
      (a): a is string => Boolean(a) && a !== m.token.slice(1),
    );
    let replaced = false;
    for (const alias of aliases) {
      const escaped = alias.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      const re = new RegExp(`@${escaped}(?![\\p{L}\\p{N}])`, "iu");
      if (re.test(out)) {
        out = out.replace(re, m.token);
        replaced = true;
        break;
      }
    }
    if (!replaced) missing.push(m.token);
  }
  return missing.length ? `${missing.join(" ")} ${out}` : out;
}
