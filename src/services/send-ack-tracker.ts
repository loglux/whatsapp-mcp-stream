/**
 * Watches WhatsApp's server acknowledgements for sent messages. The server
 * answers every message stanza with an `ack` node; a rejected message carries
 * an `error` code (e.g. 479). Baileys reports such rejections only as a later
 * status update, after sendMessage has already resolved, so a send looked
 * successful even when WhatsApp refused it. This tracker lets a send wait
 * briefly for the ack and fail honestly.
 *
 * Acks are matched by message id. Acks that arrive before the waiter (the
 * ack can beat the sendMessage promise) are kept for a short while.
 */
export type AckOutcome =
  | { ok: true }
  | { ok: false; code: string }
  | { ok: null }; // no ack within the timeout

const KEEP_MS = 60_000;

export class SendAckTracker {
  private readonly acks = new Map<
    string,
    { error: string | null; at: number }
  >();
  private readonly waiters = new Map<string, (outcome: AckOutcome) => void>();
  private readonly rejected = new Map<string, number>();

  constructor(private readonly now: () => number = Date.now) {}

  /** Feed an `ack` node with class "message" from the socket. */
  observe(node: { attrs?: Record<string, string | undefined> } | undefined) {
    const id = node?.attrs?.id;
    if (!id) return;
    const error = node?.attrs?.error || null;
    if (error) {
      this.prune();
      this.rejected.set(id, this.now());
    }
    const waiter = this.waiters.get(id);
    if (waiter) {
      this.waiters.delete(id);
      waiter(error ? { ok: false, code: error } : { ok: true });
      return;
    }
    this.prune();
    this.acks.set(id, { error, at: this.now() });
  }

  /** Wait up to timeoutMs for the server's answer to message `id`. */
  waitFor(id: string, timeoutMs: number): Promise<AckOutcome> {
    const seen = this.acks.get(id);
    if (seen) {
      this.acks.delete(id);
      return Promise.resolve(
        seen.error ? { ok: false, code: seen.error } : { ok: true },
      );
    }
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        if (this.waiters.get(id) === done) this.waiters.delete(id);
        resolve({ ok: null });
      }, timeoutMs);
      timer.unref?.();
      const done = (outcome: AckOutcome) => {
        clearTimeout(timer);
        resolve(outcome);
      };
      this.waiters.set(id, done);
    });
  }

  /** Whether WhatsApp rejected message `id` in the last minute. */
  wasRejected(id: string | null | undefined): boolean {
    return Boolean(id && this.rejected.has(id));
  }

  private prune() {
    const cutoff = this.now() - KEEP_MS;
    for (const [id, ack] of this.acks) {
      if (ack.at < cutoff) this.acks.delete(id);
    }
    for (const [id, at] of this.rejected) {
      if (at < cutoff) this.rejected.delete(id);
    }
  }
}

/** A readable reason for a WhatsApp server error code. */
export function describeRejection(code: string): string {
  switch (code) {
    case "479":
      return 'WhatsApp rejected the message (error 479): this kind of message is not accepted in this chat. For example, polls with extra settings cannot be sent to the "Message yourself" chat.';
    case "463":
      return "WhatsApp rejected the message (error 463): the account is restricted or has no privacy token for this contact, so it cannot start a new chat with them.";
    case "421":
      return "WhatsApp rejected the message (error 421): the message was too large or malformed.";
    default:
      return `WhatsApp rejected the message (error ${code}).`;
  }
}
