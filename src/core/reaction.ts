/**
 * Validate a reaction value. An empty string removes our reaction. Otherwise
 * it must be a single emoji: WhatsApp accepts arbitrary text on the wire, but
 * clients only render emoji reactions, so text would silently show nothing.
 */
export function normalizeReactionEmoji(input: string): string {
  const value = input.trim();
  if (value === "") return "";
  const graphemes = [
    ...new Intl.Segmenter(undefined, { granularity: "grapheme" }).segment(
      value,
    ),
  ];
  if (graphemes.length !== 1) {
    throw new Error(
      `Reaction must be a single emoji (or empty to remove), got: ${input}`,
    );
  }
  const isEmoji =
    /\p{Extended_Pictographic}|\p{Regional_Indicator}|⃣/u.test(value) &&
    !/[\p{L}\s]/u.test(value);
  if (!isEmoji) {
    throw new Error(
      `Reaction must be a single emoji (or empty to remove), got: ${input}`,
    );
  }
  return value;
}
