import { describe, expect, it } from "vitest";
import { mediaFileName } from "../../src/utils/media-file-name.js";

describe("mediaFileName", () => {
  it("gives unnamed media an extension from its type", () => {
    expect(mediaFileName(undefined, "image/jpeg")).toMatch(
      /^media_\d+_\w+\.jpg$/,
    );
    expect(mediaFileName(null, "audio/ogg; codecs=opus")).toMatch(/\.ogg$/);
  });

  it("keeps the sender's name and extension, made safe", () => {
    expect(mediaFileName("../Отчёт v2.pdf", "image/png")).toMatch(
      /^\.\._+_v2_\d+_\w+\.pdf$/,
    );
  });

  it("does not repeat a name", () => {
    expect(mediaFileName("a.txt", "")).not.toBe(mediaFileName("a.txt", ""));
  });
});
