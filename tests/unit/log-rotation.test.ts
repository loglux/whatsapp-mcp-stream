import fs from "fs";
import os from "os";
import path from "path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  rotateFile,
  rotateIfLarge,
  rotationLimitsFromEnv,
} from "../../src/utils/log-rotation.js";

let dir: string;
let file: string;

beforeEach(() => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "log-rotation-"));
  file = path.join(dir, "app.log");
});

afterEach(() => {
  fs.rmSync(dir, { recursive: true, force: true });
});

const read = (p: string) => fs.readFileSync(p, "utf8");

describe("rotationLimitsFromEnv", () => {
  it("defaults to 50 MB and 5 files", () => {
    expect(rotationLimitsFromEnv({})).toEqual({
      maxBytes: 50 * 1024 * 1024,
      maxFiles: 5,
    });
  });

  it("reads LOG_MAX_SIZE_MB and LOG_MAX_FILES and ignores bad values", () => {
    expect(
      rotationLimitsFromEnv({ LOG_MAX_SIZE_MB: "10", LOG_MAX_FILES: "2" }),
    ).toEqual({ maxBytes: 10 * 1024 * 1024, maxFiles: 2 });
    expect(
      rotationLimitsFromEnv({ LOG_MAX_SIZE_MB: "-1", LOG_MAX_FILES: "0" }),
    ).toEqual({ maxBytes: 50 * 1024 * 1024, maxFiles: 5 });
  });
});

describe("rotateIfLarge", () => {
  it("leaves a small file alone", () => {
    fs.writeFileSync(file, "abc");
    expect(rotateIfLarge(file, { maxBytes: 10, maxFiles: 3 })).toBe(false);
    expect(read(file)).toBe("abc");
  });

  it("returns false for a missing file", () => {
    expect(rotateIfLarge(file, { maxBytes: 1, maxFiles: 3 })).toBe(false);
  });

  it("moves an oversized file to .1", () => {
    fs.writeFileSync(file, "0123456789AB");
    expect(rotateIfLarge(file, { maxBytes: 10, maxFiles: 3 })).toBe(true);
    expect(fs.existsSync(file)).toBe(false);
    expect(read(`${file}.1`)).toBe("0123456789AB");
  });
});

describe("rotateFile", () => {
  it("shifts older files and keeps at most maxFiles", () => {
    fs.writeFileSync(file, "current");
    fs.writeFileSync(`${file}.1`, "one");
    fs.writeFileSync(`${file}.2`, "two");
    fs.writeFileSync(`${file}.3`, "three");

    rotateFile(file, 3);

    expect(read(`${file}.1`)).toBe("current");
    expect(read(`${file}.2`)).toBe("one");
    expect(read(`${file}.3`)).toBe("two");
    expect(fs.existsSync(`${file}.4`)).toBe(false);
    expect(fs.existsSync(file)).toBe(false);
  });

  it("lets a writer that still holds the old file finish into .1", async () => {
    const writer = fs.createWriteStream(file, { flags: "a" });
    writer.write("before ");
    await new Promise((r) => writer.once("open", r));
    rotateFile(file, 2);
    await new Promise<void>((r) => writer.end("after", () => r()));
    expect(read(`${file}.1`)).toBe("before after");
    expect(fs.existsSync(file)).toBe(false);
  });
});
