import fs from "fs";
import os from "os";
import path from "path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { clearAuthState } from "../../src/utils/auth-state-dir.js";

let root: string;
let sessionDir: string;

function touch(name: string) {
  fs.writeFileSync(path.join(sessionDir, name), "x");
}

beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), "auth-state-"));
  sessionDir = path.join(root, "baileys");
  fs.mkdirSync(sessionDir);
  for (const name of [
    "creds.json",
    "creds.json.bak",
    "pre-key-1.json",
    "session-123.0.json",
    "lid-mapping-1.json",
    "store.sqlite",
    "store.sqlite-wal",
    "store.sqlite-shm",
  ]) {
    touch(name);
  }
  fs.mkdirSync(path.join(sessionDir, "nested"));
});

afterEach(() => {
  fs.rmSync(root, { recursive: true, force: true });
});

describe("clearAuthState", () => {
  it("removes auth files but keeps the message DB in the same directory", () => {
    const removed = clearAuthState(
      sessionDir,
      path.join(sessionDir, "store.sqlite"),
    );
    expect(fs.readdirSync(sessionDir).sort()).toEqual([
      "store.sqlite",
      "store.sqlite-shm",
      "store.sqlite-wal",
    ]);
    expect(removed).toContain("creds.json");
    expect(removed).toContain("nested");
  });

  it("removes everything when the DB lives elsewhere", () => {
    clearAuthState(sessionDir, path.join(root, "other", "store.sqlite"));
    expect(fs.readdirSync(sessionDir)).toEqual([]);
  });

  it("keeps a DB with a custom file name", () => {
    touch("custom.db");
    touch("custom.db-wal");
    clearAuthState(sessionDir, path.join(sessionDir, "custom.db"));
    expect(fs.readdirSync(sessionDir).sort()).toEqual([
      "custom.db",
      "custom.db-wal",
    ]);
  });

  it("keeps the session directory itself and tolerates a missing one", () => {
    clearAuthState(sessionDir, path.join(sessionDir, "store.sqlite"));
    expect(fs.existsSync(sessionDir)).toBe(true);
    expect(
      clearAuthState(path.join(root, "missing"), path.join(root, "x.sqlite")),
    ).toEqual([]);
  });
});
