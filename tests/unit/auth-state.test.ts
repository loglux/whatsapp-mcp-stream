import fs from "fs";
import os from "os";
import path from "path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { useMultiFileAuthState } from "baileys";
import {
  AUTH_DB_FILE,
  loadAuthState,
} from "../../src/providers/wa/auth-state.js";

let root: string;
let sessionDir: string;
const opened: Array<{ close: () => void }> = [];

async function seedLegacySession(dir: string) {
  const legacy = await useMultiFileAuthState(dir);
  legacy.state.creds.me = { id: "447000000001:5@s.whatsapp.net", name: "Test" };
  legacy.state.creds.registered = true;
  await legacy.saveCreds();
  await legacy.state.keys.set({
    "pre-key": {
      "1": {
        public: new Uint8Array([1, 2, 3]),
        private: new Uint8Array([4, 5, 6]),
      },
      "2": {
        public: new Uint8Array([7, 8, 9]),
        private: new Uint8Array([10, 11, 12]),
      },
    },
    "app-state-sync-version": {
      regular: { version: 3, hash: Buffer.alloc(128), indexValueMap: {} },
    },
  } as any);
  return legacy.state.creds;
}

async function load() {
  const auth = await loadAuthState(sessionDir);
  opened.push(auth);
  return auth;
}

beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), "auth-state-"));
  sessionDir = path.join(root, "baileys");
});

afterEach(() => {
  for (const auth of opened.splice(0)) {
    try {
      auth.close();
    } catch {
      // already closed
    }
  }
  fs.rmSync(root, { recursive: true, force: true });
});

describe("loadAuthState", () => {
  it("migrates a legacy multi-file session into SQLite and keeps the legacy files", async () => {
    const legacyCreds = await seedLegacySession(sessionDir);

    const auth = await load();

    expect(auth.backend).toBe("sqlite");
    expect(fs.existsSync(path.join(sessionDir, AUTH_DB_FILE))).toBe(true);
    expect(
      fs.existsSync(path.join(sessionDir, `${AUTH_DB_FILE}.migrating`)),
    ).toBe(false);
    expect(fs.existsSync(path.join(sessionDir, "creds.json"))).toBe(true);
    expect(auth.state.creds.me?.id).toBe(legacyCreds.me?.id);
    expect(auth.state.creds.registrationId).toBe(legacyCreds.registrationId);
    expect(auth.state.creds.registered).toBe(true);
    const keys = await auth.state.keys.get("pre-key", ["1", "2"]);
    expect(Array.from(keys["1"]!.private)).toEqual([4, 5, 6]);
    expect(Array.from(keys["2"]!.public)).toEqual([7, 8, 9]);
  });

  it("reuses the SQLite store on the next start without migrating again", async () => {
    await seedLegacySession(sessionDir);
    const first = await load();
    first.state.creds.me = {
      id: "447000000001:5@s.whatsapp.net",
      name: "Renamed",
    };
    await first.saveCreds();
    first.close();

    const second = await load();
    expect(second.backend).toBe("sqlite");
    expect(second.state.creds.me?.name).toBe("Renamed");
  });

  it("falls back to the multi-file store and leaves no SQLite file when migration fails", async () => {
    await seedLegacySession(sessionDir);
    fs.writeFileSync(path.join(sessionDir, "pre-key-2.json"), "{not json");

    const auth = await load();

    expect(auth.backend).toBe("multi-file");
    expect(auth.dbPath).toBeNull();
    expect(fs.existsSync(path.join(sessionDir, AUTH_DB_FILE))).toBe(false);
    expect(
      fs.existsSync(path.join(sessionDir, `${AUTH_DB_FILE}.migrating`)),
    ).toBe(false);
    expect(auth.state.creds.registered).toBe(true);
  });

  it("starts a fresh install directly on SQLite", async () => {
    const auth = await load();
    expect(auth.backend).toBe("sqlite");
    expect(auth.state.creds.registered).toBeFalsy();
    expect(fs.existsSync(path.join(sessionDir, "creds.json"))).toBe(false);
  });
});
