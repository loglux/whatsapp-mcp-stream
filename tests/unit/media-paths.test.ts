import { afterEach, beforeEach, describe, expect, it } from "vitest";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  PathNotAllowedError,
  resolveConfigFilePath,
  resolveReadableMediaPath,
  writeConfigFile,
} from "../../src/utils/media-paths.js";
import { clearAuthState } from "../../src/utils/auth-state-dir.js";

describe("media paths", () => {
  let root: string;
  let mediaDir: string;
  let filesDir: string;
  let sessionDir: string;
  const saved = { ...process.env };

  beforeEach(() => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), "media-paths-"));
    mediaDir = path.join(root, "media");
    filesDir = path.join(root, "files");
    sessionDir = path.join(root, "session");
    for (const d of [mediaDir, filesDir, sessionDir]) fs.mkdirSync(d);
    process.env.MEDIA_DIR = mediaDir;
    process.env.FILES_DIR = filesDir;
    process.env.SESSION_DIR = sessionDir;
    delete process.env.SETTINGS_PATH;
    delete process.env.NOTIFICATIONS_PATH;
  });

  afterEach(() => {
    process.env = { ...saved };
    fs.rmSync(root, { recursive: true, force: true });
  });

  describe("resolveReadableMediaPath", () => {
    it("accepts files in the media and files folders", () => {
      const a = path.join(mediaDir, "a.pdf");
      const b = path.join(filesDir, "b.pdf");
      fs.writeFileSync(a, "x");
      fs.writeFileSync(b, "x");
      expect(resolveReadableMediaPath(a)).toBe(fs.realpathSync(a));
      expect(resolveReadableMediaPath(b)).toBe(fs.realpathSync(b));
    });

    it("rejects the session folder, /etc and /proc", () => {
      fs.writeFileSync(path.join(sessionDir, "creds.json"), "{}");
      for (const p of [
        path.join(sessionDir, "creds.json"),
        "/etc/passwd",
        "/proc/self/environ",
      ]) {
        expect(() => resolveReadableMediaPath(p)).toThrow(PathNotAllowedError);
      }
    });

    it("rejects the temp folder unless the caller adds it", () => {
      const tmp = path.join(root, "voice.ogg");
      fs.writeFileSync(tmp, "x");
      expect(() => resolveReadableMediaPath(tmp)).toThrow(PathNotAllowedError);
      expect(resolveReadableMediaPath(tmp, [root])).toBe(fs.realpathSync(tmp));
    });

    it("rejects .. escapes, symlinks that leave the folder, and null bytes", () => {
      fs.writeFileSync(path.join(root, "secret.txt"), "s");
      fs.symlinkSync(
        path.join(root, "secret.txt"),
        path.join(mediaDir, "l.txt"),
      );
      expect(() =>
        resolveReadableMediaPath(path.join(mediaDir, "..", "secret.txt")),
      ).toThrow(PathNotAllowedError);
      expect(() =>
        resolveReadableMediaPath(path.join(mediaDir, "l.txt")),
      ).toThrow(PathNotAllowedError);
      expect(() =>
        resolveReadableMediaPath(path.join(mediaDir, "a\0.txt")),
      ).toThrow(PathNotAllowedError);
    });

    it("rejects the folder itself, missing files and runtime configuration files", () => {
      fs.writeFileSync(path.join(mediaDir, "settings.json"), "{}");
      fs.writeFileSync(path.join(mediaDir, "Notifications.JSON"), "{}");
      expect(() => resolveReadableMediaPath(mediaDir)).toThrow(
        PathNotAllowedError,
      );
      expect(() =>
        resolveReadableMediaPath(path.join(mediaDir, "nope")),
      ).toThrow(PathNotAllowedError);
      expect(() =>
        resolveReadableMediaPath(path.join(mediaDir, "settings.json")),
      ).toThrow(PathNotAllowedError);
      expect(() =>
        resolveReadableMediaPath(path.join(mediaDir, "Notifications.JSON")),
      ).toThrow(PathNotAllowedError);
    });
  });

  describe("resolveConfigFilePath", () => {
    it("uses an explicit path as is", () => {
      expect(resolveConfigFilePath("/x/y.json", "settings.json")).toBe(
        "/x/y.json",
      );
    });

    it("defaults to <session>/config and moves a file left in the media folder", () => {
      fs.writeFileSync(
        path.join(mediaDir, "settings.json"),
        '{"upload_token":"t"}',
      );
      const resolved = resolveConfigFilePath(undefined, "settings.json");
      expect(resolved).toBe(path.join(sessionDir, "config", "settings.json"));
      expect(fs.readFileSync(resolved, "utf8")).toBe('{"upload_token":"t"}');
      expect(fs.existsSync(path.join(mediaDir, "settings.json"))).toBe(false);
      expect(fs.statSync(resolved).mode & 0o077).toBe(0);
    });

    it("does not overwrite a file that already exists in the new place", () => {
      writeConfigFile(path.join(sessionDir, "config", "settings.json"), "new");
      fs.writeFileSync(path.join(mediaDir, "settings.json"), "old");
      const resolved = resolveConfigFilePath(undefined, "settings.json");
      expect(fs.readFileSync(resolved, "utf8")).toBe("new");
    });
  });

  it("keeps the configuration folder when the auth state is cleared", () => {
    writeConfigFile(path.join(sessionDir, "config", "settings.json"), "{}");
    fs.writeFileSync(path.join(sessionDir, "creds.json"), "{}");
    clearAuthState(sessionDir, path.join(sessionDir, "store.sqlite"));
    expect(
      fs.existsSync(path.join(sessionDir, "config", "settings.json")),
    ).toBe(true);
    expect(fs.existsSync(path.join(sessionDir, "creds.json"))).toBe(false);
  });
});
