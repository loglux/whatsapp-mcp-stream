import fs from "node:fs";
import path from "node:path";
import { log } from "./logger.js";

/**
 * Where a caller-supplied local file may be read from, and where the runtime
 * configuration files live. Kept out of the folder that is served at /media.
 */

/** Runtime configuration files that must never be served or sent as media. */
export const RESERVED_CONFIG_FILES = new Set([
  "settings.json",
  "notifications.json",
]);

/** Entry in the session directory that survives logout (see clearAuthState). */
export const CONFIG_SUBDIR = "config";

export function getMediaDir(): string {
  return process.env.MEDIA_DIR || path.join(process.cwd(), "media");
}

export function getFilesDir(): string {
  return process.env.FILES_DIR || "/app/files";
}

export function getSessionDir(): string {
  return (
    process.env.SESSION_DIR ||
    path.join(process.cwd(), "whatsapp-sessions", "baileys")
  );
}

export class PathNotAllowedError extends Error {
  constructor() {
    super(
      "This file path is not allowed: only files in the media folder or the files folder can be sent.",
    );
    this.name = "PathNotAllowedError";
  }
}

function realOrNull(p: string): string | null {
  try {
    return fs.realpathSync(p);
  } catch {
    return null;
  }
}

/**
 * Resolves `input` (following symlinks) and returns the real path if it is a
 * file inside the media folder or the files folder (plus `extraRoots`), and
 * not a runtime configuration file. Throws PathNotAllowedError otherwise,
 * including for files that do not exist (so existence is not revealed).
 */
export function resolveReadableMediaPath(
  input: string,
  extraRoots: string[] = [],
): string {
  if (typeof input !== "string" || input.includes("\0")) {
    throw new PathNotAllowedError();
  }
  const real = realOrNull(path.resolve(input));
  if (!real) throw new PathNotAllowedError();

  const roots = [getMediaDir(), getFilesDir(), ...extraRoots]
    .map(realOrNull)
    .filter((r): r is string => r !== null);

  for (const root of roots) {
    const relative = path.relative(root, real);
    const inside =
      relative !== "" &&
      !relative.startsWith("..") &&
      !path.isAbsolute(relative);
    if (!inside) continue;
    if (RESERVED_CONFIG_FILES.has(path.basename(real).toLowerCase())) {
      throw new PathNotAllowedError();
    }
    return real;
  }
  throw new PathNotAllowedError();
}

/**
 * Location of a runtime configuration file. An explicit env var wins.
 * Otherwise <SESSION_DIR>/config/<fileName>; a copy left in the old default
 * place (<MEDIA_DIR>, served at /media) is moved there once.
 */
export function resolveConfigFilePath(
  envValue: string | undefined,
  fileName: string,
): string {
  if (envValue) return envValue;
  const target = path.join(getSessionDir(), CONFIG_SUBDIR, fileName);
  const legacy = path.join(getMediaDir(), fileName);
  try {
    if (!fs.existsSync(target) && fs.existsSync(legacy)) {
      fs.mkdirSync(path.dirname(target), { recursive: true, mode: 0o700 });
      fs.copyFileSync(legacy, target, fs.constants.COPYFILE_EXCL);
      fs.chmodSync(target, 0o600);
      fs.unlinkSync(legacy);
      log.warn(
        { from: legacy, to: target },
        "Moved a runtime configuration file out of the folder served at /media",
      );
    }
  } catch (error) {
    log.error(
      { err: error, legacy, target },
      "Could not move a runtime configuration file out of the media folder",
    );
  }
  return target;
}

/** Writes a configuration file with owner-only permissions, creating its folder. */
export function writeConfigFile(filePath: string, content: string): void {
  fs.mkdirSync(path.dirname(filePath), { recursive: true, mode: 0o700 });
  fs.writeFileSync(filePath, content, { mode: 0o600 });
}
