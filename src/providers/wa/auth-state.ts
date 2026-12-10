import fs from "fs";
import path from "path";

import {
  migrateAuthState,
  useMultiFileAuthState,
  useSqliteAuthState,
  type AuthenticationState,
} from "baileys";

import { log } from "../../utils/logger.js";

export const AUTH_DB_FILE = "auth.sqlite";
const LEGACY_CREDS_FILE = "creds.json";
const SQLITE_SIDE_FILES = ["", "-wal", "-shm", "-journal"];

export interface LoadedAuthState {
  backend: "sqlite" | "multi-file";
  dbPath: string | null;
  state: AuthenticationState;
  saveCreds: () => Promise<void>;
  close: () => void;
}

function removeSqliteFiles(dbPath: string): void {
  for (const suffix of SQLITE_SIDE_FILES) {
    fs.rmSync(`${dbPath}${suffix}`, { force: true });
  }
}

/**
 * One-time copy of a `useMultiFileAuthState` folder into `dbPath`. Works on a
 * temp file and renames it into place only after Baileys' own id-set check
 * and our identity check pass, so a crash mid-way never leaves a half-filled
 * `auth.sqlite` that would be taken as migrated. The source folder is never
 * modified, which keeps it as the rollback path.
 */
export async function migrateMultiFileToSqlite(
  sessionDir: string,
  dbPath: string,
): Promise<{ counts: Record<string, number> }> {
  const tmpPath = `${dbPath}.migrating`;
  removeSqliteFiles(tmpPath);

  try {
    const from = await useMultiFileAuthState(sessionDir);
    const to = await useSqliteAuthState({ dbPath: tmpPath });
    let counts: Record<string, number> = {};
    try {
      const result = await migrateAuthState({
        from: from.state,
        to: to.state,
      });
      if (!result.creds.copied || !result.verified) {
        throw new Error(
          `auth migration not verified: ${result.warnings.slice(0, 5).join("; ") || "no details"}`,
        );
      }
      counts = result.counts as Record<string, number>;
      await to.saveCreds();
    } finally {
      to.close();
    }

    const check = await useSqliteAuthState({ dbPath: tmpPath });
    try {
      const a = from.state.creds;
      const b = check.state.creds;
      if (
        a.me?.id !== b.me?.id ||
        a.registrationId !== b.registrationId ||
        a.registered !== b.registered
      ) {
        throw new Error("auth migration identity mismatch after reopen");
      }
    } finally {
      check.close();
    }

    for (const suffix of SQLITE_SIDE_FILES) {
      const src = `${tmpPath}${suffix}`;
      if (fs.existsSync(src)) fs.renameSync(src, `${dbPath}${suffix}`);
    }
    return { counts };
  } catch (error) {
    removeSqliteFiles(tmpPath);
    throw error;
  }
}

/**
 * Opens the SQLite auth store in `sessionDir`, migrating a legacy multi-file
 * session into it first if that is what the folder holds. If the migration
 * fails, falls back to the multi-file store so the session keeps working.
 */
export async function loadAuthState(
  sessionDir: string,
): Promise<LoadedAuthState> {
  fs.mkdirSync(sessionDir, { recursive: true });
  const dbPath = path.join(sessionDir, AUTH_DB_FILE);

  const hasLegacy = fs.existsSync(path.join(sessionDir, LEGACY_CREDS_FILE));
  if (!fs.existsSync(dbPath) && hasLegacy) {
    try {
      const { counts } = await migrateMultiFileToSqlite(sessionDir, dbPath);
      log.warn(
        { counts, dbPath },
        "Migrated WhatsApp auth state from multi-file folder to SQLite; legacy files kept for rollback",
      );
    } catch (error) {
      log.error(
        { err: error },
        "WhatsApp auth migration to SQLite failed; continuing on the multi-file auth state",
      );
      const legacy = await useMultiFileAuthState(sessionDir);
      return {
        backend: "multi-file",
        dbPath: null,
        ...legacy,
        close: () => {},
      };
    }
  }

  const sqlite = await useSqliteAuthState({ dbPath });
  return { backend: "sqlite", dbPath, ...sqlite };
}
