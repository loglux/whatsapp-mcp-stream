import fs from "fs";
import path from "path";
import { CONFIG_SUBDIR } from "./media-paths.js";

/**
 * Removes the Baileys auth state from `sessionDir` but keeps the message DB
 * (and its -wal/-shm/-journal files) when it lives in the same directory, so a
 * logout does not erase chat history. Returns the removed entry names.
 */
export function clearAuthState(sessionDir: string, dbPath: string): string[] {
  let entries: string[];
  try {
    entries = fs.readdirSync(sessionDir);
  } catch {
    return [];
  }

  // Runtime settings live in <sessionDir>/config and must survive a logout.
  const keep = new Set<string>([CONFIG_SUBDIR]);
  if (path.dirname(path.resolve(dbPath)) === path.resolve(sessionDir)) {
    const base = path.basename(dbPath);
    for (const suffix of ["", "-wal", "-shm", "-journal"]) {
      keep.add(`${base}${suffix}`);
    }
  }

  const removed: string[] = [];
  for (const name of entries) {
    if (keep.has(name)) continue;
    fs.rmSync(path.join(sessionDir, name), { recursive: true, force: true });
    removed.push(name);
  }
  return removed;
}
