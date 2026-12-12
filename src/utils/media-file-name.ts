import { randomBytes } from "node:crypto";
import path from "node:path";

const EXTENSIONS: Record<string, string> = {
  "image/jpeg": ".jpg",
  "image/png": ".png",
  "image/webp": ".webp",
  "image/gif": ".gif",
  "video/mp4": ".mp4",
  "video/3gpp": ".3gp",
  "audio/ogg": ".ogg",
  "audio/mpeg": ".mp3",
  "audio/mp4": ".m4a",
  "audio/aac": ".aac",
  "audio/amr": ".amr",
  "application/pdf": ".pdf",
};

/**
 * File name for a downloaded copy: the sender's name made safe, or "media",
 * with an extension that says what it is and a suffix that cannot collide.
 */
export function mediaFileName(
  original: string | null | undefined,
  mimetype: string | null | undefined,
): string {
  const safe = (original || "media").replace(/[^a-zA-Z0-9._-]/g, "_");
  const own = path.extname(safe);
  const type = (mimetype || "").split(";")[0].trim().toLowerCase();
  const base = safe.slice(0, safe.length - own.length).slice(0, 100);
  const unique = `${Date.now()}_${randomBytes(3).toString("hex")}`;
  return `${base}_${unique}${own || EXTENSIONS[type] || ""}`;
}
