import fs from "fs";

const DEFAULT_MAX_SIZE_MB = 50;
const DEFAULT_MAX_FILES = 5;

export interface RotationLimits {
  maxBytes: number;
  maxFiles: number;
}

export function rotationLimitsFromEnv(
  env: NodeJS.ProcessEnv = process.env,
): RotationLimits {
  const sizeMb = Number(env.LOG_MAX_SIZE_MB);
  const files = Number(env.LOG_MAX_FILES);
  return {
    maxBytes:
      (Number.isFinite(sizeMb) && sizeMb > 0 ? sizeMb : DEFAULT_MAX_SIZE_MB) *
      1024 *
      1024,
    maxFiles: Number.isInteger(files) && files >= 1 ? files : DEFAULT_MAX_FILES,
  };
}

/**
 * Size-based rotation: when `filePath` exceeds `maxBytes`, shifts
 * `file.1 … file.(maxFiles-1)` up by one (dropping the oldest) and renames the
 * current file to `file.1`. The caller must reopen its writer afterwards.
 * Returns true if the file was rotated.
 */
export function rotateIfLarge(
  filePath: string,
  { maxBytes, maxFiles }: RotationLimits,
): boolean {
  let size: number;
  try {
    size = fs.statSync(filePath).size;
  } catch {
    return false;
  }
  if (size <= maxBytes) return false;
  rotateFile(filePath, maxFiles);
  return true;
}

/**
 * Unconditionally shifts `file.1 … file.(maxFiles-1)` up by one, dropping the
 * oldest, and renames `file` to `file.1`. A writer still holding the old file
 * keeps writing into `file.1`, so it is safe to call before closing it.
 */
export function rotateFile(filePath: string, maxFiles: number): void {
  fs.rmSync(`${filePath}.${maxFiles}`, { force: true });
  for (let i = maxFiles - 1; i >= 1; i--) {
    const from = `${filePath}.${i}`;
    if (fs.existsSync(from)) fs.renameSync(from, `${filePath}.${i + 1}`);
  }
  if (fs.existsSync(filePath)) fs.renameSync(filePath, `${filePath}.1`);
}
