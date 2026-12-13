import { createRequire } from "node:module";

/** The release version, read from package.json so it cannot fall behind. */
export const APP_VERSION: string = createRequire(import.meta.url)(
  "../../package.json",
).version;
