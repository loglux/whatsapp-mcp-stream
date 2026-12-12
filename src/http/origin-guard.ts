import { isIP } from "node:net";
import type { NextFunction, Request, Response } from "express";
import { log } from "../utils/logger.js";

// Protects a server that has no login from web pages open in the operator's
// browser: a cross-site request (Origin does not match Host) and DNS rebinding
// (the attacker's own domain resolves to this server, so only the Host name
// gives it away).

/** Names that can only be handed out inside a local network. */
const LOCAL_SUFFIXES = [
  ".localhost",
  ".local",
  ".lan",
  ".home.arpa",
  ".internal",
];

/** MCP paths: clients behind a proxy may use any domain, browsers may not. */
const MCP_PATHS = new Set(["/mcp", "/sse", "/messages"]);

const SAFE_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);

function hostnameOf(value: string): string | null {
  try {
    const { hostname } = new URL(
      value.includes("://") ? value : `http://${value}`,
    );
    return hostname.replace(/^\[|\]$/g, "").replace(/\.$/, "") || null;
  } catch {
    return null;
  }
}

function configuredHosts(): { any: boolean; names: Set<string> } {
  const names = new Set<string>();
  let any = false;
  for (const entry of (process.env.ALLOWED_HOSTS || "").split(",")) {
    const value = entry.trim();
    if (value === "*") {
      any = true;
    } else if (value) {
      const name = hostnameOf(value);
      if (name) names.add(name);
    }
  }
  return { any, names };
}

function publicUrlHost(): string | null {
  const url =
    process.env.MEDIA_PUBLIC_BASE_URL || process.env.PUBLIC_BASE_URL || "";
  return url ? hostnameOf(url) : null;
}

export function isAllowedHost(hostHeader: string): boolean {
  const name = hostnameOf(hostHeader);
  if (!name) return false;
  const { any, names } = configuredHosts();
  return (
    any ||
    isIP(name) !== 0 ||
    name === "localhost" ||
    !name.includes(".") ||
    LOCAL_SUFFIXES.some((suffix) => name.endsWith(suffix)) ||
    names.has(name) ||
    name === publicUrlHost()
  );
}

function isSameOrigin(origin: string, hostHeader: string): boolean {
  const { any, names } = configuredHosts();
  if (any) return true;
  try {
    const url = new URL(origin);
    // URL drops default ports, so normalise Host the same way.
    const host = new URL(`${url.protocol}//${hostHeader}`).host;
    return url.host === host || names.has(hostnameOf(url.host) ?? "");
  } catch {
    return false; // "null" and other opaque origins
  }
}

/** Why the request must be refused, or null if it may proceed. */
export function rejectionReason(request: {
  method: string;
  path: string;
  headers: Record<string, string | string[] | undefined>;
}): string | null {
  const header = (name: string): string | undefined => {
    const value = request.headers[name];
    return Array.isArray(value) ? value[0] : value;
  };
  const host = header("host") ?? "";
  const origin = header("origin");
  // Express routes ignore case and a trailing slash, so do the same here.
  const path = request.path.toLowerCase().replace(/\/+$/, "");
  // Not Sec-Fetch-Mode: Node's own fetch sends it too.
  const fromBrowser =
    origin !== undefined || header("sec-fetch-site") !== undefined;

  if ((fromBrowser || !MCP_PATHS.has(path)) && !isAllowedHost(host)) {
    return `Host "${host}" is not allowed. Add it to ALLOWED_HOSTS to use this server under that name.`;
  }
  if (
    origin !== undefined &&
    !SAFE_METHODS.has(request.method) &&
    !isSameOrigin(origin, host)
  ) {
    return `Cross-origin request from "${origin}" is not allowed. Add its host name to ALLOWED_HOSTS if you trust it.`;
  }
  return null;
}

export function originGuard(
  req: Request,
  res: Response,
  next: NextFunction,
): void {
  const reason = rejectionReason(req);
  if (!reason) {
    next();
    return;
  }
  log.warn(
    { method: req.method, path: req.path },
    `Request refused: ${reason}`,
  );
  res.status(403).json({ error: reason });
}
