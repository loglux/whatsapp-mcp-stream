import axios from "axios";
import dns from "node:dns";
import http from "node:http";
import https from "node:https";
import net from "node:net";
import { log } from "./logger.js";

/**
 * Downloads a URL that came from a caller (an MCP tool argument, which can be
 * steered by text the model read in an incoming message) without letting it
 * reach the server's own network: loopback, private, link-local (cloud
 * metadata), carrier-grade NAT and other non-public addresses are refused,
 * for the first request and for every redirect hop. Names are checked when
 * the connection is made (not only beforehand), so DNS rebinding cannot swap
 * the address after the check. Bodies are capped and requests time out.
 *
 * Operator opt-ins (both default off):
 * - MEDIA_FETCH_ALLOW_PRIVATE=1 allows private addresses.
 * - MEDIA_FETCH_ALLOWED_HOSTS=host1,host2 exempts those exact host names.
 */

export class UrlNotAllowedError extends Error {
  constructor() {
    super(
      "This URL is not allowed: only public http(s) addresses can be downloaded.",
    );
    this.name = "UrlNotAllowedError";
  }
}

const blocked = new net.BlockList();
for (const [address, prefix] of [
  ["0.0.0.0", 8],
  ["10.0.0.0", 8],
  ["100.64.0.0", 10],
  ["127.0.0.0", 8],
  ["169.254.0.0", 16],
  ["172.16.0.0", 12],
  ["192.0.0.0", 24],
  ["192.0.2.0", 24],
  ["192.168.0.0", 16],
  ["198.18.0.0", 15],
  ["198.51.100.0", 24],
  ["203.0.113.0", 24],
  ["224.0.0.0", 4],
  ["240.0.0.0", 4],
] as const) {
  blocked.addSubnet(address, prefix, "ipv4");
}
blocked.addAddress("::", "ipv6");
blocked.addAddress("::1", "ipv6");
for (const [address, prefix] of [
  ["fc00::", 7],
  ["fe80::", 10],
  ["ff00::", 8],
  ["2001:db8::", 32],
  ["64:ff9b::", 96],
  ["2002::", 16],
] as const) {
  blocked.addSubnet(address, prefix, "ipv6");
}

/** True for any address that is not a public unicast address. */
export function isBlockedAddress(address: string): boolean {
  const family = net.isIP(address);
  if (family === 0) return true;
  if (family === 6) {
    const mapped = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/i.exec(address);
    if (mapped) return isBlockedAddress(mapped[1]);
    // ::ffff:7f00:1 style (hex) mapped addresses
    const hexMapped = /^::ffff:([0-9a-f]{1,4}):([0-9a-f]{1,4})$/i.exec(address);
    if (hexMapped) {
      const hi = parseInt(hexMapped[1], 16);
      const lo = parseInt(hexMapped[2], 16);
      return isBlockedAddress(`${hi >> 8}.${hi & 255}.${lo >> 8}.${lo & 255}`);
    }
    return blocked.check(address, "ipv6");
  }
  return blocked.check(address, "ipv4");
}

export interface SafeFetchOptions {
  maxBytes?: number;
  timeoutMs?: number;
  maxRedirects?: number;
  allowPrivate?: boolean;
  allowedHosts?: string[];
}

function envList(name: string): string[] {
  return (process.env[name] || "")
    .split(",")
    .map((s) => s.trim().toLowerCase())
    .filter(Boolean);
}

function resolveOptions(options: SafeFetchOptions) {
  const maxMb = Number(process.env.MEDIA_FETCH_MAX_MB || 64);
  return {
    maxBytes:
      options.maxBytes ??
      Math.round(
        (Number.isFinite(maxMb) && maxMb > 0 ? maxMb : 64) * 1024 * 1024,
      ),
    timeoutMs: options.timeoutMs ?? 30_000,
    maxRedirects: options.maxRedirects ?? 5,
    allowPrivate:
      options.allowPrivate ?? process.env.MEDIA_FETCH_ALLOW_PRIVATE === "1",
    allowedHosts: (
      options.allowedHosts ?? envList("MEDIA_FETCH_ALLOWED_HOSTS")
    ).map((h) => h.toLowerCase()),
  };
}

function guardedLookup(exempt: boolean) {
  return (
    hostname: string,
    options: any,
    callback: (...args: any[]) => void,
  ) => {
    dns.lookup(hostname, { all: true, verbatim: true }, (err, addresses) => {
      if (err) return callback(err);
      if (!exempt && addresses.some((a) => isBlockedAddress(a.address))) {
        log.warn(
          { hostname },
          "Refused download: host resolves to a blocked address",
        );
        return callback(new UrlNotAllowedError());
      }
      if (options && options.all) return callback(null, addresses);
      callback(null, addresses[0].address, addresses[0].family);
    });
  };
}

function assertUrlAllowed(
  url: URL,
  allowPrivate: boolean,
  allowedHosts: string[],
) {
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new UrlNotAllowedError();
  }
  if (url.username || url.password) throw new UrlNotAllowedError();
  const host = url.hostname.replace(/^\[|\]$/g, "").toLowerCase();
  if (!host) throw new UrlNotAllowedError();
  const exempt = allowPrivate || allowedHosts.includes(host);
  if (!exempt && net.isIP(host) !== 0 && isBlockedAddress(host)) {
    log.warn({ host }, "Refused download: blocked address");
    throw new UrlNotAllowedError();
  }
  return exempt;
}

/** Downloads `rawUrl` and returns the body. Throws UrlNotAllowedError for refused addresses. */
export async function fetchRemoteMedia(
  rawUrl: string,
  options: SafeFetchOptions = {},
): Promise<Buffer> {
  const opts = resolveOptions(options);
  let current: URL;
  try {
    current = new URL(rawUrl);
  } catch {
    throw new UrlNotAllowedError();
  }

  for (let hop = 0; hop <= opts.maxRedirects; hop++) {
    const exempt = assertUrlAllowed(
      current,
      opts.allowPrivate,
      opts.allowedHosts,
    );
    const lookup = guardedLookup(exempt);
    let response;
    try {
      response = await axios.get(current.toString(), {
        responseType: "arraybuffer",
        maxRedirects: 0,
        timeout: opts.timeoutMs,
        maxContentLength: opts.maxBytes,
        maxBodyLength: opts.maxBytes,
        proxy: false,
        httpAgent: new http.Agent({ lookup } as any),
        httpsAgent: new https.Agent({ lookup } as any),
        validateStatus: (status) => status >= 200 && status < 400,
      });
    } catch (error: any) {
      // axios wraps errors thrown by the guarded lookup in its own error type.
      if (
        error instanceof UrlNotAllowedError ||
        error?.name === "UrlNotAllowedError" ||
        error?.cause instanceof UrlNotAllowedError ||
        error?.cause?.name === "UrlNotAllowedError"
      ) {
        throw new UrlNotAllowedError();
      }
      throw error;
    }

    if (response.status >= 300) {
      const location = response.headers?.location;
      if (!location)
        throw new Error("Download failed: redirect without a target.");
      current = new URL(location, current);
      continue;
    }
    return Buffer.from(response.data);
  }
  throw new Error("Download failed: too many redirects.");
}
