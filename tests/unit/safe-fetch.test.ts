import { afterAll, beforeAll, describe, expect, it } from "vitest";
import http from "node:http";
import {
  UrlNotAllowedError,
  fetchRemoteMedia,
  isBlockedAddress,
} from "../../src/utils/safe-fetch.js";

function listen(server: http.Server): Promise<number> {
  return new Promise((resolve) =>
    server.listen(0, "127.0.0.1", () =>
      resolve((server.address() as any).port),
    ),
  );
}

describe("isBlockedAddress", () => {
  it.each([
    "127.0.0.1",
    "127.1.2.3",
    "10.0.0.5",
    "172.16.0.1",
    "172.31.255.255",
    "192.168.1.1",
    "169.254.169.254",
    "100.64.0.1",
    "0.0.0.0",
    "224.0.0.1",
    "255.255.255.255",
    "::",
    "::1",
    "fc00::1",
    "fd12:3456::1",
    "fe80::1",
    "::ffff:127.0.0.1",
    "::ffff:7f00:1",
    "::ffff:10.0.0.1",
    "::ffff:a9fe:a9fe",
    "64:ff9b::7f00:1",
  ])("blocks %s", (address) => {
    expect(isBlockedAddress(address)).toBe(true);
  });

  it.each(["8.8.8.8", "1.1.1.1", "93.184.216.34", "2606:4700:4700::1111"])(
    "allows the public address %s",
    (address) => {
      expect(isBlockedAddress(address)).toBe(false);
    },
  );

  it("blocks anything that is not an IP address", () => {
    expect(isBlockedAddress("example.com")).toBe(true);
    expect(isBlockedAddress("")).toBe(true);
  });
});

describe("fetchRemoteMedia", () => {
  let server: http.Server;
  let port: number;
  let hits: string[] = [];

  beforeAll(async () => {
    server = http.createServer((req, res) => {
      hits.push(req.url || "");
      if (req.url === "/redirect-to-localhost") {
        res.writeHead(302, { location: `http://localhost:${port}/final` });
        res.end();
      } else if (req.url === "/redirect-loop") {
        res.writeHead(302, { location: "/redirect-loop" });
        res.end();
      } else if (req.url === "/big") {
        res.writeHead(200, { "content-type": "application/octet-stream" });
        res.end(Buffer.alloc(2048, 1));
      } else if (req.url === "/slow") {
        // never answers
      } else {
        res.writeHead(200, { "content-type": "text/plain" });
        res.end("hello");
      }
    });
    port = await listen(server);
  });

  afterAll(() => {
    server.closeAllConnections?.();
    server.close();
  });

  it("refuses loopback by default and never connects", async () => {
    hits = [];
    await expect(
      fetchRemoteMedia(`http://127.0.0.1:${port}/x`),
    ).rejects.toBeInstanceOf(UrlNotAllowedError);
    expect(hits).toEqual([]);
  });

  it("refuses a host name that resolves to loopback (checked at connect time)", async () => {
    hits = [];
    await expect(
      fetchRemoteMedia(`http://localhost:${port}/x`),
    ).rejects.toBeInstanceOf(UrlNotAllowedError);
    expect(hits).toEqual([]);
  });

  it.each([
    "file:///etc/passwd",
    "ftp://example.com/x",
    "gopher://example.com/",
    "http://user:pass@example.com/",
    "not a url",
    "http://[::1]/",
    "http://169.254.169.254/latest/meta-data/",
    "http://0.0.0.0/",
    "http://2130706433/",
  ])("refuses %s before any request", async (url) => {
    await expect(fetchRemoteMedia(url)).rejects.toBeDefined();
  });

  it("downloads from an allowed address", async () => {
    const body = await fetchRemoteMedia(`http://127.0.0.1:${port}/ok`, {
      allowPrivate: true,
    });
    expect(body.toString()).toBe("hello");
  });

  it("exempts only the exact host names the operator lists", async () => {
    const body = await fetchRemoteMedia(`http://127.0.0.1:${port}/ok`, {
      allowedHosts: ["127.0.0.1"],
    });
    expect(body.toString()).toBe("hello");
    await expect(
      fetchRemoteMedia(`http://localhost:${port}/ok`, {
        allowedHosts: ["127.0.0.1"],
      }),
    ).rejects.toBeInstanceOf(UrlNotAllowedError);
  });

  it("checks every redirect hop, not only the first request", async () => {
    hits = [];
    await expect(
      fetchRemoteMedia(`http://127.0.0.1:${port}/redirect-to-localhost`, {
        allowedHosts: ["127.0.0.1"],
      }),
    ).rejects.toBeInstanceOf(UrlNotAllowedError);
    expect(hits).toEqual(["/redirect-to-localhost"]);
  });

  it("gives up on a redirect loop", async () => {
    await expect(
      fetchRemoteMedia(`http://127.0.0.1:${port}/redirect-loop`, {
        allowPrivate: true,
        maxRedirects: 3,
      }),
    ).rejects.toThrow(/too many redirects/i);
  });

  it("stops a body larger than the limit", async () => {
    await expect(
      fetchRemoteMedia(`http://127.0.0.1:${port}/big`, {
        allowPrivate: true,
        maxBytes: 1024,
      }),
    ).rejects.toBeDefined();
  });

  it("times out a server that never answers", async () => {
    const started = Date.now();
    await expect(
      fetchRemoteMedia(`http://127.0.0.1:${port}/slow`, {
        allowPrivate: true,
        timeoutMs: 300,
      }),
    ).rejects.toBeDefined();
    expect(Date.now() - started).toBeLessThan(3000);
  });
});
