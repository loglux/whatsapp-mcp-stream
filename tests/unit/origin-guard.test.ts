import express from "express";
import { request } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  isAllowedHost,
  originGuard,
  rejectionReason,
} from "../../src/http/origin-guard.js";

const ENV = ["ALLOWED_HOSTS", "PUBLIC_BASE_URL", "MEDIA_PUBLIC_BASE_URL"];

const check = (method: string, path: string, headers: Record<string, string>) =>
  rejectionReason({ method, path, headers });

afterEach(() => {
  for (const name of ENV) delete process.env[name];
});

describe("isAllowedHost", () => {
  it.each([
    "localhost:3003",
    "192.168.10.32:3003",
    "[::1]:3003",
    "nas:3003",
    "whatsapp-mcp-stream:3001",
    "nas.local",
    "nas.lan:3003",
    "host.docker.internal:3003",
  ])("accepts the local name %s", (host) => {
    expect(isAllowedHost(host)).toBe(true);
  });

  it.each(["evil.example", "evil.example:3003", "127.0.0.1.evil.example", ""])(
    "rejects %j",
    (host) => {
      expect(isAllowedHost(host)).toBe(false);
    },
  );

  it("accepts names from ALLOWED_HOSTS and the public base URL", () => {
    process.env.ALLOWED_HOSTS = "wa.example.com, other.example.org:8443";
    process.env.MEDIA_PUBLIC_BASE_URL = "https://files.example.net/wa";
    expect(isAllowedHost("WA.example.com:3003")).toBe(true);
    expect(isAllowedHost("other.example.org")).toBe(true);
    expect(isAllowedHost("files.example.net")).toBe(true);
    expect(isAllowedHost("evil.example")).toBe(false);
  });

  it("can be turned off with *", () => {
    process.env.ALLOWED_HOSTS = "*";
    expect(isAllowedHost("evil.example")).toBe(true);
  });
});

describe("rejectionReason", () => {
  const local = "192.168.10.32:3003";

  it.each(["/api/logout", "/api/restart-wa", "/api/settings", "/mcp"])(
    "refuses a cross-site POST to %s",
    (path) => {
      expect(
        check("POST", path, { host: local, origin: "https://evil.example" }),
      ).toContain("Cross-origin");
    },
  );

  it("refuses the opaque origin of sandboxed pages", () => {
    expect(
      check("POST", "/api/logout", { host: local, origin: "null" }),
    ).toContain("Cross-origin");
  });

  it("refuses a rebound domain even though Origin and Host agree", () => {
    expect(
      check("POST", "/mcp", {
        host: "evil.example:3003",
        origin: "http://evil.example:3003",
      }),
    ).toContain("is not allowed");
  });

  it("refuses rebound reads, which carry no Origin over plain http", () => {
    for (const path of [
      "/api/chats",
      "/admin",
      "/media/a.jpg",
      "/API/Chats/",
    ]) {
      expect(check("GET", path, { host: "evil.example" })).toContain("Host");
    }
  });

  it("lets the admin page call its own API", () => {
    expect(
      check("POST", "/api/settings", {
        host: local,
        origin: `http://${local}`,
      }),
    ).toBeNull();
    expect(
      check("POST", "/api/settings", {
        host: "nas.local:443",
        origin: "https://nas.local",
      }),
    ).toBeNull();
  });

  it("leaves MCP clients outside a browser alone on any domain", () => {
    for (const path of ["/mcp", "/MCP/"]) {
      expect(
        check("POST", path, {
          host: "wa.example.com",
          "sec-fetch-mode": "cors",
        }),
      ).toBeNull();
    }
  });

  it("accepts a configured origin behind a proxy that rewrites Host", () => {
    process.env.ALLOWED_HOSTS = "wa.example.com";
    expect(
      check("POST", "/api/settings", {
        host: "whatsapp:3001",
        origin: "https://wa.example.com",
      }),
    ).toBeNull();
  });
});

describe("originGuard", () => {
  const app = express();
  app.use(originGuard);
  app.all("/api/logout", (_req, res) => {
    res.json({ loggedOut: true });
  });
  let server: ReturnType<typeof app.listen>;

  beforeAll(async () => {
    server = app.listen(0, "127.0.0.1");
    await new Promise((resolve) => server.once("listening", resolve));
  });
  afterAll(() => {
    server.close();
  });

  const post = (headers: Record<string, string>) =>
    new Promise<{ status: number; body: string }>((resolve, reject) => {
      const { port } = server.address() as AddressInfo;
      const req = request(
        { port, path: "/api/logout", method: "POST", headers },
        (res) => {
          let body = "";
          res.on("data", (chunk) => (body += chunk));
          res.on("end", () => resolve({ status: res.statusCode!, body }));
        },
      );
      req.on("error", reject);
      req.end();
    });

  it("answers 403 without running the route", async () => {
    const res = await post({ origin: "https://evil.example" });
    expect(res.status).toBe(403);
    expect(res.body).not.toContain("loggedOut");
  });

  it("passes ordinary requests through", async () => {
    expect((await post({})).status).toBe(200);
  });
});
