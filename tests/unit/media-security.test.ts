import { afterAll, beforeAll, describe, expect, it } from "vitest";
import express from "express";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { registerMediaTools } from "../../src/tools/media.js";
import { registerAdminRoutes } from "../../src/http/admin.js";

// Security regression tests for the media tools and the /media mount.
// They assert the safe behaviour: each failed on the code that shipped in
// 1.10.0 and describes a way for text the model reads (an incoming WhatsApp
// message) to make the server fetch internal URLs or read local files.

type Handler = (args: any) => Promise<any>;

function captureTools(whatsapp: any): Record<string, Handler> {
  const tools: Record<string, Handler> = {};
  const server = {
    registerTool: (name: string, _config: unknown, handler: Handler) => {
      tools[name] = handler;
    },
  };
  registerMediaTools(server as any, whatsapp);
  return tools;
}

function listen(server: http.Server): Promise<number> {
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      resolve((server.address() as any).port);
    });
  });
}

describe("media tools security", () => {
  let root: string;
  let mediaDir: string;
  let outsideDir: string;
  let decoy: http.Server;
  let decoyPort: number;
  let decoyHits: string[] = [];
  const previousMediaDir = process.env.MEDIA_DIR;

  beforeAll(async () => {
    root = fs.mkdtempSync(path.join(os.tmpdir(), "media-sec-"));
    mediaDir = path.join(root, "media");
    outsideDir = path.join(root, "outside");
    fs.mkdirSync(mediaDir, { recursive: true });
    fs.mkdirSync(outsideDir, { recursive: true });
    process.env.MEDIA_DIR = mediaDir;

    decoy = http.createServer((req, res) => {
      decoyHits.push(req.url || "");
      res.writeHead(200, { "content-type": "text/plain" });
      res.end("INTERNAL-ONLY-SECRET");
    });
    decoyPort = await listen(decoy);
  });

  afterAll(async () => {
    decoy.close();
    if (previousMediaDir === undefined) delete process.env.MEDIA_DIR;
    else process.env.MEDIA_DIR = previousMediaDir;
    fs.rmSync(root, { recursive: true, force: true });
  });

  describe("fetching a caller-supplied URL", () => {
    it("stage_media does not request a loopback address", async () => {
      decoyHits = [];
      const tools = captureTools({});
      const result = await tools.stage_media({
        media_url: `http://127.0.0.1:${decoyPort}/probe.txt`,
      });
      expect(decoyHits).toEqual([]);
      expect(result.isError).toBe(true);
      expect(fs.readdirSync(mediaDir)).toEqual([]);
    });

    it("stage_media refuses a link-local metadata address immediately", async () => {
      const tools = captureTools({});
      const started = Date.now();
      const result = await tools.stage_media({
        media_url: "http://169.254.169.254/latest/meta-data/",
      });
      expect(result.isError).toBe(true);
      expect(result.content[0].text).toMatch(/not allowed/i);
      // Refused before any network attempt, not by a connection timeout.
      expect(Date.now() - started).toBeLessThan(1000);
    });

    it("send_media (voice note) does not request a loopback address", async () => {
      decoyHits = [];
      const tools = captureTools({
        sendMedia: async () => ({ key: { remoteJid: "x", id: "y" } }),
      });
      const result = await tools.send_media({
        recipient_jid: "123@s.whatsapp.net",
        media_url: `http://127.0.0.1:${decoyPort}/voice`,
        as_audio_message: true,
      });
      expect(decoyHits).toEqual([]);
      expect(result.isError).toBe(true);
    });
  });

  describe("reading a caller-supplied local path", () => {
    it("send_media refuses a file outside the media and files folders", async () => {
      const secretFile = path.join(outsideDir, "creds.json");
      fs.writeFileSync(secretFile, '{"noiseKey":"TOP-SECRET-KEY"}');
      let sent = false;
      const tools = captureTools({
        sendMedia: async () => {
          sent = true;
          return { key: { remoteJid: "x", id: "y" } };
        },
      });
      const result = await tools.send_media({
        recipient_jid: "123@s.whatsapp.net",
        media_path: secretFile,
        include_full_data: true,
      });
      expect(sent).toBe(false);
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result)).not.toContain(
        Buffer.from('{"noiseKey":"TOP-SECRET-KEY"}').toString("base64"),
      );
    });

    it("send_media refuses a path that escapes the media folder with ..", async () => {
      const secretFile = path.join(outsideDir, "history.json");
      fs.writeFileSync(secretFile, "history");
      const tools = captureTools({
        sendMedia: async () => ({ key: { remoteJid: "x", id: "y" } }),
      });
      const result = await tools.send_media({
        recipient_jid: "123@s.whatsapp.net",
        media_path: path.join(mediaDir, "..", "outside", "history.json"),
        include_full_data: true,
      });
      expect(result.isError).toBe(true);
    });

    it("send_media refuses a symlink in the media folder that points outside", async () => {
      const target = path.join(outsideDir, "linked.txt");
      fs.writeFileSync(target, "linked secret");
      const link = path.join(mediaDir, "innocent.txt");
      fs.symlinkSync(target, link);
      const tools = captureTools({
        sendMedia: async () => ({ key: { remoteJid: "x", id: "y" } }),
      });
      const result = await tools.send_media({
        recipient_jid: "123@s.whatsapp.net",
        media_path: link,
        include_full_data: true,
      });
      expect(result.isError).toBe(true);
    });

    it("send_media still sends a file inside the media folder", async () => {
      const ok = path.join(mediaDir, "photo.txt");
      fs.writeFileSync(ok, "hello");
      let sentPath: string | undefined;
      const tools = captureTools({
        sendMedia: async (_jid: string, input: string) => {
          sentPath = input;
          return { key: { remoteJid: "x", id: "y" } };
        },
      });
      const result = await tools.send_media({
        recipient_jid: "123@s.whatsapp.net",
        media_path: ok,
      });
      expect(result.isError).toBeFalsy();
      expect(sentPath).toBeDefined();
    });
  });

  describe("static /media mount", () => {
    async function get(
      app: express.Express,
      urlPath: string,
    ): Promise<{
      status: number;
      body: string;
      headers: http.IncomingHttpHeaders;
    }> {
      const server = http.createServer(app);
      const port = await listen(server);
      try {
        return await new Promise((resolve, reject) => {
          http
            .get({ host: "127.0.0.1", port, path: urlPath }, (res) => {
              let body = "";
              res.on("data", (c) => (body += c));
              res.on("end", () =>
                resolve({
                  status: res.statusCode || 0,
                  body,
                  headers: res.headers,
                }),
              );
            })
            .on("error", reject);
        });
      } finally {
        server.close();
      }
    }

    it("does not serve settings.json or notifications.json", async () => {
      fs.writeFileSync(
        path.join(mediaDir, "settings.json"),
        JSON.stringify({ upload_token: "PLAINTEXT-TOKEN" }),
      );
      fs.writeFileSync(
        path.join(mediaDir, "notifications.json"),
        JSON.stringify({ auto_reply_chats: ["1@s.whatsapp.net"] }),
      );
      const app = express();
      registerAdminRoutes(app, {} as any);
      for (const name of ["settings.json", "notifications.json"]) {
        const res = await get(app, `/media/${name}`);
        expect(res.status).toBe(404);
        expect(res.body).not.toContain("PLAINTEXT-TOKEN");
      }
    });

    it("serves staged files with nosniff and as downloads", async () => {
      fs.writeFileSync(path.join(mediaDir, "page.html"), "<script>1</script>");
      const app = express();
      registerAdminRoutes(app, {} as any);
      const res = await get(app, "/media/page.html");
      expect(res.status).toBe(200);
      expect(res.headers["x-content-type-options"]).toBe("nosniff");
      expect(String(res.headers["content-disposition"] || "")).toContain(
        "attachment",
      );
    });
  });
});
