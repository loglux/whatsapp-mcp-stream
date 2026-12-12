import express from "express";
import fs from "node:fs";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { proto } from "baileys";
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
} from "vitest";
import {
  decodeMediaSource,
  encodeMediaSource,
  findMedia,
} from "../../src/core/media-content.js";
import { sendMessageMedia } from "../../src/http/admin.js";
import { MessageStore } from "../../src/storage/message-store.js";

const key = { remoteJid: "1@g.us", id: "A1", participant: "2@lid" };
const image = {
  mimetype: "image/jpeg",
  directPath: "/v/t62/abc",
  mediaKey: Buffer.from("k".repeat(32)),
};

describe("media source", () => {
  it("keeps the key, the sender and the media part", () => {
    const bytes = encodeMediaSource({ key, message: { imageMessage: image } });
    const decoded = decodeMediaSource(bytes!);
    expect(decoded.key).toMatchObject(key);
    const media = findMedia(decoded.message);
    expect(media?.kind).toBe("image");
    expect(Buffer.from(media!.content.mediaKey)).toEqual(image.mediaKey);
  });

  it("looks inside disappearing and captioned document messages", () => {
    for (const message of [
      { ephemeralMessage: { message: { imageMessage: image } } },
      { documentWithCaptionMessage: { message: { documentMessage: image } } },
    ]) {
      expect(encodeMediaSource({ key, message })).not.toBeNull();
    }
  });

  it("keeps nothing for view-once media or plain text", () => {
    for (const message of [
      { viewOnceMessage: { message: { imageMessage: image } } },
      { viewOnceMessageV2: { message: { videoMessage: image } } },
      {
        ephemeralMessage: {
          message: { viewOnceMessageV2: { message: { imageMessage: image } } },
        },
      },
      { imageMessage: { ...image, viewOnce: true } },
      { conversation: "hi" },
    ] as proto.IMessage[]) {
      expect(encodeMediaSource({ key, message })).toBeNull();
    }
  });
});

describe("stored media sources and search", () => {
  let dir: string;
  let store: MessageStore;
  const message = (id: string, body: string) => ({
    id,
    chat_jid: "1@g.us",
    from: "a",
    to: "1@g.us",
    timestamp: 1,
    from_me: 0,
    body,
    has_media: 0,
    type: "conversation",
  });

  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "wa-media-"));
    store = new MessageStore(path.join(dir, "store.sqlite"));
  });
  afterEach(() => {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it("forgets the source together with the message or the chat", () => {
    for (const id of ["1@g.us:a", "1@g.us:b"]) {
      store.upsertMessage(message(id, ""));
      store.upsertMediaSource(id, "1@g.us", new Uint8Array([1, 2]));
    }
    store.deleteMessageById("1@g.us:a");
    expect(store.getMediaSource("1@g.us:a")).toBeNull();
    expect(store.getMediaSource("1@g.us:b")).not.toBeNull();
    store.deleteMessagesByChat("1@g.us");
    expect(store.getMediaSource("1@g.us:b")).toBeNull();
  });

  it("treats % and _ in a search as ordinary characters", () => {
    store.upsertMessage(message("1", "discount 50% off"));
    store.upsertMessage(message("2", "file_name"));
    store.upsertMessage(message("3", "filename 500"));
    expect(store.searchMessages("50%").map((m) => m.id)).toEqual(["1"]);
    expect(store.searchMessages("e_n").map((m) => m.id)).toEqual(["2"]);
    expect(store.searchMessages("\\")).toEqual([]);
  });
});

describe("sendMessageMedia", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wa-serve-"));
  const saved = new Map<string, any>();
  const save = (id: string, mimetype: string) => {
    const file_path = path.join(dir, id);
    fs.writeFileSync(file_path, "0123456789");
    saved.set(id, { message_id: id, file_path, mimetype });
  };
  const whatsapp = {
    getSavedMedia: (id: string) => saved.get(id) ?? null,
    downloadMedia: async (id: string) => {
      if (id !== "fresh") return null;
      save(id, "audio/ogg; codecs=opus");
      return { data: Buffer.from("0123456789"), mimetype: "audio/ogg" };
    },
  };
  const app = express();
  app.get("/m/:id", (req, res) =>
    sendMessageMedia(whatsapp as any, String(req.params.id), res),
  );
  let server: ReturnType<typeof app.listen>;
  let base: string;

  beforeAll(async () => {
    server = app.listen(0, "127.0.0.1");
    await new Promise((resolve) => server.once("listening", resolve));
    base = `http://127.0.0.1:${(server.address() as AddressInfo).port}/m/`;
    save("photo", "image/png");
    save("page", "text/html");
    save("vector", "image/svg+xml");
  });
  afterAll(() => {
    server.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  it("serves a saved photo inline", async () => {
    const res = await fetch(`${base}photo`);
    expect(res.headers.get("content-type")).toBe("image/png");
    expect(res.headers.get("content-disposition")).toBeNull();
    expect(res.headers.get("x-content-type-options")).toBe("nosniff");
    expect(await res.text()).toBe("0123456789");
  });

  it("never shows active content from a sender in place", async () => {
    for (const id of ["page", "vector"]) {
      const res = await fetch(base + id);
      expect(res.headers.get("content-type")).toBe("application/octet-stream");
      expect(res.headers.get("content-disposition")).toBe("attachment");
    }
  });

  it("downloads on first use and answers range requests", async () => {
    const res = await fetch(`${base}fresh`, {
      headers: { range: "bytes=2-4" },
    });
    expect(res.status).toBe(206);
    expect(await res.text()).toBe("234");
  });

  it("says so when there is nothing to download", async () => {
    const res = await fetch(`${base}gone`);
    expect(res.status).toBe(404);
    expect((await res.json()).error).toContain("not available");
  });
});
