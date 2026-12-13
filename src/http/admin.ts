import express, { Request, Response } from "express";
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import { createRequire } from "module";
import crypto, { randomUUID } from "node:crypto";
import multer from "multer";
import qrcode from "qrcode";
import { WhatsAppService } from "../services/whatsapp.js";
import { log } from "../utils/logger.js";
import {
  RESERVED_CONFIG_FILES,
  resolveConfigFilePath,
  writeConfigFile,
} from "../utils/media-paths.js";
import { APP_VERSION } from "../core/version.js";

const require = createRequire(import.meta.url);
const archiver = require("archiver");
const __dirname = path.dirname(fileURLToPath(import.meta.url));

type Settings = {
  media_public_base_url?: string;
  upload_max_mb?: number;
  upload_enabled?: boolean;
  max_files_per_upload?: number;
  require_upload_token?: boolean;
  upload_token?: string;
  auto_download_media?: boolean;
  auto_download_max_mb?: number;
  auto_select_contact?: boolean;
};

/** Constant-time comparison so the upload token cannot be guessed byte by byte. */
function tokensMatch(provided: string, expected: string): boolean {
  const a = crypto.createHash("sha256").update(provided).digest();
  const b = crypto.createHash("sha256").update(expected).digest();
  return crypto.timingSafeEqual(a, b);
}

/** Types the browser may show in place; anything else is offered as a download. */
const INLINE_MEDIA =
  /^(image\/(jpeg|png|webp|gif)|audio\/(ogg|mpeg|mp4|aac|amr|wav|webm)|video\/(mp4|webm|3gpp))(;|$)/;

/**
 * Serve one message's media to the admin chat view, downloading it on first
 * use. The type comes from the sender, so it is not trusted with anything that
 * could run in the admin's origin.
 */
export async function sendMessageMedia(
  whatsapp: Pick<WhatsAppService, "getSavedMedia" | "downloadMedia">,
  messageId: string,
  res: Response,
): Promise<void> {
  let saved = whatsapp.getSavedMedia(messageId);
  let data: Buffer | null = null;
  let mimetype = saved?.mimetype || "";

  if (!saved || !fs.existsSync(saved.file_path)) {
    const media = await whatsapp.downloadMedia(messageId);
    if (!media) {
      res.status(404).json({
        error:
          "This file is not available: the message arrived before download keys were kept, or it was view-once.",
      });
      return;
    }
    data = media.data;
    mimetype = media.mimetype;
    saved = whatsapp.getSavedMedia(messageId);
  }

  const inline = INLINE_MEDIA.test(mimetype);
  res.setHeader("Content-Type", inline ? mimetype : "application/octet-stream");
  if (!inline) res.setHeader("Content-Disposition", "attachment");
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("Content-Security-Policy", "sandbox");
  res.setHeader("Cross-Origin-Resource-Policy", "same-origin");
  res.setHeader("Cache-Control", "private, max-age=3600");

  if (saved && fs.existsSync(saved.file_path)) {
    // sendFile answers range requests, which audio and video seeking needs.
    res.sendFile(path.resolve(saved.file_path), { dotfiles: "allow" });
    return;
  }
  res.send(data);
}

export function registerAdminRoutes(
  app: express.Express,
  whatsapp: WhatsAppService,
): void {
  const mediaDir = process.env.MEDIA_DIR || path.join(process.cwd(), "media");
  // Kept out of mediaDir, which is served at /media.
  const settingsPath = resolveConfigFilePath(
    process.env.SETTINGS_PATH,
    "settings.json",
  );

  try {
    if (!fs.existsSync(mediaDir)) {
      fs.mkdirSync(mediaDir, { recursive: true });
    }
  } catch (error) {
    log.warn({ err: error }, "Failed to ensure media directory");
  }

  // Staged and downloaded files are other people's content: never let a
  // browser sniff or run them, and never serve the runtime configuration.
  const ACTIVE_CONTENT = new Set([
    ".html",
    ".htm",
    ".xhtml",
    ".svg",
    ".xml",
    ".js",
    ".mjs",
  ]);
  app.use(
    "/media",
    (req, res, next) => {
      let name: string;
      try {
        name = path.basename(decodeURIComponent(req.path)).toLowerCase();
      } catch {
        res.status(400).end();
        return;
      }
      if (RESERVED_CONFIG_FILES.has(name)) {
        res.status(404).end();
        return;
      }
      next();
    },
    express.static(mediaDir, {
      dotfiles: "deny",
      setHeaders: (res, filePath) => {
        res.setHeader("X-Content-Type-Options", "nosniff");
        res.setHeader("Content-Security-Policy", "sandbox");
        if (ACTIVE_CONTENT.has(path.extname(filePath).toLowerCase())) {
          res.setHeader("Content-Disposition", "attachment");
        }
      },
    }),
  );

  const loadSettings = (): Settings => {
    try {
      if (fs.existsSync(settingsPath)) {
        const raw = fs.readFileSync(settingsPath, "utf-8");
        const parsed = JSON.parse(raw);
        if (parsed && typeof parsed === "object") {
          return parsed;
        }
      }
    } catch (error) {
      log.warn({ err: error }, "Failed to load settings");
    }
    return {};
  };

  const saveSettings = (settings: Settings) => {
    try {
      writeConfigFile(settingsPath, JSON.stringify(settings, null, 2));
    } catch (error) {
      log.warn({ err: error }, "Failed to save settings");
    }
  };

  const readEnvDefaults = (): Settings => ({
    media_public_base_url:
      process.env.MEDIA_PUBLIC_BASE_URL || process.env.PUBLIC_BASE_URL || "",
    upload_max_mb: process.env.UPLOAD_MAX_MB
      ? Number(process.env.UPLOAD_MAX_MB)
      : undefined,
    upload_enabled: process.env.UPLOAD_ENABLED
      ? process.env.UPLOAD_ENABLED === "true"
      : undefined,
    max_files_per_upload: process.env.UPLOAD_MAX_FILES
      ? Number(process.env.UPLOAD_MAX_FILES)
      : undefined,
    require_upload_token: process.env.REQUIRE_UPLOAD_TOKEN
      ? process.env.REQUIRE_UPLOAD_TOKEN === "true"
      : undefined,
    upload_token: process.env.UPLOAD_TOKEN || undefined,
    auto_download_media: process.env.AUTO_DOWNLOAD_MEDIA
      ? process.env.AUTO_DOWNLOAD_MEDIA === "true" ||
        process.env.AUTO_DOWNLOAD_MEDIA === "1"
      : undefined,
    auto_download_max_mb: process.env.AUTO_DOWNLOAD_MAX_MB
      ? Number(process.env.AUTO_DOWNLOAD_MAX_MB)
      : undefined,
    auto_select_contact: process.env.AUTO_SELECT_CONTACT
      ? process.env.AUTO_SELECT_CONTACT === "true" ||
        process.env.AUTO_SELECT_CONTACT === "1"
      : undefined,
  });

  const normalizeSettings = (settings: Settings): Settings => {
    const normalized: Settings = {};
    if (typeof settings.media_public_base_url === "string") {
      normalized.media_public_base_url = settings.media_public_base_url
        .trim()
        .replace(/\/$/, "");
    }
    if (
      typeof settings.upload_max_mb === "number" &&
      Number.isFinite(settings.upload_max_mb)
    ) {
      normalized.upload_max_mb = settings.upload_max_mb;
    }
    if (typeof settings.upload_enabled === "boolean") {
      normalized.upload_enabled = settings.upload_enabled;
    }
    if (
      typeof settings.max_files_per_upload === "number" &&
      Number.isFinite(settings.max_files_per_upload)
    ) {
      normalized.max_files_per_upload = settings.max_files_per_upload;
    }
    if (typeof settings.require_upload_token === "boolean") {
      normalized.require_upload_token = settings.require_upload_token;
    }
    if (typeof settings.upload_token === "string") {
      normalized.upload_token = settings.upload_token;
    }
    if (typeof settings.auto_download_media === "boolean") {
      normalized.auto_download_media = settings.auto_download_media;
    }
    if (
      typeof settings.auto_download_max_mb === "number" &&
      Number.isFinite(settings.auto_download_max_mb) &&
      settings.auto_download_max_mb >= 0
    ) {
      normalized.auto_download_max_mb = settings.auto_download_max_mb;
    }
    if (typeof settings.auto_select_contact === "boolean") {
      normalized.auto_select_contact = settings.auto_select_contact;
    }
    return normalized;
  };

  let runtimeSettings: Settings = {};

  const applySettings = (settings: Settings) => {
    runtimeSettings = settings;
    if (typeof settings.media_public_base_url === "string") {
      process.env.MEDIA_PUBLIC_BASE_URL = settings.media_public_base_url;
    }
    if (typeof settings.auto_download_media === "boolean") {
      process.env.AUTO_DOWNLOAD_MEDIA = settings.auto_download_media
        ? "true"
        : "false";
    }
    if (typeof settings.auto_download_max_mb === "number") {
      process.env.AUTO_DOWNLOAD_MAX_MB = String(settings.auto_download_max_mb);
    }
    if (typeof settings.auto_select_contact === "boolean") {
      process.env.AUTO_SELECT_CONTACT = settings.auto_select_contact
        ? "true"
        : "false";
    }
  };

  const mergedSettings = () => {
    const envDefaults = readEnvDefaults();
    const persisted = loadSettings();
    return normalizeSettings({ ...envDefaults, ...persisted });
  };

  applySettings(mergedSettings());

  app.get("/", (_req: Request, res: Response) => {
    res.redirect("/admin");
  });

  app.get("/admin", (_req: Request, res: Response) => {
    try {
      const adminPath = path.join(__dirname, "..", "..", "admin.html");
      res.sendFile(adminPath);
    } catch (error) {
      log.error("Error serving admin page:", error);
      res.status(500).send("Error loading admin page");
    }
  });

  app.get("/api/status", (_req: Request, res: Response) => {
    try {
      const isAuthenticated = whatsapp.isAuthenticated();
      const isReady = whatsapp.isReady();
      const hasQr = Boolean(whatsapp.getLatestQrCode());
      const syncStats = whatsapp.getSyncStats();
      const dbStats = whatsapp.getMessageStoreStats();
      const connectionInfo = whatsapp.getConnectionInfo();
      const autoDownload = whatsapp.getAutoDownloadStats();
      const recovery = whatsapp.getRecoveryStats();
      const messageIndex = whatsapp.getMessageIndexStats();
      res.json({
        version: APP_VERSION,
        authenticated: isAuthenticated,
        ready: isReady,
        qrAvailable: hasQr,
        ownJid: whatsapp.getOwnJid(),
        chatCount: syncStats.chatCount,
        messageCount: syncStats.messageCount,
        lastHistorySyncAt: syncStats.lastHistorySyncAt,
        lastChatsSyncAt: syncStats.lastChatsSyncAt,
        lastMessagesSyncAt: syncStats.lastMessagesSyncAt,
        warmupAttempts: syncStats.warmupAttempts,
        warmupInProgress: syncStats.warmupInProgress,
        dbChats: dbStats?.chats ?? 0,
        dbMessages: dbStats?.messages ?? 0,
        dbMedia: dbStats?.media ?? 0,
        dbContacts: dbStats?.contacts ?? 0,
        sessionReplaced: connectionInfo.sessionReplaced,
        lastDisconnectReason: connectionInfo.lastDisconnectReason,
        lastDisconnectAt: connectionInfo.lastDisconnectAt,
        lastRecoveryReason: connectionInfo.lastRecoveryReason,
        lastRecoveryAt: connectionInfo.lastRecoveryAt,
        syncRecoveryAttempts: connectionInfo.syncRecoveryAttempts,
        syncRecoveryInProgress: connectionInfo.syncRecoveryInProgress,
        autoDownload,
        messageIndex,
        recovery,
        timestamp: new Date().toISOString(),
      });
    } catch (error) {
      log.error("Error getting status:", error);
      res.status(500).json({ error: "Failed to get status" });
    }
  });

  app.get("/healthz", (_req: Request, res: Response) => {
    try {
      const health = whatsapp.getHealthStatus();
      const connectionInfo = whatsapp.getConnectionInfo();
      const syncStats = whatsapp.getSyncStats();
      const status = health.ok ? 200 : 503;
      res.status(status).json({
        ok: health.ok,
        reason: health.reason,
        ready: health.ready,
        authenticated: health.authenticated,
        chatCount: health.chatCount,
        syncRecoveryInProgress: health.syncRecoveryInProgress,
        lastDisconnectAt: health.lastDisconnectAt,
        lastDisconnectReason: connectionInfo.lastDisconnectReason,
        lastRecoveryAt: health.lastRecoveryAt,
        lastRecoveryReason: connectionInfo.lastRecoveryReason,
        syncRecoveryAttempts: connectionInfo.syncRecoveryAttempts,
        lastHistorySyncAt: syncStats.lastHistorySyncAt,
        lastChatsSyncAt: syncStats.lastChatsSyncAt,
        lastMessagesSyncAt: syncStats.lastMessagesSyncAt,
        timestamp: new Date().toISOString(),
      });
    } catch (error) {
      log.error("Error getting health status:", error);
      res.status(500).json({ ok: false, reason: "health-check-failed" });
    }
  });

  app.get("/api/settings", (_req: Request, res: Response) => {
    const current = mergedSettings();
    res.json({
      media_public_base_url: current.media_public_base_url || "",
      upload_max_mb: current.upload_max_mb ?? 50,
      upload_enabled: current.upload_enabled ?? true,
      max_files_per_upload: current.max_files_per_upload ?? 1,
      require_upload_token: current.require_upload_token ?? false,
      upload_token: current.upload_token || "",
      auto_download_media: current.auto_download_media ?? false,
      auto_download_max_mb: current.auto_download_max_mb ?? 50,
      auto_select_contact: current.auto_select_contact ?? false,
    });
  });

  app.post(
    "/api/settings",
    express.json({ limit: "1mb" }),
    async (req: Request, res: Response) => {
      const body = req.body || {};
      const updates: Settings = {};

      if (
        body.media_public_base_url !== undefined &&
        typeof body.media_public_base_url !== "string"
      ) {
        res
          .status(400)
          .json({ error: "media_public_base_url must be a string" });
        return;
      }
      if (body.media_public_base_url !== undefined) {
        updates.media_public_base_url = body.media_public_base_url;
      }

      if (
        body.upload_max_mb !== undefined &&
        typeof body.upload_max_mb !== "number"
      ) {
        res.status(400).json({ error: "upload_max_mb must be a number" });
        return;
      }
      if (body.upload_max_mb !== undefined) {
        updates.upload_max_mb = body.upload_max_mb;
      }

      if (
        body.upload_enabled !== undefined &&
        typeof body.upload_enabled !== "boolean"
      ) {
        res.status(400).json({ error: "upload_enabled must be a boolean" });
        return;
      }
      if (body.upload_enabled !== undefined) {
        updates.upload_enabled = body.upload_enabled;
      }

      if (
        body.max_files_per_upload !== undefined &&
        typeof body.max_files_per_upload !== "number"
      ) {
        res
          .status(400)
          .json({ error: "max_files_per_upload must be a number" });
        return;
      }
      if (body.max_files_per_upload !== undefined) {
        updates.max_files_per_upload = body.max_files_per_upload;
      }

      if (
        body.require_upload_token !== undefined &&
        typeof body.require_upload_token !== "boolean"
      ) {
        res
          .status(400)
          .json({ error: "require_upload_token must be a boolean" });
        return;
      }
      if (body.require_upload_token !== undefined) {
        updates.require_upload_token = body.require_upload_token;
      }

      if (
        body.upload_token !== undefined &&
        typeof body.upload_token !== "string"
      ) {
        res.status(400).json({ error: "upload_token must be a string" });
        return;
      }
      if (body.upload_token !== undefined) {
        updates.upload_token = body.upload_token;
      }

      if (
        body.auto_download_media !== undefined &&
        typeof body.auto_download_media !== "boolean"
      ) {
        res
          .status(400)
          .json({ error: "auto_download_media must be a boolean" });
        return;
      }
      if (body.auto_download_media !== undefined) {
        updates.auto_download_media = body.auto_download_media;
      }

      if (
        body.auto_download_max_mb !== undefined &&
        typeof body.auto_download_max_mb !== "number"
      ) {
        res
          .status(400)
          .json({ error: "auto_download_max_mb must be a number" });
        return;
      }
      if (body.auto_download_max_mb !== undefined) {
        updates.auto_download_max_mb = body.auto_download_max_mb;
      }

      if (
        body.auto_select_contact !== undefined &&
        typeof body.auto_select_contact !== "boolean"
      ) {
        res
          .status(400)
          .json({ error: "auto_select_contact must be a boolean" });
        return;
      }
      if (body.auto_select_contact !== undefined) {
        updates.auto_select_contact = body.auto_select_contact;
      }

      const current = mergedSettings();
      const next = normalizeSettings({ ...current, ...updates });
      saveSettings(next);
      applySettings(next);
      res.json({ success: true, settings: next });
    },
  );

  app.get("/api/qr", async (_req: Request, res: Response) => {
    try {
      const qrString = whatsapp.getLatestQrCode();

      if (!qrString) {
        if (whatsapp.isAuthenticated()) {
          res.status(204).end();
          return;
        }
        res.status(204).end();
        return;
      }

      const qrDataUrl = await qrcode.toDataURL(qrString, { type: "image/png" });
      const base64Data = qrDataUrl.split(",")[1];
      const buffer = Buffer.from(base64Data, "base64");

      res.setHeader("Content-Type", "image/png");
      res.setHeader("Cache-Control", "no-cache, no-store, must-revalidate");
      res.setHeader("Pragma", "no-cache");
      res.setHeader("Expires", "0");
      res.send(buffer);
    } catch (error) {
      log.error("Error generating QR code image:", error);
      res.status(500).json({ error: "Failed to generate QR code" });
    }
  });

  app.post("/api/warmup", async (_req: Request, res: Response) => {
    try {
      const result = await whatsapp.runWarmup();
      res.json({ success: true, ...result });
    } catch (error) {
      log.error("Error running warmup:", error);
      res.status(500).json({ error: "Failed to run warmup" });
    }
  });

  app.post("/api/force-resync", async (_req: Request, res: Response) => {
    try {
      res.status(202).json({ success: true, status: "started" });
      setImmediate(async () => {
        try {
          await whatsapp.forceResync();
          log.info("Force resync completed");
        } catch (error) {
          log.error({ err: error }, "Error forcing resync (async)");
        }
      });
    } catch (error) {
      log.error("Error forcing resync:", error);
      res.status(500).json({ error: "Failed to force resync" });
    }
  });

  app.post("/api/restart-wa", async (_req: Request, res: Response) => {
    try {
      res.status(202).json({ success: true, status: "started" });
      setImmediate(async () => {
        try {
          await whatsapp.restart();
          log.info("WhatsApp restart completed");
        } catch (error) {
          log.error({ err: error }, "Error restarting WhatsApp");
        }
      });
    } catch (error) {
      log.error("Error restarting WhatsApp:", error);
      res.status(500).json({ error: "Failed to restart WhatsApp" });
    }
  });

  app.get("/api/avatar/:jid", async (req: Request, res: Response) => {
    try {
      const jid = String(req.params.jid || "").trim();
      if (!jid) {
        res.status(400).end();
        return;
      }
      const url = await whatsapp.getProfilePicUrl(jid);
      if (url) {
        res.redirect(302, url);
      } else {
        res.status(404).end();
      }
    } catch {
      res.status(404).end();
    }
  });

  app.get("/api/chats", (req: Request, res: Response) => {
    try {
      const limit = Math.min(100, Math.max(1, Number(req.query.limit) || 50));
      const offset = Math.max(0, Number(req.query.offset) || 0);
      const search = String(req.query.q || "").trim();
      const result = whatsapp.getChatsPage(limit, offset, search);
      res.json(result);
    } catch (error) {
      log.error({ err: error }, "Error listing chats");
      res.status(500).json({ error: "Failed to list chats" });
    }
  });

  app.get("/api/chats/:jid/messages", (req: Request, res: Response) => {
    try {
      const jid = String(req.params.jid || "").trim();
      if (!jid) {
        res.status(400).json({ error: "Missing chat JID" });
        return;
      }
      const limit = Math.min(100, Math.max(1, Number(req.query.limit) || 50));
      const offset = Math.max(0, Number(req.query.offset) || 0);
      const result = whatsapp.getMessagesPage(jid, limit, offset);
      res.json(result);
    } catch (error) {
      log.error({ err: error }, "Error listing messages");
      res.status(500).json({ error: "Failed to list messages" });
    }
  });

  app.get("/api/message-media", async (req: Request, res: Response) => {
    const id = String(req.query.id || "").trim();
    if (!id) {
      res.status(400).json({ error: "Missing message id" });
      return;
    }
    try {
      await sendMessageMedia(whatsapp, id, res);
    } catch (error) {
      log.warn({ err: error }, "Could not fetch message media");
      if (!res.headersSent) {
        res.status(410).json({
          error: "WhatsApp no longer serves this file.",
        });
      }
    }
  });

  app.get("/api/export/chat/:jid", async (req: Request, res: Response) => {
    try {
      const jid = String(req.params.jid || "").trim();
      if (!jid) {
        res.status(400).json({ error: "Missing chat JID" });
        return;
      }
      const includeMedia =
        String(req.query.include_media || "").toLowerCase() === "true";
      const { chat, messages, media } = await whatsapp.exportChat(
        jid,
        includeMedia,
      );
      if (!chat && messages.length === 0) {
        res.status(404).json({ error: "Chat not found in database" });
        return;
      }

      const safeJid = jid.replace(/[^a-zA-Z0-9._-]/g, "_");
      res.setHeader("Content-Type", "application/zip");
      res.setHeader(
        "Content-Disposition",
        `attachment; filename="chat_${safeJid}.zip"`,
      );

      const archive = archiver("zip", { zlib: { level: 9 } });
      archive.on("error", (err: Error) => {
        log.error({ err }, "Export archive error");
        try {
          res.status(500).end();
        } catch {
          // ignore
        }
      });

      archive.pipe(res);

      const publicBase = (
        runtimeSettings.media_public_base_url ||
        process.env.MEDIA_PUBLIC_BASE_URL ||
        process.env.PUBLIC_BASE_URL ||
        ""
      ).replace(/\/$/, "");
      const mediaEntries = media.map((m) => ({
        message_id: m.message_id,
        filename: m.filename,
        mimetype: m.mimetype,
        size: m.size,
        url: publicBase
          ? `${publicBase}/media/${m.filename}`
          : `/media/${m.filename}`,
      }));

      archive.append(
        JSON.stringify({ chat, messages, media: mediaEntries }, null, 2),
        { name: "chat.json" },
      );

      if (includeMedia) {
        for (const m of media) {
          if (fs.existsSync(m.file_path)) {
            archive.file(m.file_path, { name: path.join("media", m.filename) });
          }
        }
      }

      await archive.finalize();
    } catch (error) {
      log.error("Error exporting chat:", error);
      res.status(500).json({ error: "Failed to export chat" });
    }
  });

  const buildPublicUrl = (urlPath: string) => {
    const publicBase = (
      runtimeSettings.media_public_base_url ||
      process.env.MEDIA_PUBLIC_BASE_URL ||
      process.env.PUBLIC_BASE_URL ||
      ""
    ).replace(/\/$/, "");
    return publicBase ? `${publicBase}${urlPath}` : undefined;
  };

  const getUploadMaxBytes = () => {
    const maxMb =
      runtimeSettings.upload_max_mb ??
      (process.env.UPLOAD_MAX_MB ? Number(process.env.UPLOAD_MAX_MB) : 50);
    return Math.max(1, maxMb || 50) * 1024 * 1024;
  };

  const getMaxFilesPerUpload = () => {
    const maxFiles =
      runtimeSettings.max_files_per_upload ??
      (process.env.UPLOAD_MAX_FILES ? Number(process.env.UPLOAD_MAX_FILES) : 1);
    return Math.max(1, maxFiles || 1);
  };

  const checkUploadAuth = (req: Request): string | null => {
    const uploadEnabled =
      runtimeSettings.upload_enabled ??
      (process.env.UPLOAD_ENABLED
        ? process.env.UPLOAD_ENABLED === "true"
        : true);
    if (!uploadEnabled) {
      return "Upload is disabled";
    }

    const requireToken =
      runtimeSettings.require_upload_token ??
      process.env.REQUIRE_UPLOAD_TOKEN === "true";
    if (!requireToken) return null;

    const configuredToken =
      runtimeSettings.upload_token || process.env.UPLOAD_TOKEN;
    if (!configuredToken) {
      return "Upload token not configured";
    }

    const headerToken = Array.isArray(req.headers["x-upload-token"])
      ? req.headers["x-upload-token"][0]
      : (req.headers["x-upload-token"] as string | undefined);
    const auth = req.headers.authorization;
    const bearer =
      auth && auth.startsWith("Bearer ") ? auth.slice(7) : undefined;
    const provided = bearer || headerToken;

    if (!provided || !tokensMatch(provided, configuredToken)) {
      return "Invalid or missing upload token";
    }
    return null;
  };

  app.post(
    "/api/upload",
    express.json({ limit: "50mb" }),
    async (req: Request, res: Response) => {
      try {
        const authError = checkUploadAuth(req);
        if (authError) {
          res.status(401).json({ error: authError });
          return;
        }

        const { data, filename, mime_type } = req.body || {};
        if (!data || typeof data !== "string") {
          res
            .status(400)
            .json({ error: "Missing data (base64 string expected)" });
          return;
        }

        let base64 = data;
        let inferredMime = mime_type as string | undefined;

        const dataUrlMatch = data.match(/^data:([^;]+);base64,(.*)$/);
        if (dataUrlMatch) {
          inferredMime = inferredMime || dataUrlMatch[1];
          base64 = dataUrlMatch[2];
        }

        const buffer = Buffer.from(base64, "base64");
        if (!buffer.length) {
          res.status(400).json({ error: "Invalid base64 data" });
          return;
        }
        if (buffer.length > getUploadMaxBytes()) {
          res.status(413).json({ error: "File too large" });
          return;
        }

        const originalExt = filename
          ? path.extname(filename).replace(".", "")
          : "";
        const mimeExtMap: Record<string, string> = {
          "audio/ogg": "ogg",
          "audio/opus": "opus",
          "audio/mpeg": "mp3",
          "audio/mp4": "m4a",
          "video/mp4": "mp4",
          "image/jpeg": "jpg",
          "image/png": "png",
          "image/webp": "webp",
          "application/pdf": "pdf",
        };
        const mimeExt = inferredMime
          ? mimeExtMap[inferredMime] ||
            inferredMime.split("/")[1]?.split(";")[0]
          : "";
        const ext =
          (originalExt || mimeExt || "bin").replace(/[^a-zA-Z0-9]/g, "") ||
          "bin";

        const safeBase = filename
          ? path
              .basename(filename)
              .replace(/[^a-zA-Z0-9._-]/g, "_")
              .replace(/\.[^/.]+$/, "")
          : `upload_${randomUUID()}`;
        const savedFilename = `${safeBase}_${Date.now()}.${ext}`;
        const filePath = path.join(mediaDir, savedFilename);

        fs.writeFileSync(filePath, buffer);

        const urlPath = `/media/${savedFilename}`;
        const publicUrl = buildPublicUrl(urlPath);

        res.json({
          filename: savedFilename,
          originalFilename: filename,
          mimetype: inferredMime || "application/octet-stream",
          size: buffer.length,
          savedPath: filePath,
          url: urlPath,
          publicUrl,
        });
      } catch (error) {
        log.error({ err: error }, "Error uploading media");
        res.status(500).json({ error: "Failed to upload media" });
      }
    },
  );

  const storage = multer.diskStorage({
    destination: (
      _req: Request,
      _file: Express.Multer.File,
      cb: (error: Error | null, destination: string) => void,
    ) => cb(null, mediaDir),
    filename: (
      _req: Request,
      file: Express.Multer.File,
      cb: (error: Error | null, filename: string) => void,
    ) => {
      const base = path
        .basename(file.originalname || "upload")
        .replace(/[^a-zA-Z0-9._-]/g, "_")
        .replace(/\.[^/.]+$/, "");
      const ext =
        path.extname(file.originalname || "").replace(/[^a-zA-Z0-9.]/g, "") ||
        "";
      const safeExt = ext.startsWith(".") ? ext : ext ? `.${ext}` : "";
      const savedFilename = `${base}_${Date.now()}_${randomUUID()}${safeExt}`;
      cb(null, savedFilename);
    },
  });

  app.post("/api/upload-multipart", (req: Request, res: Response) => {
    const authError = checkUploadAuth(req);
    if (authError) {
      res.status(401).json({ error: authError });
      return;
    }

    const upload = multer({
      storage,
      limits: { fileSize: getUploadMaxBytes() },
    }).any();
    upload(req, res, (err: any) => {
      if (err) {
        const status = err?.code === "LIMIT_FILE_SIZE" ? 413 : 400;
        res.status(status).json({ error: err.message || "Upload failed" });
        return;
      }
      const files =
        ((req as any).files as Express.Multer.File[] | undefined) || [];
      if (!files.length) {
        res.status(400).json({ error: "Missing file field" });
        return;
      }
      const maxFiles = getMaxFilesPerUpload();
      if (files.length > maxFiles) {
        for (const file of files) {
          try {
            fs.unlinkSync(file.path);
          } catch {
            // best-effort cleanup
          }
        }
        res
          .status(400)
          .json({ error: `Too many files. Max allowed is ${maxFiles}` });
        return;
      }

      const mapped = files.map((file) => {
        const urlPath = `/media/${file.filename}`;
        return {
          filename: file.filename,
          originalFilename: file.originalname,
          mimetype: file.mimetype,
          size: file.size,
          savedPath: file.path,
          url: urlPath,
          publicUrl: buildPublicUrl(urlPath),
        };
      });

      res.json({
        file: mapped[0],
        files: mapped,
      });
    });
  });

  app.post("/api/logout", async (_req: Request, res: Response) => {
    try {
      if (!whatsapp.isAuthenticated()) {
        res.status(400).json({ error: "Not authenticated" });
        return;
      }

      await whatsapp.logout();
      await whatsapp.initialize();

      res.json({
        success: true,
        message:
          "Logged out successfully. New QR code should be available shortly.",
      });
    } catch (error) {
      log.error("Error during logout:", error);
      res.status(500).json({ error: "Failed to logout" });
    }
  });
}
