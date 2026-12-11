import {
  McpServer,
  CallToolResult,
  ImageContent,
  AudioContent,
  TextContent,
} from "@modelcontextprotocol/server";
import { z } from "zod";
import { WhatsAppService } from "../services/whatsapp.js";
import { log } from "../utils/logger.js";
import { AudioUtils } from "../utils/audio.js";
import fs from "fs";
import path from "path";
import os from "os";
import crypto from "crypto";
import { fetchRemoteMedia } from "../utils/safe-fetch.js";
import { resolveReadableMediaPath } from "../utils/media-paths.js";
import { fileTypeFromBuffer } from "file-type";

export function registerMediaTools(
  server: McpServer,
  whatsappService: WhatsAppService,
): void {
  log.info("Registering media tools...");

  server.registerTool(
    "send_media",
    {
      description: "Send media (image, video, document, audio) via WhatsApp.",
      inputSchema: z.object({
        recipient_jid: z
          .string()
          .describe(
            "The recipient JID (e.g., 123456789@s.whatsapp.net or 123456789-12345678@g.us)",
          ),
        media_path: z
          .string()
          .optional()
          .describe("Absolute path to the local media file"),
        media_url: z
          .string()
          .url()
          .optional()
          .describe("URL of the media file"),
        media_content: z
          .string()
          .optional()
          .describe("Base64 encoded media content"),
        mime_type: z
          .string()
          .optional()
          .describe(
            "MIME type of the media_content (required if using media_content)",
          ),
        filename: z
          .string()
          .optional()
          .describe(
            "Filename for the media (recommended if using media_content)",
          ),
        caption: z
          .string()
          .optional()
          .describe("Optional caption for the media"),
        as_audio_message: z
          .boolean()
          .optional()
          .default(false)
          .describe(
            "Send audio specifically as a voice note (requires ffmpeg for conversion if not opus/ogg)",
          ),
        reply_to: z
          .string()
          .min(1)
          .optional()
          .describe(
            "Optional message id to reply to (quoted reply), as returned by list_messages / search_messages (<chat_jid>:<message_key_id>). Must be a message from the same chat.",
          ),
        idempotency_key: z
          .string()
          .min(1)
          .max(200)
          .optional()
          .describe(
            "Optional idempotency key. Repeating the same send_media request with the same key returns the original result instead of sending again.",
          ),
        include_full_data: z
          .boolean()
          .optional()
          .default(false)
          .describe("Whether to include the full base64 data in the response"),
      }),
    },
    async ({
      recipient_jid,
      media_path,
      media_url,
      media_content,
      mime_type,
      filename,
      caption,
      as_audio_message,
      reply_to,
      idempotency_key,
      include_full_data = false,
    }): Promise<CallToolResult> => {
      let input: string | null = null;
      let inputType: "path" | "url" | "base64" | null = null;

      if (media_path) {
        input = media_path;
        inputType = "path";
      } else if (media_url) {
        input = media_url;
        inputType = "url";
      } else if (media_content) {
        if (!mime_type) {
          return {
            content: [
              {
                type: "text",
                text: "mime_type is required when using media_content",
              },
            ],
            isError: true,
          };
        }
        input = media_content;
        inputType = "base64";
      }

      if (!input || !inputType) {
        return {
          content: [
            {
              type: "text",
              text: "One of media_path, media_url, or media_content must be provided",
            },
          ],
          isError: true,
        };
      }

      if (inputType === "path") {
        try {
          input = resolveReadableMediaPath(input);
        } catch (error) {
          return {
            content: [
              {
                type: "text",
                text:
                  error instanceof Error
                    ? error.message
                    : "This file path is not allowed.",
              },
            ],
            isError: true,
          };
        }
      }

      try {
        const requestFingerprint = crypto
          .createHash("sha256")
          .update(
            JSON.stringify({
              recipient_jid,
              media_path: media_path || null,
              media_url: media_url || null,
              media_content: media_content || null,
              mime_type: mime_type || null,
              filename: filename || null,
              caption: caption || null,
              as_audio_message,
              reply_to: reply_to || null,
            }),
          )
          .digest("hex");
        let sentMessage: any;
        let finalMediaPath = media_path;

        if (as_audio_message) {
          let audioPath: string;
          let tempFilePath: string | null = null;
          let needsCleanup = false;

          if (inputType === "path") {
            audioPath = input;
          } else if (inputType === "url") {
            const buffer = await fetchRemoteMedia(input);
            const detected = await fileTypeFromBuffer(buffer);
            const ext = detected?.ext || "bin";
            tempFilePath = path.join(
              os.tmpdir(),
              `whatsapp_audio_${Date.now()}.${ext}`,
            );
            fs.writeFileSync(tempFilePath, buffer);
            audioPath = tempFilePath;
            needsCleanup = true;
          } else {
            const buffer = Buffer.from(input, "base64");
            const detected = await fileTypeFromBuffer(buffer);
            const ext = detected?.ext || "bin";
            tempFilePath = path.join(
              os.tmpdir(),
              `whatsapp_audio_${Date.now()}.${ext}`,
            );
            fs.writeFileSync(tempFilePath, buffer);
            audioPath = tempFilePath;
            needsCleanup = true;
          }

          try {
            if (!audioPath.endsWith(".ogg")) {
              const convertedPath =
                await AudioUtils.convertToOpusOggTemp(audioPath);
              if (needsCleanup && tempFilePath && fs.existsSync(tempFilePath)) {
                fs.unlinkSync(tempFilePath);
              }
              tempFilePath = convertedPath;
              needsCleanup = true;
              audioPath = convertedPath;
              finalMediaPath = audioPath;
            }

            sentMessage = await whatsappService.sendMedia(
              recipient_jid,
              audioPath,
              caption,
              true,
              {
                idempotencyKey: idempotency_key,
                requestFingerprint,
                replyTo: reply_to,
              },
            );
          } finally {
            if (needsCleanup && tempFilePath && fs.existsSync(tempFilePath)) {
              fs.unlinkSync(tempFilePath);
            }
          }
        } else {
          if (inputType === "base64") {
            sentMessage = await whatsappService.sendMediaFromBase64(
              recipient_jid,
              input,
              mime_type!,
              filename,
              caption,
              false,
              {
                idempotencyKey: idempotency_key,
                requestFingerprint,
                replyTo: reply_to,
              },
            );
          } else {
            sentMessage = await whatsappService.sendMedia(
              recipient_jid,
              input,
              caption,
              false,
              {
                idempotencyKey: idempotency_key,
                requestFingerprint,
                replyTo: reply_to,
              },
            );
            if (inputType === "path") {
              finalMediaPath = input;
            }
          }
        }

        const messageId =
          sentMessage?.key?.remoteJid && sentMessage?.key?.id
            ? `${sentMessage.key.remoteJid}:${sentMessage.key.id}`
            : undefined;

        const result: any = {
          success: true,
          message: `Media (${as_audio_message ? "audio message" : "file"}) sent successfully.`,
          messageId: messageId || "unknown",
          timestamp: Number(sentMessage?.messageTimestamp || Date.now() / 1000),
          filePathUsed: finalMediaPath,
          deduplicated: Boolean(sentMessage?.__deduplicated),
          idempotencyKey: idempotency_key || null,
          replyTo: reply_to || null,
        };

        if (include_full_data && inputType === "base64") {
          result.mediaData = media_content;
          result.mimeType = mime_type;
        } else if (
          include_full_data &&
          inputType === "path" &&
          input &&
          fs.existsSync(input)
        ) {
          const buffer = fs.readFileSync(input);
          result.mediaData = buffer.toString("base64");
          const detectedType = await fileTypeFromBuffer(buffer);
          result.mimeType = detectedType?.mime || "application/octet-stream";
        }

        return {
          content: [{ type: "text", text: JSON.stringify(result, null, 2) }],
        };
      } catch (error: any) {
        log.error(`Error in send_media tool to ${recipient_jid}:`, error);
        return {
          content: [
            {
              type: "text",
              text: `Error sending media to ${recipient_jid}: ${error.message}`,
            },
          ],
          isError: true,
        };
      }
    },
  );

  server.registerTool(
    "download_media",
    {
      description:
        "Download media from a WhatsApp message and return its content.",
      inputSchema: z.object({
        message_id: z.string().describe("The message ID in the format jid:id"),
        include_full_data: z
          .boolean()
          .optional()
          .default(false)
          .describe("Whether to include the full base64 data in the response"),
        save_to_disk: z
          .boolean()
          .optional()
          .default(false)
          .describe("Whether to save media to disk and return a local URL"),
      }),
    },
    async ({
      message_id,
      include_full_data = false,
      save_to_disk = false,
    }): Promise<CallToolResult> => {
      try {
        const media = await whatsappService.downloadMedia(message_id);
        if (!media) {
          return {
            content: [
              {
                type: "text",
                text: `Media not found or failed to download for message: ${message_id}`,
              },
            ],
            isError: true,
          };
        }

        const metadata: any = {
          filename: media.filename || "unknown",
          mimetype: media.mimetype,
          filesize: media.filesize || "unknown",
        };

        if (save_to_disk) {
          const mediaDir =
            process.env.MEDIA_DIR || path.join(process.cwd(), "media");
          if (!fs.existsSync(mediaDir)) {
            fs.mkdirSync(mediaDir, { recursive: true });
          }
          const baseName = message_id.replace(/[^a-zA-Z0-9_-]/g, "_");
          const originalExt = media.filename
            ? path.extname(media.filename).replace(".", "")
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
          const mimeExt = media.mimetype
            ? mimeExtMap[media.mimetype] ||
              media.mimetype.split("/")[1]?.split(";")[0]
            : "";
          const ext = originalExt || mimeExt || "bin";
          const safeExt = ext.replace(/[^a-zA-Z0-9]/g, "") || "bin";
          const filename = `${baseName}.${safeExt}`;
          const filePath = path.join(mediaDir, filename);
          fs.writeFileSync(filePath, media.data);
          const urlPath = `/media/${filename}`;
          const publicBase = (
            process.env.MEDIA_PUBLIC_BASE_URL ||
            process.env.PUBLIC_BASE_URL ||
            ""
          ).replace(/\/$/, "");
          metadata.savedPath = filePath;
          metadata.savedFilename = filename;
          metadata.url = urlPath;
          if (publicBase) {
            metadata.publicUrl = `${publicBase}${urlPath}`;
          }
          if (media.filename) {
            metadata.originalFilename = media.filename;
          } else {
            metadata.filename = filename;
          }
        }

        const metadataContent: TextContent = {
          type: "text",
          text: JSON.stringify(metadata, null, 2),
        };

        const contentArray: Array<TextContent | ImageContent | AudioContent> = [
          metadataContent,
        ];

        if (include_full_data) {
          const base64 = media.data.toString("base64");
          if (media.mimetype.startsWith("image/")) {
            contentArray.push({
              type: "image",
              data: base64,
              mimeType: media.mimetype,
            });
          } else if (media.mimetype.startsWith("audio/")) {
            contentArray.push({
              type: "audio",
              data: base64,
              mimeType: media.mimetype,
            });
          } else {
            contentArray.push({ type: "text", text: base64 });
          }
        }

        return { content: contentArray };
      } catch (error: any) {
        log.error(
          `Error in download_media tool for message ${message_id}:`,
          error,
        );
        return {
          content: [
            {
              type: "text",
              text: `Error downloading media for message ${message_id}: ${error.message}`,
            },
          ],
          isError: true,
        };
      }
    },
  );

  server.registerTool(
    "stage_media",
    {
      description:
        "Save a file to the server's media directory and return its local path. Use the returned saved_path in send_media (media_path) to send the same file to multiple recipients without re-uploading. Accepts either a URL (server downloads it) or base64 content.",
      inputSchema: z.object({
        media_url: z
          .string()
          .url()
          .optional()
          .describe("URL of the file to download and stage"),
        media_content: z
          .string()
          .optional()
          .describe("Base64 encoded file content"),
        mime_type: z
          .string()
          .optional()
          .describe("MIME type (required when using media_content)"),
        filename: z
          .string()
          .optional()
          .describe("Desired filename (with extension)"),
      }),
    },
    async ({
      media_url,
      media_content,
      mime_type,
      filename,
    }): Promise<CallToolResult> => {
      if (!media_url && !media_content) {
        return {
          content: [
            {
              type: "text",
              text: "One of media_url or media_content must be provided",
            },
          ],
          isError: true,
        };
      }
      if (media_content && !mime_type) {
        return {
          content: [
            {
              type: "text",
              text: "mime_type is required when using media_content",
            },
          ],
          isError: true,
        };
      }

      try {
        const mediaDir =
          process.env.MEDIA_DIR || path.join(process.cwd(), "media");
        if (!fs.existsSync(mediaDir)) {
          fs.mkdirSync(mediaDir, { recursive: true });
        }

        let buffer: Buffer;
        let detectedMime: string | undefined;
        let detectedExt: string | undefined;

        if (media_url) {
          buffer = await fetchRemoteMedia(media_url);
          const detected = await fileTypeFromBuffer(buffer);
          detectedMime = detected?.mime;
          detectedExt = detected?.ext;
          if (!filename) {
            try {
              const urlBase = path.basename(new URL(media_url).pathname);
              if (urlBase && urlBase.includes(".")) filename = urlBase;
            } catch {
              // ignore
            }
          }
        } else {
          buffer = Buffer.from(media_content!, "base64");
          const detected = await fileTypeFromBuffer(buffer);
          detectedMime = detected?.mime;
          detectedExt = detected?.ext;
        }

        const finalMime =
          detectedMime || mime_type || "application/octet-stream";

        const mimeExtMap: Record<string, string> = {
          "application/pdf": "pdf",
          "application/vnd.openxmlformats-officedocument.wordprocessingml.document":
            "docx",
          "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet":
            "xlsx",
          "application/vnd.openxmlformats-officedocument.presentationml.presentation":
            "pptx",
          "application/msword": "doc",
          "application/vnd.ms-excel": "xls",
          "text/plain": "txt",
          "text/csv": "csv",
          "application/zip": "zip",
          "audio/ogg": "ogg",
          "audio/mpeg": "mp3",
          "video/mp4": "mp4",
          "image/jpeg": "jpg",
          "image/png": "png",
          "image/webp": "webp",
        };

        const ext =
          detectedExt ||
          (filename ? path.extname(filename).replace(".", "") : "") ||
          mimeExtMap[finalMime] ||
          finalMime.split("/")[1]?.split(";")[0] ||
          "bin";

        const baseName = filename
          ? path
              .basename(filename)
              .replace(/[^a-zA-Z0-9._-]/g, "_")
              .replace(/\.[^/.]+$/, "")
          : `staged_${crypto.randomUUID()}`;
        const savedFilename = `${baseName}_${Date.now()}.${ext}`;
        const savedPath = path.join(mediaDir, savedFilename);

        fs.writeFileSync(savedPath, buffer);

        return {
          content: [
            {
              type: "text",
              text: JSON.stringify(
                {
                  success: true,
                  saved_path: savedPath,
                  filename: savedFilename,
                  url: `/media/${savedFilename}`,
                  size: buffer.length,
                  mimetype: finalMime,
                },
                null,
                2,
              ),
            },
          ],
        };
      } catch (error: any) {
        log.error("Error in stage_media tool:", error);
        return {
          content: [
            { type: "text", text: `Error staging media: ${error.message}` },
          ],
          isError: true,
        };
      }
    },
  );

  log.info("Media tools registered.");
}
