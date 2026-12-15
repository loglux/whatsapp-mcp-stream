import express, { Request, Response } from "express";
import {
  MAIN_STREAM,
  type NotificationHub,
} from "../services/notifications.js";
import { log } from "../utils/logger.js";

/**
 * Notification REST and stream endpoints:
 *
 * - GET  /api/events: Server-Sent Events, one `message` event per new
 *   incoming message that passes the notification filter. Supports
 *   Last-Event-ID to resume after a reconnect. Heartbeat every 25 s.
 *   `?stream=NAME` selects a named stream (one per assistant); without it,
 *   the main stream. `?stream=all` carries every stream (admin live feed).
 * - GET  /api/notifications/settings
 * - POST /api/notifications/settings: human-facing (admin UI), so it may
 *   also change auto_reply_chats.
 *
 * Like the rest of /api, these have no authentication of their own and are
 * meant to sit behind the gateway.
 */
export function registerEventRoutes(
  app: express.Express,
  hub: NotificationHub,
): void {
  const withNames = () => {
    const settings = hub.getSettings();
    const chat_names: Record<string, string> = {};
    const jids = [...settings.chats, ...settings.auto_reply_chats];
    for (const stream of Object.values(settings.streams)) {
      jids.push(...stream.chats, ...stream.auto_reply_chats);
    }
    for (const jid of jids) {
      chat_names[jid] = hub.chatName(jid);
    }
    return { ...settings, chat_names };
  };

  app.get("/api/notifications/settings", (_req: Request, res: Response) => {
    res.json(withNames());
  });

  app.post(
    "/api/notifications/settings",
    express.json({ limit: "256kb" }),
    (req: Request, res: Response) => {
      try {
        const { chat_names: _ignored, ...patch } = req.body ?? {};
        void _ignored;
        hub.updateSettings(patch, { allowAutoReply: true });
        res.json(withNames());
      } catch (error) {
        res.status(400).json({
          error: error instanceof Error ? error.message : String(error),
        });
      }
    },
  );

  app.get("/api/events", (req: Request, res: Response) => {
    const stream =
      typeof req.query.stream === "string" && req.query.stream
        ? req.query.stream
        : MAIN_STREAM;
    if (!hub.hasStream(stream)) {
      res
        .status(404)
        .json({ error: `No notification stream named "${stream}"` });
      return;
    }
    res.set({
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache, no-transform",
      Connection: "keep-alive",
      "X-Accel-Buffering": "no",
    });
    res.flushHeaders();
    res.write("retry: 5000\n\n");

    const send = (event: { seq: number }) => {
      res.write(
        `id: ${event.seq}\nevent: message\ndata: ${JSON.stringify(event)}\n\n`,
      );
    };
    // Last-Event-ID (or ?since=) replays what the client has not seen yet;
    // 0 means "nothing seen". Without it, the stream starts with new events.
    const resumeFrom = req.get("Last-Event-ID") ?? req.query.since;
    const lastId = Number(resumeFrom);
    if (resumeFrom !== undefined && Number.isFinite(lastId) && lastId >= 0) {
      for (const event of hub.since(lastId, stream)) send(event);
    }
    const unsubscribe = hub.subscribe(send, stream);
    const heartbeat = setInterval(() => res.write(": ping\n\n"), 25_000);
    heartbeat.unref?.();
    log.info(
      { stream, subscribers: hub.subscriberCount },
      "Event stream opened",
    );
    req.on("close", () => {
      clearInterval(heartbeat);
      unsubscribe();
      log.info(
        { stream, subscribers: hub.subscriberCount },
        "Event stream closed",
      );
    });
  });
}
