import { McpServer, CallToolResult } from "@modelcontextprotocol/server";
import { z } from "zod";
import { WhatsAppService } from "../services/whatsapp.js";
import { log } from "../utils/logger.js";

const json = (value: unknown): CallToolResult => ({
  content: [{ type: "text", text: JSON.stringify(value, null, 2) }],
});

/**
 * Notification filters for the /api/events stream. The list of chats where
 * the assistant may reply on its own (auto_reply_chats) is readable here but
 * deliberately has no parameter: only a person can change it, in the admin UI.
 * The same goes for the named streams (one per assistant): readable here,
 * changed only by a person. The filters changed here are those of the main
 * stream.
 */
export function registerNotificationTools(
  server: McpServer,
  whatsappService: WhatsAppService,
): void {
  server.registerTool(
    "get_notification_settings",
    {
      description:
        "Show which incoming WhatsApp messages are sent as notifications to the event stream, in which chats the user allowed the assistant to reply on its own (auto_reply_chats), and the named streams of other assistants (read-only here).",
      inputSchema: z.object({}),
    },
    async (): Promise<CallToolResult> =>
      json({
        ...whatsappService.notifications.getSettings(),
        note: "auto_reply_chats and the named streams can only be changed by the user in the admin UI.",
      }),
  );

  server.registerTool(
    "update_notification_settings",
    {
      description:
        "Change which incoming WhatsApp messages become notifications in the main stream: on/off, all direct chats or only chosen chats, how group messages count, and which chats always notify. Only change what the user asked for. Cannot change auto_reply_chats or the named streams.",
      inputSchema: z.object({
        enabled: z
          .boolean()
          .optional()
          .describe("Turn notifications on or off"),
        scope: z
          .enum(["all", "selected"])
          .optional()
          .describe(
            "all: every direct chat plus groups by the groups rule; selected: only the chats in the always-notify list",
          ),
        groups: z
          .enum(["all", "mentions", "none"])
          .optional()
          .describe(
            "With scope all: every group message, only @mentions of the user, or none",
          ),
        add_chats: z
          .array(z.string().min(1))
          .max(100)
          .optional()
          .describe("Chat JIDs to add to the always-notify list"),
        remove_chats: z
          .array(z.string().min(1))
          .max(100)
          .optional()
          .describe("Chat JIDs to remove from the always-notify list"),
      }),
    },
    async ({
      enabled,
      scope,
      groups,
      add_chats,
      remove_chats,
    }): Promise<CallToolResult> => {
      try {
        const current = whatsappService.notifications.getSettings();
        const removed = new Set(remove_chats ?? []);
        const chats = [...current.chats, ...(add_chats ?? [])].filter(
          (jid) => !removed.has(jid),
        );
        const updated = whatsappService.notifications.updateSettings(
          {
            ...(enabled !== undefined ? { enabled } : {}),
            ...(scope ? { scope } : {}),
            ...(groups ? { groups } : {}),
            ...(add_chats || remove_chats ? { chats } : {}),
          },
          { allowAutoReply: false },
        );
        log.info({ updated }, "Notification settings changed by the assistant");
        return json({ success: true, settings: updated });
      } catch (error) {
        const reason = error instanceof Error ? error.message : String(error);
        return {
          content: [
            {
              type: "text",
              text: `Error updating notification settings: ${reason}`,
            },
          ],
          isError: true,
        };
      }
    },
  );
}
