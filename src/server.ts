import {
  NodeStreamableHTTPServerTransport,
  toNodeHandler,
  toWebRequest,
} from "@modelcontextprotocol/node";
import { SSEServerTransport } from "@modelcontextprotocol/server-legacy/sse";
import { StdioServerTransport } from "@modelcontextprotocol/server/stdio";
import {
  McpServer,
  Implementation,
  createMcpHandler,
  isInitializeRequest,
  isLegacyRequest,
} from "@modelcontextprotocol/server";
import express, { Request, Response } from "express"; // Import Request and Response
import { WhatsAppService } from "./services/whatsapp.js";
import { log } from "./utils/logger.js";
import { BrowserProcessManager } from "./utils/browser-process-manager.js";
import { randomUUID } from "node:crypto";
// Import tool registration functions
import { registerContactTools } from "./tools/contacts.js";
import { registerChatTools } from "./tools/chats.js";
import { registerMessageTools } from "./tools/messages.js";
import { registerMediaTools } from "./tools/media.js";
import { registerAuthTools } from "./tools/auth.js";
import { registerNotificationTools } from "./tools/notifications.js";
import { registerAdminRoutes } from "./http/admin.js";
import { originGuard } from "./http/origin-guard.js";
import { APP_VERSION } from "./core/version.js";
import { registerEventRoutes } from "./http/events.js";
import { SERVER_INSTRUCTIONS } from "./core/server-instructions.js";
import { registerDocResources } from "./resources/docs.js";
import { registerPrompts } from "./resources/prompts.js";

const SERVER_INFO: Implementation = {
  name: "whatsapp-mcp-stream",
  version: APP_VERSION,
};

type ExecutionMetadata = {
  readOnlyHint?: boolean;
  destructiveHint?: boolean;
  idempotentHint?: boolean;
  openWorldHint?: boolean;
};

function parseBooleanEnv(
  value: string | undefined,
  defaultValue = false,
): boolean {
  if (!value) {
    return defaultValue;
  }

  const normalized = value.trim().toLowerCase();
  if (["1", "true", "yes", "on"].includes(normalized)) {
    return true;
  }
  if (["0", "false", "no", "off"].includes(normalized)) {
    return false;
  }

  return defaultValue;
}

const TOOL_EXECUTION_METADATA: Record<string, ExecutionMetadata> = {
  ping: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  get_qr_code: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  check_auth_status: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  send_message: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: false,
    openWorldHint: true,
  },
  send_media: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: false,
    openWorldHint: true,
  },
  send_poll: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: false,
    openWorldHint: true,
  },
  send_reaction: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: false,
    openWorldHint: true,
  },
  mark_read: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: false,
    openWorldHint: true,
  },
  edit_message: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: true,
    openWorldHint: true,
  },
  delete_message: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: true,
    openWorldHint: true,
  },
  stage_media: {
    readOnlyHint: false,
    idempotentHint: false,
    destructiveHint: false,
    openWorldHint: true,
  },
  get_unread_digest: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  send_event: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: false,
    openWorldHint: true,
  },
  get_event_responses: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  schedule_message: {
    readOnlyHint: false,
    idempotentHint: false,
    destructiveHint: false,
    openWorldHint: true,
  },
  list_scheduled_messages: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  cancel_scheduled_message: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: false,
    openWorldHint: false,
  },
  get_notification_settings: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  update_notification_settings: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: false,
    openWorldHint: false,
  },
  get_poll_results: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  logout: {
    readOnlyHint: false,
    idempotentHint: true,
    destructiveHint: true,
    openWorldHint: false,
  },
  force_resync: {
    readOnlyHint: false,
    idempotentHint: false,
    destructiveHint: true,
    openWorldHint: false,
  },
  search_contacts: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: true,
  },
  resolve_contact: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: true,
  },
  get_contact_by_id: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  get_profile_pic: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: true,
  },
  get_group_info: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: true,
  },
  list_chats: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  list_system_chats: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  list_groups: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  get_chat_by_id: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  get_direct_chat_by_contact_number: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  get_chat_by_contact: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  analyze_group_overlaps: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: true,
  },
  find_members_without_direct_chat: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: true,
  },
  find_members_not_in_contacts: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: true,
  },
  run_group_audit: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: true,
  },
  list_messages: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  get_message_by_id: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  search_messages: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  get_message_context: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  get_last_interaction: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
  download_media: {
    readOnlyHint: true,
    idempotentHint: true,
    openWorldHint: false,
  },
};

export class WhatsAppMcpServer {
  public readonly server: McpServer;
  private readonly whatsapp: WhatsAppService;
  private sseTransports: { [sessionId: string]: SSEServerTransport } = {};
  private httpSessions: {
    [sessionId: string]: {
      server: McpServer;
      transport: NodeStreamableHTTPServerTransport;
    };
  } = {};
  private httpRpcRequestMap = new Map<
    string,
    {
      requestId: string;
      startedAt: number;
      methodNames: string[];
    }
  >();
  private browserProcessManager: BrowserProcessManager;

  constructor() {
    this.browserProcessManager = new BrowserProcessManager();
    this.whatsapp = new WhatsAppService();

    this.server = this.createMcpServer();
  }

  private createMcpServer(): McpServer {
    const server = new McpServer(SERVER_INFO, {
      capabilities: {
        logging: {},
      },
      instructions: SERVER_INSTRUCTIONS,
    });

    this.registerTools(server);
    registerDocResources(server);
    registerPrompts(server);
    return server;
  }

  private registerTools(server: McpServer) {
    log.info("Registering MCP tools...");
    registerAuthTools(server, this.whatsapp);
    registerNotificationTools(server, this.whatsapp);
    registerContactTools(server, this.whatsapp);
    registerChatTools(server, this.whatsapp);
    registerMessageTools(server, this.whatsapp);
    registerMediaTools(server, this.whatsapp);

    server.registerTool(
      "ping",
      { description: "Check that the server responds. Returns pong." },
      async () => ({
        content: [{ type: "text", text: "pong" }],
      }),
    );

    // Apply annotations via SDK 1.29+ native support (avoids zodToJsonSchema
    // incompatibility between Zod 3 tool schemas and Zod 4 empty schemas).
    const registeredTools = (server as any)._registeredTools as Record<
      string,
      { annotations?: ExecutionMetadata }
    >;
    for (const [name, meta] of Object.entries(TOOL_EXECUTION_METADATA)) {
      if (registeredTools[name]) {
        registeredTools[name].annotations = meta;
      }
    }

    log.info("MCP tools registered.");
  }

  async start(transportType: "stdio" | "sse" | "http" = "stdio") {
    if (transportType === "stdio") {
      await this.startStdioTransport();
    } else if (transportType === "sse") {
      await this.startSseTransport();
    } else {
      await this.startHttpTransport();
    }

    // Start WhatsApp initialization in the background so admin/UI can load
    log.info(`Initializing WhatsApp client...`);
    try {
      // Clean up any orphaned browser processes before starting
      await this.browserProcessManager.cleanupOrphanedProcesses();

      // Initialize the WhatsApp client without blocking server startup
      this.whatsapp
        .initialize()
        .then(() => {
          log.info("WhatsApp client initialized successfully.");
        })
        .catch((error) => {
          log.error({ err: error }, "Failed to initialize WhatsApp client");
        });
    } catch (error) {
      log.error({ err: error }, "Failed to initialize WhatsApp client");
    }
  }

  private async startStdioTransport() {
    log.info("Starting MCP server with stdio transport...");
    const stdioTransport = new StdioServerTransport();
    // Handle transport errors
    stdioTransport.onerror = (error) => {
      log.error("StdioTransport Error:", error);
    };
    await this.server.connect(stdioTransport);
    log.info("MCP server connected via stdio.");
  }

  /**
   * Gracefully shutdown the server and clean up resources
   * @returns A promise that resolves when shutdown is complete
   */
  async shutdown(): Promise<void> {
    log.info("Shutting down WhatsApp MCP Server...");

    try {
      // First destroy the WhatsApp client to properly close the Puppeteer browser
      // This will also unregister the browser PID
      log.info("Destroying WhatsApp client...");
      await this.whatsapp.destroy();
      log.info("WhatsApp client destroyed successfully");

      // Close all SSE transports if any are active
      const sessionIds = Object.keys(this.sseTransports);
      if (sessionIds.length > 0) {
        log.info(`Closing ${sessionIds.length} active SSE transports...`);
        for (const sessionId of sessionIds) {
          try {
            // Clean up the transport
            delete this.sseTransports[sessionId];
          } catch (error) {
            log.warn(
              { err: error },
              `Error closing SSE transport ${sessionId}`,
            );
          }
        }
      }

      // Final check for any orphaned processes that might have been missed
      try {
        await this.browserProcessManager.cleanupOrphanedProcesses();
      } catch (cleanupError) {
        log.warn(
          { err: cleanupError },
          "Error during final browser process cleanup",
        );
        // Continue with shutdown even if cleanup fails
      }

      log.info("Server shutdown completed successfully");
    } catch (error) {
      log.error({ err: error }, "Error during server shutdown");
      throw error;
    }
  }

  private async startSseTransport(port = 3001) {
    log.info(`Starting MCP server with SSE transport on port ${port}...`);
    const app = express();
    app.use(originGuard);
    app.use(express.json({ limit: "10mb" }));

    this.registerAdminRoutes(app);

    // Endpoint for establishing SSE connection
    app.get("/sse", async (_req: Request, res: Response) => {
      // Prefix req with _
      log.info("SSE connection requested");
      const transport = new SSEServerTransport("/messages", res);
      this.sseTransports[transport.sessionId] = transport;

      // Handle transport errors
      transport.onerror = (error) => {
        log.error(
          { err: error },
          `SSE Transport Error (Session ${transport.sessionId})`,
        );
        // Clean up transport on error
        delete this.sseTransports[transport.sessionId];
      };

      res.on("close", () => {
        log.info(`SSE connection closed (Session ${transport.sessionId})`);
        delete this.sseTransports[transport.sessionId];
        // Optionally call transport.close() or server-side cleanup if needed
      });

      try {
        await this.server.connect(transport);
        log.info(`SSE transport connected (Session ${transport.sessionId})`);
      } catch (error) {
        log.error(
          { err: error },
          `Failed to connect SSE transport (Session ${transport.sessionId})`,
        );
        delete this.sseTransports[transport.sessionId];
        if (!res.headersSent) {
          res.status(500).send("Failed to connect MCP server");
        }
      }
    });

    // Endpoint for receiving messages from the client via POST
    app.post(
      "/messages",
      express.json({ limit: "10mb" }),
      async (req: Request, res: Response) => {
        // Add types
        const sessionId = req.query.sessionId as string;
        const transport = this.sseTransports[sessionId];

        if (transport) {
          log.debug(`Received POST message for session ${sessionId}`);
          try {
            // Pass raw body if needed, or parsed body
            await transport.handlePostMessage(req, res, req.body);
            // handlePostMessage sends the response (202 Accepted or error)
          } catch (error) {
            log.error(
              { err: error },
              `Error handling POST message for session ${sessionId}`,
            );
            // Ensure response is sent if handlePostMessage failed before sending
            if (!res.headersSent) {
              res.status(500).send("Error processing message");
            }
          }
        } else {
          log.warn(`No active SSE transport found for sessionId: ${sessionId}`);
          res
            .status(400)
            .send("No active SSE transport found for this session ID");
        }
      },
    );

    return new Promise<void>((resolve, reject) => {
      const serverInstance = app.listen(port, () => {
        log.info(`SSE server listening on http://localhost:${port}`);
        resolve();
      });

      serverInstance.on("error", (error: Error) => {
        // Add type
        log.error("SSE server failed to start:", error);
        reject(error);
      });
    });
  }

  private async startHttpTransport(port = 3001) {
    const enableJsonResponse = parseBooleanEnv(
      process.env.MCP_HTTP_ENABLE_JSON_RESPONSE,
      true,
    );

    log.info(
      {
        port,
        enableJsonResponse,
      },
      "Starting MCP server with Streamable HTTP transport...",
    );

    // Two protocol generations share /mcp. Clients on 2025-03-26 .. 2025-11-25
    // (initialize + Mcp-Session-Id) keep the sessionful path below, untouched.
    // Requests that carry the 2026-07-28 per-request envelope (no initialize,
    // no session) go to the SDK's strict handler instead. MCP_SERVE_2026=0
    // turns the second path off if it ever misbehaves.
    const serve2026 = parseBooleanEnv(process.env.MCP_SERVE_2026, true);
    const modernNodeHandler = serve2026
      ? toNodeHandler(
          createMcpHandler(() => this.createMcpServer(), { legacy: "reject" }),
          {
            onerror: (error) =>
              log.error({ err: error }, "MCP 2026-07-28 handler error"),
          },
        )
      : null;

    const app = express();
    app.use(originGuard);
    app.use(express.json({ limit: "10mb" }));

    this.registerAdminRoutes(app);

    // Handle POST requests for client-to-server communication
    app.post("/mcp", async (req: Request, res: Response) => {
      const requestId = randomUUID();
      const startedAt = Date.now();
      const body = req.body;
      const methodNames = Array.isArray(body)
        ? body
            .map((message: any) =>
              typeof message?.method === "string" ? message.method : null,
            )
            .filter(Boolean)
        : [typeof body?.method === "string" ? body.method : null].filter(
            Boolean,
          );
      const rpcIds = Array.isArray(body)
        ? body.map((message: any) => message?.id ?? null)
        : [body?.id ?? null];
      const requestKeys = new Set<string>();

      const getRpcRequestKey = (
        activeSessionId: string | null,
        rpcId: string | number | null,
      ): string | null => {
        if (activeSessionId == null || rpcId == null) {
          return null;
        }

        return `${activeSessionId}:${String(rpcId)}`;
      };

      const rememberRequestCorrelation = (activeSessionId: string | null) => {
        for (const rpcId of rpcIds) {
          const key = getRpcRequestKey(activeSessionId, rpcId);
          if (!key) {
            continue;
          }

          this.httpRpcRequestMap.set(key, {
            requestId,
            startedAt,
            methodNames: [...methodNames],
          });
          requestKeys.add(key);
        }
      };

      const isSingleInitializeRequest =
        rpcIds.length === 1 &&
        methodNames.length === 1 &&
        methodNames[0] === "initialize";

      const forgetRequestCorrelation = () => {
        for (const key of requestKeys) {
          this.httpRpcRequestMap.delete(key);
        }
        requestKeys.clear();
      };

      const originalWriteHead = res.writeHead.bind(res);
      const originalWrite = res.write.bind(res);
      const originalEnd = res.end.bind(res);

      res.writeHead = ((...args: any[]) => {
        const [statusCode, maybeHeaders] = args;
        log.info(
          {
            requestId,
            statusCode,
            headerKeys:
              maybeHeaders && typeof maybeHeaders === "object"
                ? Object.keys(maybeHeaders)
                : [],
            durationMs: Date.now() - startedAt,
            writableEnded: res.writableEnded,
          },
          "MCP HTTP response writeHead called",
        );
        return (originalWriteHead as any)(...args);
      }) as typeof res.writeHead;

      res.write = ((chunk: any, ...args: any[]) => {
        const byteLength =
          typeof chunk === "string"
            ? Buffer.byteLength(chunk)
            : Buffer.isBuffer(chunk)
              ? chunk.length
              : null;
        log.info(
          {
            requestId,
            byteLength,
            durationMs: Date.now() - startedAt,
            writableEnded: res.writableEnded,
          },
          "MCP HTTP response write called",
        );
        return originalWrite(chunk, ...args);
      }) as typeof res.write;

      res.end = ((chunk?: any, ...args: any[]) => {
        const byteLength =
          typeof chunk === "string"
            ? Buffer.byteLength(chunk)
            : Buffer.isBuffer(chunk)
              ? chunk.length
              : chunk == null
                ? 0
                : null;
        log.info(
          {
            requestId,
            byteLength,
            durationMs: Date.now() - startedAt,
            writableEnded: res.writableEnded,
          },
          "MCP HTTP response end called",
        );
        return originalEnd(chunk, ...args);
      }) as typeof res.end;

      res.on("finish", () => {
        forgetRequestCorrelation();
        log.info(
          {
            requestId,
            statusCode: res.statusCode,
            durationMs: Date.now() - startedAt,
            writableEnded: res.writableEnded,
          },
          "MCP HTTP response finished",
        );
      });

      res.on("close", () => {
        forgetRequestCorrelation();
        log.info(
          {
            requestId,
            statusCode: res.statusCode,
            durationMs: Date.now() - startedAt,
            writableEnded: res.writableEnded,
            destroyed: res.destroyed,
          },
          "MCP HTTP response closed",
        );
      });

      // Check for existing session ID
      const sessionId = req.headers["mcp-session-id"] as string | undefined;
      log.info(
        {
          requestId,
          httpMethod: req.method,
          path: req.path,
          sessionId: sessionId || null,
          accept: req.headers.accept || null,
          contentType: req.headers["content-type"] || null,
          rpcIds,
          methodNames,
          isInitialize: Boolean(body && isInitializeRequest(body)),
          // Which protocol revision the client speaks: the header (2025-06-18
          // and later) or the initialize params; "none" for the 2025-03-26 flow.
          protocolVersion:
            (req.headers["mcp-protocol-version"] as string | undefined) ??
            (body && isInitializeRequest(body)
              ? ((body as any).params?.protocolVersion ?? null)
              : null),
          enableJsonResponse,
        },
        "Incoming MCP HTTP request",
      );

      if (
        modernNodeHandler &&
        !(await isLegacyRequest(await toWebRequest(req, req.body), req.body))
      ) {
        log.info(
          { requestId },
          "Routing MCP request to the 2026-07-28 handler",
        );
        await modernNodeHandler(req, res, req.body);
        return;
      }

      let transport: NodeStreamableHTTPServerTransport;
      let server = this.server;
      let transportSource: "existing-session" | "new-initialize" =
        "existing-session";

      if (sessionId && this.httpSessions[sessionId]) {
        transport = this.httpSessions[sessionId].transport;
        server = this.httpSessions[sessionId].server;
        log.info(
          {
            requestId,
            requestedSessionId: sessionId,
          },
          "Resolved MCP HTTP transport from existing session map",
        );
      } else if (sessionId && !this.httpSessions[sessionId]) {
        // 404 tells the client its session is gone (for example after a
        // restart) and that it has to initialize again.
        res.status(404).json({
          jsonrpc: "2.0",
          error: {
            code: -32001,
            message: "Session not found",
          },
          id: req.body?.id ?? null,
        });
        return;
      } else if (!sessionId && isInitializeRequest(req.body)) {
        transportSource = "new-initialize";
        server = this.createMcpServer();
        transport = new NodeStreamableHTTPServerTransport({
          enableJsonResponse,
          sessionIdGenerator: () => randomUUID(),
          onsessioninitialized: (newSessionId: string) => {
            this.httpSessions[newSessionId] = {
              server,
              transport,
            };
            rememberRequestCorrelation(newSessionId);
            log.info(
              {
                requestId,
                sessionId: newSessionId,
                transportInstanceId: (
                  transport as NodeStreamableHTTPServerTransport & {
                    __transportInstanceId?: string;
                  }
                ).__transportInstanceId,
              },
              "MCP HTTP session initialized",
            );
          },
        });

        transport.onclose = () => {
          if (transport.sessionId) {
            log.info(
              {
                requestId,
                sessionId: transport.sessionId,
                transportInstanceId: (
                  transport as NodeStreamableHTTPServerTransport & {
                    __transportInstanceId?: string;
                  }
                ).__transportInstanceId,
              },
              "MCP HTTP transport closed",
            );
            delete this.httpSessions[transport.sessionId];
          }
        };

        await server.connect(transport);
      } else {
        res.status(400).json({
          jsonrpc: "2.0",
          error: {
            code: -32000,
            message: "Bad Request: No valid session ID provided",
          },
          id: null,
        });
        return;
      }

      rememberRequestCorrelation(transport.sessionId || sessionId || null);

      const maybeWrappedTransport =
        transport as NodeStreamableHTTPServerTransport & {
          __transportInstanceId?: string;
          __responseLoggingWrapped?: boolean;
          __currentRequestContext?: {
            requestId: string;
            startedAt: number;
            methodNames: string[];
            rpcIds: Array<string | number | null>;
          } | null;
          send: (
            message: unknown,
            options?: {
              relatedRequestId?: string | number | null;
            },
          ) => Promise<void>;
        };

      if (!maybeWrappedTransport.__transportInstanceId) {
        maybeWrappedTransport.__transportInstanceId = randomUUID();
      }

      log.info(
        {
          requestId,
          requestedSessionId: sessionId || null,
          resolvedSessionId: transport.sessionId || null,
          transportSource,
          transportInstanceId: maybeWrappedTransport.__transportInstanceId,
        },
        "Selected MCP HTTP transport",
      );

      if (!maybeWrappedTransport.__responseLoggingWrapped) {
        const originalSend = maybeWrappedTransport.send.bind(
          maybeWrappedTransport,
        );
        maybeWrappedTransport.send = async (message, options) => {
          const relatedRequestId =
            options?.relatedRequestId ?? (message as any)?.id ?? null;
          const correlationKey = getRpcRequestKey(
            maybeWrappedTransport.sessionId || null,
            typeof relatedRequestId === "string" ||
              typeof relatedRequestId === "number"
              ? relatedRequestId
              : null,
          );
          const correlatedRequest = correlationKey
            ? this.httpRpcRequestMap.get(correlationKey)
            : undefined;
          const fallbackRequest =
            !correlatedRequest &&
            (maybeWrappedTransport.__currentRequestContext?.rpcIds.some(
              (rpcId) => rpcId === relatedRequestId,
            ) ||
              (relatedRequestId == null &&
                isSingleInitializeRequest &&
                maybeWrappedTransport.__currentRequestContext != null))
              ? maybeWrappedTransport.__currentRequestContext
              : undefined;
          const effectiveRequest = correlatedRequest || fallbackRequest;
          const messageType = (message as any)?.method
            ? "request-or-notification"
            : (message as any)?.result !== undefined
              ? "response"
              : (message as any)?.error !== undefined
                ? "error"
                : "unknown";

          log.info(
            {
              requestId: effectiveRequest?.requestId || null,
              sessionId: maybeWrappedTransport.sessionId || null,
              transportInstanceId: maybeWrappedTransport.__transportInstanceId,
              relatedRequestId,
              messageType,
              correlationFound: Boolean(effectiveRequest),
              requestMethodNames: effectiveRequest?.methodNames || [],
              durationMs: effectiveRequest
                ? Date.now() - effectiveRequest.startedAt
                : null,
            },
            "MCP transport.send called",
          );

          await originalSend(message, options);

          log.info(
            {
              requestId: effectiveRequest?.requestId || null,
              sessionId: maybeWrappedTransport.sessionId || null,
              transportInstanceId: maybeWrappedTransport.__transportInstanceId,
              relatedRequestId,
              messageType,
              correlationFound: Boolean(effectiveRequest),
              requestMethodNames: effectiveRequest?.methodNames || [],
              durationMs: effectiveRequest
                ? Date.now() - effectiveRequest.startedAt
                : null,
            },
            "MCP transport.send resolved",
          );
        };
        maybeWrappedTransport.__responseLoggingWrapped = true;
      }

      maybeWrappedTransport.__currentRequestContext = {
        requestId,
        startedAt,
        methodNames: [...methodNames],
        rpcIds: [...rpcIds],
      };

      log.info(
        {
          requestId,
          sessionId: transport.sessionId || sessionId || null,
          serverType: server === this.server ? "shared-root" : "http-session",
          transportInstanceId: maybeWrappedTransport.__transportInstanceId,
        },
        "Dispatching MCP HTTP request to transport",
      );
      await transport.handleRequest(req, res, req.body);
      maybeWrappedTransport.__currentRequestContext = null;
      log.info(
        {
          requestId,
          sessionId: transport.sessionId || sessionId || null,
          serverType: server === this.server ? "shared-root" : "http-session",
          transportInstanceId: maybeWrappedTransport.__transportInstanceId,
          durationMs: Date.now() - startedAt,
        },
        "transport.handleRequest resolved",
      );
    });

    const handleSessionRequest = async (
      req: Request,
      res: Response,
    ): Promise<void> => {
      const sessionId = req.headers["mcp-session-id"] as string | undefined;
      if (!sessionId) {
        res.status(400).send("Missing session ID");
        return;
      }
      if (!this.httpSessions[sessionId]) {
        res.status(404).send("Session not found");
        return;
      }
      const transport = this.httpSessions[sessionId].transport;
      await transport.handleRequest(req, res);
    };

    // Handle GET requests for server-to-client notifications via SSE
    app.get("/mcp", handleSessionRequest);
    // Handle DELETE requests for session termination
    app.delete("/mcp", handleSessionRequest);

    return new Promise<void>((resolve, reject) => {
      const serverInstance = app.listen(port, () => {
        log.info(
          `Streamable HTTP server listening on http://localhost:${port}/mcp`,
        );
        resolve();
      });

      serverInstance.on("error", (error: Error) => {
        log.error("Streamable HTTP server failed to start:", error);
        reject(error);
      });
    });
  }

  private registerAdminRoutes(app: express.Express) {
    registerAdminRoutes(app, this.whatsapp);
    registerEventRoutes(app, this.whatsapp.notifications);
  }

  // Add methods for registering specific tool groups if needed
}
