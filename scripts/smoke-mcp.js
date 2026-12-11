#!/usr/bin/env node

const baseUrl = process.env.MCP_BASE_URL || "http://localhost:3003";
const mcpUrl = `${baseUrl.replace(/\/$/, "")}/mcp`;

function parseSseData(text) {
  const line = text.split("\n").find((l) => l.startsWith("data: "));
  if (line) {
    try {
      return JSON.parse(line.slice(6));
    } catch {
      // Fall through to direct-JSON parsing.
    }
  }
  // MCP_HTTP_ENABLE_JSON_RESPONSE=1 makes the server return raw JSON-RPC.
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

async function initSession() {
  const payload = {
    jsonrpc: "2.0",
    id: 1,
    method: "initialize",
    params: {
      protocolVersion: "2024-11-05",
      capabilities: {},
      clientInfo: { name: "smoke-mcp", version: "1.0.0" },
    },
  };
  const res = await fetch(mcpUrl, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/json, text/event-stream",
    },
    body: JSON.stringify(payload),
  });
  const body = await res.text();
  return {
    status: res.status,
    sessionId: res.headers.get("mcp-session-id"),
    parsed: parseSseData(body),
  };
}

async function callTool(sessionId, id, name, args = {}) {
  const payload = {
    jsonrpc: "2.0",
    id,
    method: "tools/call",
    params: { name, arguments: args },
  };
  const res = await fetch(mcpUrl, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/json, text/event-stream",
      "mcp-session-id": sessionId,
    },
    body: JSON.stringify(payload),
  });
  const body = await res.text();
  return {
    status: res.status,
    parsed: parseSseData(body),
  };
}

function textFromResult(parsed) {
  const first = parsed?.result?.content?.[0];
  if (!first) return "";
  return first.type === "text" ? first.text : `[${first.type}]`;
}

function shortText(v, max = 180) {
  if (typeof v !== "string") return "";
  return v.length > max ? `${v.slice(0, max)}...` : v;
}

function isOk(entry) {
  return entry.ok && !entry.isError;
}

// 2026-07-28 requests carry the protocol version and client capabilities in
// _meta on every call and have no initialize / session. Skipped (not failed)
// when the server has MCP_SERVE_2026=0.
async function modernCall(id, method, params = {}, name) {
  const meta = {
    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
    "io.modelcontextprotocol/clientCapabilities": {},
  };
  const response = await fetch(mcpUrl, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      accept: "application/json, text/event-stream",
      "mcp-protocol-version": "2026-07-28",
      "mcp-method": method,
      ...(name ? { "mcp-name": name } : {}),
    },
    body: JSON.stringify({
      jsonrpc: "2.0",
      id,
      method,
      params: { ...params, _meta: meta },
    }),
  });
  return {
    status: response.status,
    parsed: parseSseData(await response.text()),
  };
}

async function main() {
  const report = [];
  let toolId = 10;

  const init = await initSession();
  report.push({
    step: "initialize",
    ok: init.status === 200 && Boolean(init.sessionId),
    status: init.status,
    isError: Boolean(init.parsed?.error),
    brief: init.sessionId ? `session=${init.sessionId}` : "no session id",
  });

  if (!init.sessionId) {
    console.log(JSON.stringify({ summary: { ok: false }, report }, null, 2));
    process.exit(1);
  }

  const discover = await modernCall(900, "server/discover");
  const modernEnabled = discover.status === 200;
  if (modernEnabled) {
    const list = await modernCall(901, "tools/list");
    const ping = await modernCall(
      902,
      "tools/call",
      { name: "ping", arguments: {} },
      "ping",
    );
    report.push({
      step: "2026-07-28 server/discover",
      ok:
        discover.parsed?.result?.supportedVersions?.includes("2026-07-28") ===
        true,
      status: discover.status,
    });
    report.push({
      step: "2026-07-28 tools/list",
      ok: list.status === 200 && (list.parsed?.result?.tools?.length ?? 0) > 0,
      status: list.status,
    });
    report.push({
      step: "2026-07-28 tools/call ping",
      ok: ping.status === 200 && ping.parsed?.result?.resultType === "complete",
      status: ping.status,
    });
  } else {
    report.push({
      step: "2026-07-28 (skipped: not served)",
      ok: true,
      status: discover.status,
    });
  }

  const testMatrix = [
    { name: "ping", args: {}, expectToolError: false },
    { name: "check_auth_status", args: {}, expectToolError: false },
    {
      name: "list_chats",
      args: { limit: 3, include_last_message: true },
      expectToolError: false,
    },
    {
      name: "list_groups",
      args: { limit: 3, include_last_message: true },
      expectToolError: false,
    },
    { name: "list_system_chats", args: { limit: 10 }, expectToolError: false },
    {
      name: "search_contacts",
      args: { query: "anna" },
      expectToolError: false,
    },
    {
      name: "search_messages",
      args: { query: "спасибо", limit: 3 },
      expectToolError: false,
    },
    {
      name: "download_media",
      args: {
        message_id: "nope:nope",
        include_full_data: false,
        save_to_disk: false,
      },
      expectToolError: true,
    },
  ];

  let firstChatId = "";
  let firstMessageId = "";

  for (const test of testMatrix) {
    const res = await callTool(init.sessionId, toolId++, test.name, test.args);
    const toolError = Boolean(res.parsed?.result?.isError);
    const text = textFromResult(res.parsed);
    report.push({
      step: test.name,
      ok: res.status === 200 && !res.parsed?.error,
      status: res.status,
      isError: toolError,
      expectedToolError: test.expectToolError,
      brief: shortText(text),
    });
    if (test.name === "list_chats" && typeof text === "string") {
      try {
        const arr = JSON.parse(text);
        if (Array.isArray(arr) && arr[0]?.id) firstChatId = arr[0].id;
      } catch {
        // ignore
      }
    }
    if (test.name === "search_messages" && typeof text === "string") {
      try {
        const arr = JSON.parse(text);
        if (Array.isArray(arr) && arr[0]?.id) firstMessageId = arr[0].id;
      } catch {
        // ignore
      }
    }
  }

  if (firstMessageId) {
    const byMsgId = await callTool(
      init.sessionId,
      toolId++,
      "get_message_by_id",
      { message_id: firstMessageId },
    );
    report.push({
      step: "get_message_by_id",
      ok: byMsgId.status === 200 && !byMsgId.parsed?.error,
      status: byMsgId.status,
      isError: Boolean(byMsgId.parsed?.result?.isError),
      expectedToolError: false,
      brief: shortText(textFromResult(byMsgId.parsed)),
    });
  }

  if (firstChatId) {
    const byId = await callTool(init.sessionId, toolId++, "get_chat_by_id", {
      jid: firstChatId,
    });
    const last = await callTool(
      init.sessionId,
      toolId++,
      "get_last_interaction",
      { jid: firstChatId },
    );
    report.push({
      step: "get_chat_by_id",
      ok: byId.status === 200 && !byId.parsed?.error,
      status: byId.status,
      isError: Boolean(byId.parsed?.result?.isError),
      expectedToolError: false,
      brief: shortText(textFromResult(byId.parsed)),
    });
    report.push({
      step: "get_last_interaction",
      ok: last.status === 200 && !last.parsed?.error,
      status: last.status,
      isError: Boolean(last.parsed?.result?.isError),
      expectedToolError: false,
      brief: shortText(textFromResult(last.parsed)),
    });
  }

  let hardFailCount = 0;
  for (const entry of report) {
    if (!entry.ok) hardFailCount += 1;
    if (
      "expectedToolError" in entry &&
      entry.isError !== entry.expectedToolError
    ) {
      hardFailCount += 1;
    }
  }

  const summary = {
    baseUrl,
    mcpUrl,
    total: report.length,
    hardFailCount,
    ok: hardFailCount === 0,
  };

  console.log(JSON.stringify({ summary, report }, null, 2));
  process.exit(summary.ok ? 0 : 1);
}

main().catch((error) => {
  console.error("[smoke-mcp] fatal:", error?.stack || String(error));
  process.exit(1);
});
