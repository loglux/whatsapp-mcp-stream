import fs from "node:fs";
import { describe, expect, it } from "vitest";

// What the admin page can do. A redesign may move or restyle any of it, but
// taking something out has to be a decision made here, not an accident.
const page = fs.readFileSync(
  new URL("../../admin.html", import.meta.url),
  "utf8",
);

const CONTROLS = [
  // header and connection
  "appVersion",
  "statusContainer",
  "qrContainer",
  "qrImage",
  "getQrBtn",
  "checkStatusBtn",
  "forceResyncBtn",
  "restartWaBtn",
  "logoutBtn",
  // settings
  "mediaBaseUrl",
  "uploadMaxMb",
  "uploadEnabled",
  "requireUploadToken",
  "maxFilesPerUpload",
  "uploadToken",
  "autoDownloadMedia",
  "autoDownloadMaxMb",
  "autoSelectContact",
  "saveSettingsBtn",
  "settingsStatus",
  // notifications
  "notifyEnabled",
  "notifyScope",
  "notifyGroups",
  "notifyChats",
  "notifyChatsResults",
  "notifyAutoReply",
  "notifyAutoReplyResults",
  "notifyStatus",
  "notifyFeed",
  // connecting a client
  "connectServer",
  "connectVariant",
  "connectBridge",
  "connectConfig",
  "connectRules",
  "connectCommand",
  // chats, export, status, log
  "chatSearch",
  "chatListScroll",
  "chatLoadMoreWrap",
  "msgArea",
  "exportIncludeMedia",
  "statusSnapshot",
  "offlineBanner",
  "statMessages",
  "logEntries",
];

const ACTIONS = [
  "getQrCode",
  "checkStatus",
  "forceResync",
  "restartWa",
  "logout",
  "saveSettings",
  "saveNotifySettings",
  "searchNotifyChats",
  "debouncedChatSearch",
  "loadMoreChats",
  "loadOlderMessages",
  "exportCurrentChat",
  "showConnect",
  "downloadConnect",
  "copyConnect",
];

const ENDPOINTS = [
  "/api/avatar/",
  "/api/chats",
  "/api/events",
  "/api/export/chat/",
  "/api/force-resync",
  "/api/logout",
  "/api/message-media",
  "/api/notifications/settings",
  "/api/qr",
  "/api/restart-wa",
  "/api/settings",
  "/api/status",
];

describe("admin page", () => {
  it.each(CONTROLS)("still has #%s", (id) => {
    expect(page.split(`id="${id}"`)).toHaveLength(2);
  });

  it.each(ACTIONS)("still offers %s()", (name) => {
    expect(page).toMatch(new RegExp(`on(click|input)="[^"]*\\b${name}\\(`));
  });

  it.each(ENDPOINTS)("still calls %s", (endpoint) => {
    expect(page).toContain(endpoint);
  });

  it("asks before logging out, restarting or resyncing", () => {
    expect(page.match(/!confirm\(/g)).toHaveLength(3);
  });

  it("writes colours down in one place", () => {
    const styles = page.split("<style>")[1].split("</style>")[0];
    const outside = styles.replace(/:root \{[^}]*\}/, "");
    expect(outside.match(/#[0-9a-f]{3,8}\b|rgba?\(|: white\b/gi)).toBeNull();
  });

  it("keeps styling out of the markup", () => {
    // The width of a poll bar is data, not styling.
    const inline = page.match(/style="[^"]*"/g) ?? [];
    expect(inline.filter((s) => !s.startsWith('style="width:${'))).toEqual([]);
  });
});

describe("the client files the admin page offers", () => {
  const example = (name: string) =>
    fs.readFileSync(
      new URL(`../../examples/claude-code-channel/${name}`, import.meta.url),
      "utf8",
    );
  const source = page.slice(
    page.indexOf("function clientConfig("),
    page.indexOf("const ASSISTANT_RULES"),
  );
  const clientConfig = new Function(`${source}; return clientConfig;`)();

  it.each([
    ["node", ".mcp.json.example"],
    ["docker", ".mcp.docker.json.example"],
  ])("match the %s example", (variant, file) => {
    expect(clientConfig(variant, "http://YOUR-SERVER:3003/", "")).toEqual(
      JSON.parse(example(file)),
    );
  });

  it("carry the example rules unchanged", () => {
    const literal = page.match(/const ASSISTANT_RULES = (".*");\n/)![1];
    expect(JSON.parse(literal)).toBe(example("CLAUDE.md.example"));
  });
});
