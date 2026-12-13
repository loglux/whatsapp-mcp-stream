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
  // chats, export, status, log
  "chatSearch",
  "chatListScroll",
  "chatLoadMoreWrap",
  "msgArea",
  "exportJid",
  "exportIncludeMedia",
  "exportBtn",
  "statusSnapshot",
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
  "exportChat",
  "exportCurrentChat",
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
