import { InMemoryTransport, McpServer } from "@modelcontextprotocol/server";
import { Client } from "@modelcontextprotocol/client";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import makeWASocket, {
  DEFAULT_CONNECTION_CONFIG,
  fetchLatestBaileysVersion,
  makeEventBuffer,
  messageSecretCrypto,
  proto,
  type WAMessageKey,
} from "baileys";
import pino from "pino";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { WhatsAppService } from "../../src/services/whatsapp.js";
import { registerMessageTools } from "../../src/tools/messages.js";

vi.mock("baileys", async (importOriginal) => ({
  ...(await importOriginal<typeof import("baileys")>()),
  default: vi.fn(),
  fetchLatestBaileysVersion: vi.fn(),
}));

const group = "120363000000000001@g.us";
const otherGroup = "120363000000000002@g.us";
const creator = "49000000001@s.whatsapp.net";
const alice = "49000000002@s.whatsapp.net";
const aliceLid = "90000000002@lid";
const bob = "49000000003@s.whatsapp.net";
const parent = {
  remoteJid: group,
  participant: creator,
  fromMe: false,
  id: "POLL",
};
const secret = Buffer.alloc(32, 7);
const sent = 1_767_000_000_000;
let directory: string;
let service: WhatsAppService;

const choice = (name: string) => createHash("sha256").update(name).digest();

function vote(
  participant: string,
  id: string,
  offset: number,
  selected: string[],
  extraKey: Partial<WAMessageKey> = {},
) {
  return {
    pollUpdateMessageKey: {
      remoteJid: group,
      participant,
      fromMe: false,
      id,
      ...extraKey,
    },
    vote: { selectedOptions: selected.map(choice) },
    senderTimestampMs: sent + offset,
  };
}

function poll(
  key: WAMessageKey = parent,
  anonymous = false,
  updates: proto.IPollUpdate[] = [],
) {
  return {
    key,
    messageTimestamp: sent / 1000,
    message: {
      messageContextInfo: { messageSecret: secret },
      pollCreationMessageV6: {
        name: "Freitagstraining",
        options: [{ optionName: "Dabei" }, { optionName: "Fehlt" }],
        hideParticipantName: anonymous,
      },
    },
    pollUpdates: updates,
  };
}

beforeEach(() => {
  directory = mkdtempSync(join(tmpdir(), "wa-polls-"));
  vi.stubEnv("SESSION_DIR", join(directory, "auth"));
  vi.stubEnv("DB_PATH", join(directory, "archive.sqlite"));
  service = new WhatsAppService();
});

afterEach(async () => {
  await service.destroy();
  vi.unstubAllEnvs();
  rmSync(directory, { recursive: true, force: true });
});

async function start(user = { id: creator, name: "" }) {
  const events = makeEventBuffer(pino({ level: "silent" }));
  vi.mocked(makeWASocket).mockReturnValue({
    ev: events,
    end: () => events.destroy(),
    user,
    authState: { creds: { me: user } },
    messageSecretStore: {
      get: async (key: WAMessageKey) =>
        key.id === parent.id && key.remoteJid === group
          ? { messageSecret: secret }
          : undefined,
    },
    signalRepository: { lidMapping: {} },
  } as unknown as ReturnType<typeof makeWASocket>);
  vi.mocked(fetchLatestBaileysVersion).mockResolvedValue({
    version: DEFAULT_CONNECTION_CONFIG.version,
    isLatest: true,
  });
  await service.initialize();
  return events;
}

it.each(["49000000002@g.us", "49000000002@lid"])(
  "sends a poll to %s even when its digits match a phone number",
  async (jid) => {
    const events = await start();
    events.emit("contacts.upsert", [{ id: alice, lid: aliceLid }]);
    const sendMessage = vi.fn(async (recipient: string) => ({
      key: { remoteJid: recipient },
    }));
    vi.spyOn(service, "getSocket").mockReturnValue({ sendMessage });
    await service.sendPoll(jid, "Training?", ["Yes", "No"]);
    expect(sendMessage).toHaveBeenCalledExactlyOnceWith(jid, {
      poll: { name: "Training?", values: ["Yes", "No"], selectableCount: 0 },
    });
  },
);

it("keeps the newest scoped vote over sync, aliases and restart", async () => {
  const events = await start();
  events.emit("contacts.upsert", [
    { id: alice, name: "Alice", lid: aliceLid },
    { id: bob, notify: "Bob" },
  ]);
  events.emit("messages.update", [
    { key: parent, update: { pollUpdates: [vote(aliceLid, "new", 30, [])] } },
  ]);
  events.emit("messaging-history.set", {
    chats: [],
    contacts: [],
    messages: [
      poll(parent, false, [
        vote(alice, "old", 20, ["Dabei"]),
        vote(bob, "both", 40, ["Dabei", "Fehlt"]),
        vote("49000000004@s.whatsapp.net", "other", 100, ["Dabei"], {
          remoteJid: otherGroup,
        }),
      ]),
      poll({ ...parent, remoteJid: otherGroup, id: "ANONYMOUS" }, true, [
        vote(alice, "hidden", 50, ["Dabei"], { remoteJid: otherGroup }),
      ]),
    ],
    isLatest: true,
  });
  events.emit("messages.update", [
    {
      key: parent,
      update: { pollUpdates: [vote(bob, "both", 40, ["Dabei", "Fehlt"])] },
    },
  ]);

  await service.destroy();
  service = new WhatsAppService();
  expect(service.getPollResults(group, `${group}:POLL`, "Alice")).toMatchObject(
    {
      question: "Freitagstraining",
      options: [
        { name: "Dabei", count: 1, voters: [{ id: bob, name: "Bob" }] },
        { name: "Fehlt", count: 1, voters: [{ id: bob, name: "Bob" }] },
      ],
      distinctVoters: 1,
      completeHistoryVerified: false,
      voter: {
        status: "matched",
        matches: [{ id: alice, status: "withdrawn", selections: [] }],
      },
    },
  );
  expect(service.getPollResults(otherGroup, `${group}:POLL`)).toBeNull();
  expect(
    await service.searchMessages("Freitagstraining", 5, group),
  ).toMatchObject([{ id: `${group}:POLL`, type: "pollCreationMessage" }]);
  const hidden = service.getPollResults(otherGroup, "ANONYMOUS", "Alice");
  expect(hidden).toMatchObject({
    anonymous: true,
    options: [
      { name: "Dabei", count: 1 },
      { name: "Fehlt", count: 0 },
    ],
    voter: { status: "anonymous" },
  });
  expect(hidden?.options[0]).not.toHaveProperty("voters");
  expect(JSON.stringify(hidden)).not.toContain(alice);
});

it("uses the linked profile name only for the account's own unnamed vote", async () => {
  const events = await start({ id: creator, name: "Own profile" });
  events.emit("messages.upsert", { messages: [poll()], type: "notify" });
  events.emit("messages.update", [
    {
      key: parent,
      update: {
        pollUpdates: [
          vote(creator, "own-vote", 10, ["Dabei"], { fromMe: true }),
          vote(bob, "other-vote", 20, ["Fehlt"]),
        ],
      },
    },
  ]);
  expect(
    service.getPollResults(group, "POLL", "  own PROFILE  "),
  ).toMatchObject({
    options: [
      { voters: [{ id: creator, name: "Own profile" }] },
      { voters: [{ id: bob, name: null }] },
    ],
    voter: {
      status: "matched",
      matches: [{ id: creator, status: "observed" }],
    },
  });

  events.emit("contacts.upsert", [{ id: creator, name: "Saved contact" }]);
  expect(service.getPollResults(group, "POLL")?.options[0]).toMatchObject({
    voters: [{ id: creator, name: "Saved contact" }],
  });

  events.emit("messages.update", [
    {
      key: parent,
      update: {
        pollUpdates: [
          vote(creator, "own-withdrawal", 30, [], { fromMe: true }),
        ],
      },
    },
  ]);
  expect(service.getPollResults(group, "POLL", "Own profile")).toMatchObject({
    options: [{ count: 0 }, { count: 1 }],
    voter: { matches: [{ id: creator, status: "withdrawn" }] },
  });
});

it("keeps a new linked profile separate from a previously connected account", async () => {
  const user = { id: creator, name: "Previous profile" };
  const events = await start(user);
  events.emit("connection.update", { connection: "open" });
  events.emit("messages.upsert", { messages: [poll()], type: "notify" });
  events.emit("messages.update", [
    {
      key: parent,
      update: {
        pollUpdates: [
          vote(creator, "previous-vote", 10, ["Dabei"], { fromMe: true }),
          vote(bob, "next-vote", 20, ["Fehlt"]),
        ],
      },
    },
  ]);

  user.id = bob;
  user.name = "New profile";
  expect(service.getPollResults(group, "POLL")).toMatchObject({
    options: [
      { voters: [{ id: creator, name: null }] },
      { voters: [{ id: bob, name: "New profile" }] },
    ],
  });

  user.id = "";
  expect(service.getPollResults(group, "POLL", "New profile")).toMatchObject({
    options: [
      { voters: [{ id: creator, name: null }] },
      { voters: [{ id: bob, name: null }] },
    ],
    voter: { status: "no_observed_vote" },
  });
});

it("preserves separate voters when Baileys combines updates for one poll", async () => {
  const events = await start();
  events.emit("messages.upsert", { messages: [poll()], type: "notify" });

  events.buffer();
  for (const [participant, id, option, ivByte] of [
    [alice, "alice-vote", "Dabei", 1],
    [bob, "bob-vote", "Fehlt", 2],
  ] as const) {
    const update = vote(participant, id, 100 + ivByte, [option]);
    const encIv = Buffer.alloc(12, ivByte);
    const encPayload = messageSecretCrypto.encryptAddon(
      proto.Message.PollVoteMessage.encode(update.vote).finish(),
      secret,
      encIv,
      parent.id,
      { originalSender: creator, addonSender: participant },
      "Poll Vote",
    );
    events.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: update.pollUpdateMessageKey,
          messageTimestamp: (sent + 100) / 1000,
          message: {
            pollUpdateMessage: {
              pollCreationMessageKey: parent,
              senderTimestampMs: update.senderTimestampMs,
              vote: { encIv, encPayload },
            },
          },
        },
      ],
    });
    events.emit("messages.update", [
      { key: parent, update: { pollUpdates: [update] } },
    ]);
  }
  events.flush();
  await vi.waitFor(() =>
    expect(service.getPollResults(group, "POLL")).toMatchObject({
      distinctVoters: 2,
      options: [
        { name: "Dabei", count: 1, voters: [{ id: alice }] },
        { name: "Fehlt", count: 1, voters: [{ id: bob }] },
      ],
    }),
  );
});

it("adds options that participants append to the poll", async () => {
  const events = await start();
  events.emit("messages.upsert", { messages: [poll()], type: "notify" });

  const addOption = (optionName: string, id: string, ivByte: number) => {
    const encIv = Buffer.alloc(12, ivByte);
    const encPayload = messageSecretCrypto.encryptAddon(
      proto.Message.encode({
        pollAddOptionMessage: {
          pollCreationMessageKey: parent,
          addOption: { optionName },
        },
      }).finish(),
      secret,
      encIv,
      parent.id,
      { originalSender: creator, addonSender: alice },
      "Poll Add Option",
    );
    events.emit("messages.upsert", {
      type: "notify",
      messages: [
        {
          key: { remoteJid: group, participant: alice, fromMe: false, id },
          messageTimestamp: (sent + 50) / 1000,
          message: {
            secretEncryptedMessage: {
              targetMessageKey: parent,
              encIv,
              encPayload,
              secretEncType: 5,
            },
          },
        },
      ],
    });
  };
  addOption("Später", "add-1", 3);
  addOption("Dabei", "add-dup", 4);

  events.emit("messages.update", [
    {
      key: parent,
      update: { pollUpdates: [vote(bob, "bob-vote", 60, ["Später"])] },
    },
  ]);

  await vi.waitFor(() =>
    expect(service.getPollResults(group, "POLL")).toMatchObject({
      distinctVoters: 1,
      unmatchedSelections: 0,
      options: [
        { name: "Dabei", count: 0 },
        { name: "Fehlt", count: 0 },
        { name: "Später", added: true, count: 1, voters: [{ id: bob }] },
      ],
    }),
  );
  expect(service.getPollResults(group, "POLL")?.options).toHaveLength(3);
});

it("does not count votes with more selections than the poll allows", async () => {
  const events = await start();
  events.emit("contacts.upsert", [
    { id: alice, name: "Alice" },
    { id: bob, notify: "Bob" },
  ]);
  const single = poll();
  single.message.pollCreationMessageV6 = {
    ...single.message.pollCreationMessageV6,
    selectableOptionsCount: 1,
  } as typeof single.message.pollCreationMessageV6;
  events.emit("messages.upsert", { messages: [single], type: "notify" });
  events.emit("messages.update", [
    {
      key: parent,
      update: {
        pollUpdates: [
          vote(alice, "alice-vote", 10, ["Dabei"]),
          vote(bob, "bob-vote", 20, ["Dabei", "Fehlt"]),
        ],
      },
    },
  ]);

  await vi.waitFor(() =>
    expect(service.getPollResults(group, "POLL", "Bob")).toMatchObject({
      maxAnswers: 1,
      distinctVoters: 1,
      rejectedVotes: 1,
      options: [
        { name: "Dabei", count: 1, voters: [{ id: alice }] },
        { name: "Fehlt", count: 0, voters: [] },
      ],
      voter: {
        status: "matched",
        matches: [{ id: bob, status: "over_limit" }],
      },
    }),
  );
});

it("stores the end time and does not count votes after it", async () => {
  const events = await start();
  events.emit("contacts.upsert", [
    { id: alice, name: "Alice" },
    { id: bob, notify: "Bob" },
  ]);
  const timed = poll();
  timed.message.pollCreationMessageV6 = {
    ...timed.message.pollCreationMessageV6,
    endTime: sent + 15,
  } as typeof timed.message.pollCreationMessageV6;
  events.emit("messages.upsert", { messages: [timed], type: "notify" });
  events.emit("messages.update", [
    {
      key: parent,
      update: {
        pollUpdates: [
          vote(alice, "alice-vote", 10, ["Dabei"]),
          vote(bob, "bob-late", 20, ["Fehlt"]),
        ],
      },
    },
  ]);

  await vi.waitFor(() =>
    expect(service.getPollResults(group, "POLL", "Bob")).toMatchObject({
      endsAt: new Date(sent + 15).toISOString(),
      closed: true,
      distinctVoters: 1,
      rejectedVotes: 1,
      options: [
        { name: "Dabei", count: 1, voters: [{ id: alice }] },
        { name: "Fehlt", count: 0, voters: [] },
      ],
      voter: { matches: [{ id: bob, status: "after_end" }] },
    }),
  );
});

it("exposes the read-only poll tool and discovers new polls with zero votes", async () => {
  const events = await start();
  events.emit("messages.upsert", { messages: [poll()], type: "notify" });
  const server = new McpServer({ name: "test-server", version: "1.0.0" });
  const client = new Client({ name: "test-client", version: "1.0.0" });
  const [caller, responder] = InMemoryTransport.createLinkedPair();
  registerMessageTools(server, service);
  try {
    await server.connect(responder);
    await client.connect(caller);
    expect((await client.listTools()).tools).toContainEqual(
      expect.objectContaining({
        name: "get_poll_results",
        annotations: { readOnlyHint: true },
      }),
    );
    const call = (message_id: string) =>
      client.callTool({
        name: "get_poll_results",
        arguments: { chat_id: group, message_id },
      });
    const result = await call(`${group}:POLL`);
    expect(result.isError).toBeFalsy();
    const [item] = result.content as { type: string; text: string }[];
    expect(JSON.parse(item.text)).toMatchObject({
      question: "Freitagstraining",
      options: [
        { name: "Dabei", count: 0 },
        { name: "Fehlt", count: 0 },
      ],
      coverage: "observed_votes_only",
    });
    expect((await call("MISSING")).content).toEqual([
      {
        type: "text",
        text: JSON.stringify({ status: "poll_not_in_archive" }, null, 2),
      },
    ]);
  } finally {
    await client.close();
    await server.close();
  }
});
