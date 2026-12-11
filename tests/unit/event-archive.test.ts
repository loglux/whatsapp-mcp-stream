import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import makeWASocket, {
  DEFAULT_CONNECTION_CONFIG,
  fetchLatestBaileysVersion,
  generateWAMessageContent,
  makeEventBuffer,
  type WAMessageKey,
} from "baileys";
import pino from "pino";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { WhatsAppService } from "../../src/services/whatsapp.js";
import { formatLocation } from "../../src/services/event-archive.js";
import { parseEventTime } from "../../src/core/event-time.js";

vi.mock("baileys", async (importOriginal) => ({
  ...(await importOriginal<typeof import("baileys")>()),
  default: vi.fn(),
  fetchLatestBaileysVersion: vi.fn(),
}));

const group = "120363000000000001@g.us";
const me = "49000000001@s.whatsapp.net";
const alice = "49000000002@s.whatsapp.net";
const aliceLid = "90000000002@lid";
const bob = "49000000003@s.whatsapp.net";
const carol = "49000000004@s.whatsapp.net";
const parent: WAMessageKey = { remoteJid: group, fromMe: true, id: "EVENT" };
const sent = 1_767_000_000_000;
let directory: string;
let service: WhatsAppService;

function answer(
  participant: string,
  id: string,
  offset: number,
  response: number,
  extraGuestCount = 0,
) {
  return {
    eventResponseMessageKey: {
      remoteJid: group,
      participant,
      fromMe: false,
      id,
    },
    senderTimestampMs: sent + offset,
    response: { response, timestampMs: sent + offset, extraGuestCount },
  };
}

beforeEach(() => {
  directory = mkdtempSync(join(tmpdir(), "wa-events-"));
  vi.stubEnv("SESSION_DIR", join(directory, "auth"));
  vi.stubEnv("DB_PATH", join(directory, "archive.sqlite"));
  service = new WhatsAppService();
});

afterEach(async () => {
  await service.destroy();
  vi.unstubAllEnvs();
  rmSync(directory, { recursive: true, force: true });
});

async function start() {
  const events = makeEventBuffer(pino({ level: "silent" }));
  vi.mocked(makeWASocket).mockReturnValue({
    ev: events,
    end: () => events.destroy(),
    user: { id: me, name: "" },
    authState: { creds: { me: { id: me } } },
    messageSecretStore: { get: async () => undefined },
    signalRepository: { lidMapping: {} },
  } as unknown as ReturnType<typeof makeWASocket>);
  vi.mocked(fetchLatestBaileysVersion).mockResolvedValue({
    version: DEFAULT_CONNECTION_CONFIG.version,
    isLatest: true,
  });
  await service.initialize();
  return events;
}

it("stores an event and keeps each person's latest answer", async () => {
  const events = await start();
  const content = await generateWAMessageContent(
    {
      event: {
        name: "Car boot sale",
        description: "Bring cash",
        startDate: new Date("2026-12-12T09:00:00Z"),
        endDate: new Date("2026-12-12T12:00:00Z"),
        location: { name: "163 Hillhall Road" },
        extraGuestsAllowed: true,
      },
    },
    { upload: (async () => ({})) as any },
  );
  events.emit("contacts.upsert", [
    { id: alice, name: "Alice", lid: aliceLid },
    { id: bob, notify: "Bob" },
  ]);
  events.emit("messages.upsert", {
    messages: [
      { key: parent, message: content, messageTimestamp: sent / 1000 },
    ],
    type: "notify",
  });
  events.emit("messages.update", [
    {
      key: parent,
      update: {
        eventResponses: [
          answer(alice, "a1", 10, 3),
          answer(bob, "b1", 20, 1, 2),
          answer(carol, "c1", 30, 2),
        ],
      },
    },
  ]);
  // Alice changes her mind under her LID; an old repeat of it is ignored.
  events.emit("messages.update", [
    {
      key: parent,
      update: { eventResponses: [answer(aliceLid, "a2", 40, 1)] },
    },
  ]);
  events.emit("messages.update", [
    { key: parent, update: { eventResponses: [answer(alice, "a1", 10, 3)] } },
  ]);

  // Survives a restart: everything comes from the database.
  await service.destroy();
  service = new WhatsAppService();
  await start();
  const result = service.getEventResponses(group, `${group}:EVENT`);
  expect(result).toMatchObject({
    name: "Car boot sale",
    description: "Bring cash",
    start: "2026-12-12T09:00:00.000Z",
    end: "2026-12-12T12:00:00.000Z",
    location: "163 Hillhall Road",
    extraGuestsAllowed: true,
    counts: { going: 3, extraGuests: 2, not_going: 1, maybe: 0 },
  });
  // The organizer (our own account here) counts as going, like in WhatsApp.
  expect(result?.responses.going[0]).toMatchObject({
    id: me,
    organizer: true,
  });
  expect(
    result?.responses.going
      .slice(1)
      .map((r) => r.name)
      .sort(),
  ).toEqual(["Alice", "Bob"]);
  expect(await service.searchMessages("Car boot", 5, group)).toMatchObject([
    { id: `${group}:EVENT`, type: "eventMessage" },
  ]);
  expect(
    service.getEventResponses("120363000000000009@g.us", `${group}:EVENT`),
  ).toBeNull();
});

describe("parseEventTime", () => {
  it("accepts ISO times with an offset", () => {
    expect(
      parseEventTime("2026-12-12T09:00:00+00:00", "start").toISOString(),
    ).toBe("2026-12-12T09:00:00.000Z");
    expect(
      parseEventTime("2026-07-01T10:30+01:00", "start").toISOString(),
    ).toBe("2026-07-01T09:30:00.000Z");
    expect(parseEventTime("2026-12-12T09:00:00Z", "start").getTime()).toBe(
      Date.UTC(2026, 11, 12, 9),
    );
  });

  it("refuses times without a time zone", () => {
    expect(() => parseEventTime("2026-12-12T09:00", "start")).toThrow(
      /time zone offset/,
    );
    expect(() => parseEventTime("Saturday 9am", "end")).toThrow(/end/);
  });
});

describe("formatLocation", () => {
  it("joins name and address and falls back to coordinates", () => {
    expect(formatLocation({ name: "Hall", address: "1 Road" })).toBe(
      "Hall, 1 Road",
    );
    expect(formatLocation({ name: "Hall", address: "Hall" })).toBe("Hall");
    expect(
      formatLocation({ degreesLatitude: 54.5, degreesLongitude: -5.9 }),
    ).toBe("54.5,-5.9");
    expect(formatLocation(null)).toBeNull();
  });
});
