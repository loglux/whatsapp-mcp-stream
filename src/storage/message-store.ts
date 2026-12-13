import { createRequire } from "module";
import fs from "fs";
import path from "path";
import { log } from "../utils/logger.js";

const require = createRequire(import.meta.url);
const Database = require("better-sqlite3");

/** A LIKE pattern for "contains this text": % and _ stand for themselves. */
function likeContains(text: string): string {
  return `%${text.replace(/[\\%_]/g, "\\$&")}%`;
}

/**
 * Rows that only carry protocol traffic (votes, edits, key distribution...):
 * nothing to show in the admin chat view. Rows with text or media stay.
 */
const HAS_SOMETHING_TO_SHOW = `(body != '' OR has_media = 1 OR COALESCE(type, '') NOT IN (
  'pollUpdateMessage', 'protocolMessage', 'senderKeyDistributionMessage',
  'messageContextInfo', 'secretEncryptedMessage', 'encEventResponseMessage',
  'encReactionMessage', 'reactionMessage', 'albumMessage', 'unknown'))`;

export interface StoredChat {
  id: string;
  name: string;
  is_group: number;
  unread_count: number;
  timestamp: number;
}

export interface AdminChat {
  id: string;
  display_name: string;
  is_group: number;
  unread_count: number;
  timestamp: number;
  last_message: string | null;
  last_message_type: string | null;
  last_message_has_media: number | null;
}

export interface StoredMessage {
  id: string;
  chat_jid: string;
  from: string;
  to: string;
  timestamp: number;
  from_me: number;
  body: string;
  has_media: number;
  type: string;
}

export interface StoredMedia {
  message_id: string;
  chat_jid: string;
  file_path: string;
  filename: string;
  mimetype: string;
  size: number;
}

export interface StoredContact {
  jid: string;
  name: string | null;
  pushname: string | null;
  number: string | null;
  is_group: number | null;
  is_my_contact: number | null;
  updated_at: number;
}

export interface StoredGroupMeta {
  jid: string;
  subject: string | null;
  owner: string | null;
  subject_owner: string | null;
  size: number | null;
  creation: number | null;
  desc: string | null;
  updated_at: number;
}

export interface StoredGroupParticipant {
  group_jid: string;
  participant_jid: string;
  admin: string | null;
  updated_at: number;
}

export interface StoredLidMapping {
  lid_jid: string;
  pn_jid: string | null;
  pn_number: string | null;
  updated_at: number;
}

export interface StoredIdempotencyRecord {
  key: string;
  operation: string;
  scope_jid: string | null;
  request_fingerprint: string;
  response_json: string;
  message_id: string | null;
  created_at: number;
  expires_at: number;
}

export interface StoredPoll {
  chat_jid: string;
  poll_id: string;
  message_id: string;
  question: string;
  options_json: string;
  anonymous: number;
  revision_ms: number;
  /** WhatsApp selectableOptionsCount: 0 = any number, N = at most N. */
  selectable_count?: number | null;
  /** WhatsApp endTime: when the poll closes, in milliseconds. */
  end_time_ms?: number | null;
}

export interface StoredPollAddedOption {
  chat_jid: string;
  poll_id: string;
  option_hash: string;
  option_name: string;
  added_by: string | null;
  added_at_ms: number;
}

export interface StoredEvent {
  chat_jid: string;
  event_id: string;
  message_id: string;
  name: string;
  description: string | null;
  start_time: number | null;
  end_time: number | null;
  location: string | null;
  extra_guests_allowed: number;
  is_canceled: number;
}

export interface StoredEventResponse {
  chat_jid: string;
  event_id: string;
  responder_jid: string;
  response_id: string;
  timestamp_ms: number;
  /** WhatsApp EventResponseType: 1 going, 2 not going, 3 maybe. */
  response: number;
  extra_guests: number;
}

export type ScheduledStatus =
  | "pending"
  | "sending"
  | "sent"
  | "failed"
  | "missed"
  | "canceled";

export interface StoredScheduledMessage {
  id: string;
  chat_jid: string;
  text: string;
  reply_to: string | null;
  mentions_json: string | null;
  send_at_ms: number;
  status: ScheduledStatus;
  attempts: number;
  sent_message_id: string | null;
  error: string | null;
  created_at_ms: number;
  updated_at_ms: number;
}

export interface StoredPollVote {
  chat_jid: string;
  poll_id: string;
  voter_jid: string;
  event_id: string;
  timestamp_ms: number;
  selections_json: string;
}

/**
 * Every address of one chat. WhatsApp knows a person by phone number and by
 * an internal id (LID), and messages arrive under either.
 */
function jidsOf(jid: string): string {
  return `(SELECT ${jid}
    UNION SELECT lid_jid FROM lid_mappings WHERE pn_jid = ${jid}
    UNION SELECT pn_jid FROM lid_mappings WHERE lid_jid = ${jid} AND pn_jid IS NOT NULL)`;
}

/** A contact field taken from whichever internal id the number is linked to. */
function linkedContact(field: "name" | "pushname"): string {
  return `(SELECT ${field} FROM contacts
    WHERE jid IN (SELECT lid_jid FROM lid_mappings WHERE pn_jid = m.id)
      AND TRIM(COALESCE(${field}, '')) != '' LIMIT 1)`;
}

/** Admin chat list: one row per person, however many addresses they have. */
const ADMIN_CHATS = `linked AS (
    SELECT c.*, COALESCE(lm.pn_jid, c.id) AS canonical
    FROM chats c LEFT JOIN lid_mappings lm ON lm.lid_jid = c.id
  ),
  merged AS (
    SELECT
      canonical AS id,
      MAX(CASE WHEN TRIM(COALESCE(name, '')) != '' AND name != id THEN name END) AS name,
      MAX(is_group) AS is_group,
      CASE WHEN MAX(unread_count) > 0 THEN MAX(unread_count)
           WHEN MIN(unread_count) < 0 THEN -1 ELSE 0 END AS unread_count,
      MAX(timestamp) AS timestamp
    FROM linked
    GROUP BY canonical
  ),
  enriched AS (
    SELECT
      m.id,
      CASE
        WHEN m.id = 'status@broadcast' THEN 'Status Updates'
        WHEN m.name IS NOT NULL THEN m.name
        WHEN TRIM(COALESCE(gm.subject, '')) != '' THEN gm.subject
        WHEN TRIM(COALESCE(ct.name, '')) != '' THEN ct.name
        WHEN TRIM(COALESCE(ct.pushname, '')) != '' THEN ct.pushname
        ELSE COALESCE(
          ${linkedContact("name")},
          ${linkedContact("pushname")},
          NULLIF(TRIM(ct.number), ''),
          CASE WHEN m.id LIKE '%@s.whatsapp.net'
            THEN SUBSTR(m.id, 1, INSTR(m.id, '@') - 1) ELSE m.id END
        )
      END AS display_name,
      m.is_group,
      m.unread_count,
      m.timestamp
    FROM merged m
    LEFT JOIN contacts ct ON ct.jid = m.id
    LEFT JOIN group_metadata gm ON gm.jid = m.id
  )`;

export class MessageStore {
  private db: any;

  constructor(dbPath: string) {
    fs.mkdirSync(path.dirname(dbPath), { recursive: true });
    this.db = new Database(dbPath);
    this.db.pragma("journal_mode = WAL");
    this.db.pragma("synchronous = NORMAL");
    this.migrate();
  }

  private migrate(): void {
    const sql = `
      CREATE TABLE IF NOT EXISTS chats (
        id TEXT PRIMARY KEY,
        name TEXT,
        is_group INTEGER,
        unread_count INTEGER,
        timestamp INTEGER,
        updated_at INTEGER
      );

      CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        chat_jid TEXT,
        sender TEXT,
        recipient TEXT,
        timestamp INTEGER,
        from_me INTEGER,
        body TEXT,
        has_media INTEGER,
        type TEXT
      );

      CREATE TABLE IF NOT EXISTS polls (
        chat_jid TEXT NOT NULL,
        poll_id TEXT NOT NULL,
        message_id TEXT REFERENCES messages(id) ON DELETE CASCADE,
        question TEXT,
        options_json TEXT,
        anonymous INTEGER,
        revision_ms INTEGER,
        selectable_count INTEGER,
        PRIMARY KEY (chat_jid, poll_id)
      );

      CREATE TABLE IF NOT EXISTS poll_votes (
        chat_jid TEXT NOT NULL,
        poll_id TEXT NOT NULL,
        voter_jid TEXT NOT NULL,
        event_id TEXT NOT NULL,
        timestamp_ms INTEGER NOT NULL,
        selections_json TEXT NOT NULL,
        PRIMARY KEY (chat_jid, poll_id, voter_jid),
        FOREIGN KEY (chat_jid, poll_id) REFERENCES polls(chat_jid, poll_id) ON DELETE CASCADE
      );

      CREATE INDEX IF NOT EXISTS idx_polls_message ON polls(message_id);

      CREATE TABLE IF NOT EXISTS poll_added_options (
        chat_jid TEXT NOT NULL,
        poll_id TEXT NOT NULL,
        option_hash TEXT NOT NULL,
        option_name TEXT NOT NULL,
        added_by TEXT,
        added_at_ms INTEGER NOT NULL,
        PRIMARY KEY (chat_jid, poll_id, option_hash)
      );

      CREATE TABLE IF NOT EXISTS events (
        chat_jid TEXT NOT NULL,
        event_id TEXT NOT NULL,
        message_id TEXT REFERENCES messages(id) ON DELETE CASCADE,
        name TEXT NOT NULL,
        description TEXT,
        start_time INTEGER,
        end_time INTEGER,
        location TEXT,
        extra_guests_allowed INTEGER NOT NULL DEFAULT 0,
        is_canceled INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (chat_jid, event_id)
      );

      CREATE TABLE IF NOT EXISTS event_responses (
        chat_jid TEXT NOT NULL,
        event_id TEXT NOT NULL,
        responder_jid TEXT NOT NULL,
        response_id TEXT NOT NULL,
        timestamp_ms INTEGER NOT NULL,
        response INTEGER NOT NULL,
        extra_guests INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (chat_jid, event_id, responder_jid)
      );

      CREATE TABLE IF NOT EXISTS scheduled_messages (
        id TEXT PRIMARY KEY,
        chat_jid TEXT NOT NULL,
        text TEXT NOT NULL,
        reply_to TEXT,
        mentions_json TEXT,
        send_at_ms INTEGER NOT NULL,
        status TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        sent_message_id TEXT,
        error TEXT,
        created_at_ms INTEGER NOT NULL,
        updated_at_ms INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_scheduled_due ON scheduled_messages(status, send_at_ms);

      CREATE TABLE IF NOT EXISTS media (
        message_id TEXT PRIMARY KEY,
        chat_jid TEXT,
        file_path TEXT,
        filename TEXT,
        mimetype TEXT,
        size INTEGER
      );

      CREATE TABLE IF NOT EXISTS media_sources (
        message_id TEXT PRIMARY KEY,
        chat_jid TEXT,
        message BLOB NOT NULL
      );

      CREATE TABLE IF NOT EXISTS message_quotes (
        message_id TEXT PRIMARY KEY,
        chat_jid TEXT,
        quoted_id TEXT,
        author TEXT,
        text TEXT
      );

      CREATE TABLE IF NOT EXISTS contacts (
        jid TEXT PRIMARY KEY,
        name TEXT,
        pushname TEXT,
        number TEXT,
        is_group INTEGER,
        is_my_contact INTEGER,
        updated_at INTEGER
      );

      CREATE TABLE IF NOT EXISTS group_metadata (
        jid TEXT PRIMARY KEY,
        subject TEXT,
        owner TEXT,
        subject_owner TEXT,
        size INTEGER,
        creation INTEGER,
        desc TEXT,
        updated_at INTEGER
      );

      CREATE TABLE IF NOT EXISTS group_participants (
        group_jid TEXT,
        participant_jid TEXT,
        admin TEXT,
        updated_at INTEGER,
        PRIMARY KEY (group_jid, participant_jid)
      );

      CREATE TABLE IF NOT EXISTS lid_mappings (
        lid_jid TEXT PRIMARY KEY,
        pn_jid TEXT,
        pn_number TEXT,
        updated_at INTEGER
      );

      CREATE TABLE IF NOT EXISTS message_reactions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id TEXT,
        data_json TEXT,
        created_at INTEGER
      );

      CREATE TABLE IF NOT EXISTS message_receipts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        message_id TEXT,
        data_json TEXT,
        created_at INTEGER
      );

      CREATE TABLE IF NOT EXISTS idempotency_keys (
        key TEXT PRIMARY KEY,
        operation TEXT,
        scope_jid TEXT,
        request_fingerprint TEXT,
        response_json TEXT,
        message_id TEXT,
        created_at INTEGER,
        expires_at INTEGER
      );

      CREATE INDEX IF NOT EXISTS idx_media_chat ON media(chat_jid);

      CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages(chat_jid, timestamp DESC);

      CREATE INDEX IF NOT EXISTS idx_contacts_name ON contacts(name);
      CREATE INDEX IF NOT EXISTS idx_contacts_number ON contacts(number);
      CREATE INDEX IF NOT EXISTS idx_group_participants_group ON group_participants(group_jid);
      CREATE INDEX IF NOT EXISTS idx_message_reactions_msg ON message_reactions(message_id);
      CREATE INDEX IF NOT EXISTS idx_message_receipts_msg ON message_receipts(message_id);
      CREATE INDEX IF NOT EXISTS idx_lid_mappings_pn_jid ON lid_mappings(pn_jid);
      CREATE INDEX IF NOT EXISTS idx_lid_mappings_pn_number ON lid_mappings(pn_number);
      CREATE INDEX IF NOT EXISTS idx_idempotency_expires_at ON idempotency_keys(expires_at);
    `;
    this.db.exec(sql);
    this.addColumnIfMissing("polls", "selectable_count", "INTEGER");
    this.addColumnIfMissing("polls", "end_time_ms", "INTEGER");
  }

  private addColumnIfMissing(table: string, column: string, type: string) {
    const columns = this.db.prepare(`PRAGMA table_info(${table})`).all() as {
      name: string;
    }[];
    if (!columns.some((c) => c.name === column)) {
      this.db.exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${type}`);
    }
  }

  upsertChat(chat: StoredChat): void {
    const stmt = this.db.prepare(
      `INSERT INTO chats (id, name, is_group, unread_count, timestamp, updated_at)
       VALUES (@id, @name, @is_group, @unread_count, @timestamp, @updated_at)
       ON CONFLICT(id) DO UPDATE SET
         name=excluded.name,
         is_group=excluded.is_group,
         unread_count=excluded.unread_count,
         timestamp=CASE
           WHEN excluded.timestamp > chats.timestamp THEN excluded.timestamp
           ELSE chats.timestamp
         END,
         updated_at=excluded.updated_at`,
    );
    stmt.run({ ...chat, updated_at: Date.now() });
  }

  /**
   * One-shot migration: legacy rows persisted before the sender fix held the
   * literal "me" string in the `sender` column for outgoing messages. Replace
   * those with the real JID. Safe to call repeatedly — the WHERE clause makes
   * subsequent runs no-ops.
   */
  backfillLegacySender(ownJid: string): number {
    if (!ownJid) return 0;
    const stmt = this.db.prepare(
      `UPDATE messages SET sender = ? WHERE sender = 'me' AND from_me = 1`,
    );
    const info = stmt.run(ownJid);
    return info.changes as number;
  }

  upsertMessage(msg: StoredMessage): void {
    const stmt = this.db.prepare(
      `INSERT INTO messages
       (id, chat_jid, sender, recipient, timestamp, from_me, body, has_media, type)
       VALUES (@id, @chat_jid, @from, @to, @timestamp, @from_me, @body, @has_media, @type)
       ON CONFLICT(id) DO UPDATE SET
         body      = CASE WHEN excluded.body != '' AND messages.body = ''
                          THEN excluded.body ELSE messages.body END,
         type      = CASE WHEN excluded.type != 'unknown' AND messages.type = 'unknown'
                          THEN excluded.type ELSE messages.type END,
         has_media = CASE WHEN excluded.has_media = 1 AND messages.has_media = 0
                          THEN 1 ELSE messages.has_media END`,
    );
    stmt.run(msg);
  }

  upsertPoll(poll: StoredPoll): void {
    this.db
      .prepare(
        `INSERT INTO polls (chat_jid, poll_id, message_id, question, options_json, anonymous, revision_ms, selectable_count, end_time_ms)
       VALUES (@chat_jid, @poll_id, @message_id, @question, @options_json, @anonymous, @revision_ms, @selectable_count, @end_time_ms)
       ON CONFLICT(chat_jid, poll_id) DO UPDATE SET
         message_id = excluded.message_id,
         question = excluded.question,
         options_json = excluded.options_json,
         anonymous = MAX(COALESCE(polls.anonymous, 0), excluded.anonymous),
         revision_ms = excluded.revision_ms,
         selectable_count = excluded.selectable_count,
         end_time_ms = excluded.end_time_ms
       WHERE polls.revision_ms IS NULL OR excluded.revision_ms >= polls.revision_ms`,
      )
      .run({ selectable_count: null, end_time_ms: null, ...poll });
  }

  upsertPollVote(vote: StoredPollVote): void {
    this.db.transaction(() => {
      // Votes can arrive before their poll definition.
      this.db
        .prepare(
          `INSERT INTO polls (chat_jid, poll_id) VALUES (?, ?)
         ON CONFLICT(chat_jid, poll_id) DO NOTHING`,
        )
        .run(vote.chat_jid, vote.poll_id);
      this.db
        .prepare(
          `INSERT INTO poll_votes (chat_jid, poll_id, voter_jid, event_id, timestamp_ms, selections_json)
         VALUES (@chat_jid, @poll_id, @voter_jid, @event_id, @timestamp_ms, @selections_json)
         ON CONFLICT(chat_jid, poll_id, voter_jid) DO UPDATE SET
           event_id = excluded.event_id,
           timestamp_ms = excluded.timestamp_ms,
           selections_json = excluded.selections_json
         WHERE excluded.event_id <> poll_votes.event_id AND
           (excluded.timestamp_ms, excluded.event_id) > (poll_votes.timestamp_ms, poll_votes.event_id)`,
        )
        .run(vote);
    })();
  }

  // Kept apart from polls.options_json, which a re-sent poll definition overwrites.
  addPollOption(option: StoredPollAddedOption): void {
    this.db
      .prepare(
        `INSERT INTO poll_added_options (chat_jid, poll_id, option_hash, option_name, added_by, added_at_ms)
       VALUES (@chat_jid, @poll_id, @option_hash, @option_name, @added_by, @added_at_ms)
       ON CONFLICT(chat_jid, poll_id, option_hash) DO NOTHING`,
      )
      .run(option);
  }

  upsertEvent(event: StoredEvent): void {
    this.db
      .prepare(
        `INSERT INTO events (chat_jid, event_id, message_id, name, description, start_time, end_time, location, extra_guests_allowed, is_canceled)
       VALUES (@chat_jid, @event_id, @message_id, @name, @description, @start_time, @end_time, @location, @extra_guests_allowed, @is_canceled)
       ON CONFLICT(chat_jid, event_id) DO UPDATE SET
         message_id = excluded.message_id,
         name = excluded.name,
         description = excluded.description,
         start_time = excluded.start_time,
         end_time = excluded.end_time,
         location = excluded.location,
         extra_guests_allowed = excluded.extra_guests_allowed,
         is_canceled = excluded.is_canceled`,
      )
      .run(event);
  }

  /** Keep each responder's latest answer; older or repeated ones are ignored. */
  upsertEventResponse(response: StoredEventResponse): void {
    this.db
      .prepare(
        `INSERT INTO event_responses (chat_jid, event_id, responder_jid, response_id, timestamp_ms, response, extra_guests)
       VALUES (@chat_jid, @event_id, @responder_jid, @response_id, @timestamp_ms, @response, @extra_guests)
       ON CONFLICT(chat_jid, event_id, responder_jid) DO UPDATE SET
         response_id = excluded.response_id,
         timestamp_ms = excluded.timestamp_ms,
         response = excluded.response,
         extra_guests = excluded.extra_guests
       WHERE excluded.response_id <> event_responses.response_id AND
         (excluded.timestamp_ms, excluded.response_id) > (event_responses.timestamp_ms, event_responses.response_id)`,
      )
      .run(response);
  }

  readEvent(chatJids: string[], eventId: string) {
    const chats = chatJids.map(() => "?").join(", ");
    const where = `chat_jid IN (${chats}) AND event_id = ?`;
    const event = this.db
      .prepare(
        `SELECT * FROM events WHERE ${where} AND message_id IS NOT NULL LIMIT 1`,
      )
      .get(...chatJids, eventId) as StoredEvent | undefined;
    if (!event) return null;
    const responses = this.db
      .prepare(
        `SELECT * FROM event_responses WHERE ${where} ORDER BY timestamp_ms DESC, response_id DESC`,
      )
      .all(...chatJids, eventId) as StoredEventResponse[];
    return { ...event, responses };
  }

  insertScheduledMessage(job: StoredScheduledMessage): void {
    this.db
      .prepare(
        `INSERT INTO scheduled_messages (id, chat_jid, text, reply_to, mentions_json, send_at_ms, status, attempts, sent_message_id, error, created_at_ms, updated_at_ms)
       VALUES (@id, @chat_jid, @text, @reply_to, @mentions_json, @send_at_ms, @status, @attempts, @sent_message_id, @error, @created_at_ms, @updated_at_ms)`,
      )
      .run(job);
  }

  getScheduledMessage(id: string): StoredScheduledMessage | null {
    return (
      (this.db
        .prepare(`SELECT * FROM scheduled_messages WHERE id = ?`)
        .get(id) as StoredScheduledMessage | undefined) ?? null
    );
  }

  listScheduledMessages(
    statuses: ScheduledStatus[] | null,
    limit = 50,
  ): StoredScheduledMessage[] {
    if (!statuses?.length) {
      return this.db
        .prepare(
          `SELECT * FROM scheduled_messages ORDER BY send_at_ms DESC LIMIT ?`,
        )
        .all(limit) as StoredScheduledMessage[];
    }
    const marks = statuses.map(() => "?").join(", ");
    return this.db
      .prepare(
        `SELECT * FROM scheduled_messages WHERE status IN (${marks}) ORDER BY send_at_ms ASC LIMIT ?`,
      )
      .all(...statuses, limit) as StoredScheduledMessage[];
  }

  /**
   * Move a job from one status to another, only if it is still in the
   * expected status. Returns false when another change got there first.
   */
  transitionScheduledMessage(
    id: string,
    from: ScheduledStatus[],
    to: ScheduledStatus,
    fields: Partial<
      Pick<StoredScheduledMessage, "attempts" | "sent_message_id" | "error">
    > = {},
    now = Date.now(),
  ): boolean {
    const marks = from.map(() => "?").join(", ");
    const result = this.db
      .prepare(
        `UPDATE scheduled_messages
         SET status = ?, updated_at_ms = ?,
             attempts = COALESCE(?, attempts),
             sent_message_id = COALESCE(?, sent_message_id),
             error = ?
         WHERE id = ? AND status IN (${marks})`,
      )
      .run(
        to,
        now,
        fields.attempts ?? null,
        fields.sent_message_id ?? null,
        fields.error ?? null,
        id,
        ...from,
      );
    return result.changes > 0;
  }

  readPoll(chatJids: string[], pollId: string) {
    const chats = chatJids.map(() => "?").join(", ");
    const where = `chat_jid IN (${chats}) AND poll_id = ?`;
    const polls = this.db
      .prepare(
        `SELECT * FROM polls WHERE ${where} AND message_id IS NOT NULL
       ORDER BY revision_ms DESC, message_id`,
      )
      .all(...chatJids, pollId) as StoredPoll[];
    const definition = polls[0];
    if (!definition) return null;
    const votes = this.db
      .prepare(
        `SELECT * FROM poll_votes WHERE ${where} ORDER BY timestamp_ms DESC, event_id DESC`,
      )
      .all(...chatJids, pollId) as StoredPollVote[];
    const addedOptions = this.db
      .prepare(
        `SELECT * FROM poll_added_options WHERE ${where} ORDER BY added_at_ms, option_hash`,
      )
      .all(...chatJids, pollId) as StoredPollAddedOption[];
    return {
      ...definition,
      anonymous: polls.some((poll) => poll.anonymous),
      votes,
      addedOptions,
    };
  }

  updateMessageContent(
    id: string,
    body: string,
    hasMedia: number,
    type: string,
  ): number {
    const stmt = this.db.prepare(
      `UPDATE messages SET body = ?, has_media = ?, type = ? WHERE id = ?`,
    );
    const info = stmt.run(body, hasMedia, type, id);
    return info.changes as number;
  }

  listChats(limit = 20): StoredChat[] {
    const stmt = this.db.prepare(
      `SELECT id, name, is_group, unread_count, timestamp
       FROM chats
       ORDER BY timestamp DESC
       LIMIT ?`,
    );
    return stmt.all(limit);
  }

  /** Chats with unread messages or marked unread (-1), newest first. */
  listUnreadChats(limit = 50): StoredChat[] {
    const stmt = this.db.prepare(
      `SELECT id, name, is_group, unread_count, timestamp
       FROM chats
       WHERE unread_count <> 0 AND id <> 'status@broadcast'
       ORDER BY timestamp DESC
       LIMIT ?`,
    );
    return stmt.all(limit);
  }

  getChatById(jid: string): StoredChat | null {
    const stmt = this.db.prepare(
      `SELECT id, name, is_group, unread_count, timestamp FROM chats WHERE id = ?`,
    );
    return stmt.get(jid) || null;
  }

  listMessages(jid: string, limit = 50): StoredMessage[] {
    const stmt = this.db.prepare(
      `SELECT id, chat_jid, sender AS "from", recipient AS "to", timestamp, from_me, body, has_media, type
       FROM messages
       WHERE chat_jid = ?
       ORDER BY timestamp DESC
       LIMIT ?`,
    );
    return stmt.all(jid, limit);
  }

  listMessagesAll(jid: string): StoredMessage[] {
    const stmt = this.db.prepare(
      `SELECT id, chat_jid, sender AS "from", recipient AS "to", timestamp, from_me, body, has_media, type
       FROM messages
       WHERE chat_jid IN ${jidsOf("@jid")}
       ORDER BY timestamp ASC`,
    );
    return stmt.all({ jid });
  }

  listChatsForAdmin(limit = 50, offset = 0, search = ""): AdminChat[] {
    const like = search ? likeContains(search) : "";
    const stmt = this.db.prepare(
      `WITH ${ADMIN_CHATS}
       SELECT
         e.*,
         (SELECT body FROM messages WHERE chat_jid IN ${jidsOf("e.id")} AND ${HAS_SOMETHING_TO_SHOW}
          ORDER BY timestamp DESC LIMIT 1) AS last_message,
         (SELECT type FROM messages WHERE chat_jid IN ${jidsOf("e.id")} AND ${HAS_SOMETHING_TO_SHOW}
          ORDER BY timestamp DESC LIMIT 1) AS last_message_type,
         (SELECT has_media FROM messages WHERE chat_jid IN ${jidsOf("e.id")} AND ${HAS_SOMETHING_TO_SHOW}
          ORDER BY timestamp DESC LIMIT 1) AS last_message_has_media
       FROM enriched e
       WHERE (? = '' OR e.display_name LIKE ? ESCAPE '\\')
       ORDER BY e.timestamp DESC
       LIMIT ? OFFSET ?`,
    );
    return stmt.all(like, like, limit, offset) as AdminChat[];
  }

  countChatsForAdmin(search = ""): number {
    const like = search ? likeContains(search) : "";
    const stmt = this.db.prepare(
      `WITH ${ADMIN_CHATS}
       SELECT COUNT(*) as count FROM enriched
       WHERE (? = '' OR display_name LIKE ? ESCAPE '\\')`,
    );
    return (stmt.get(like, like) as { count: number }).count;
  }

  listMessagesPage(jid: string, limit = 50, offset = 0): StoredMessage[] {
    const stmt = this.db.prepare(
      `SELECT id, chat_jid, sender AS "from", recipient AS "to", timestamp, from_me, body, has_media, type
       FROM messages
       WHERE chat_jid IN ${jidsOf("@jid")} AND ${HAS_SOMETHING_TO_SHOW}
         AND COALESCE(type, '') != 'reactionMessage'
       ORDER BY timestamp DESC
       LIMIT @limit OFFSET @offset`,
    );
    return stmt.all({ jid, limit, offset });
  }

  countMessages(jid: string): number {
    const stmt = this.db.prepare(
      `SELECT COUNT(*) as count FROM messages
       WHERE chat_jid IN ${jidsOf("@jid")} AND ${HAS_SOMETHING_TO_SHOW}
         AND COALESCE(type, '') != 'reactionMessage'`,
    );
    return (stmt.get({ jid }) as { count: number }).count;
  }

  getMessageById(id: string): StoredMessage | null {
    const stmt = this.db.prepare(
      `SELECT id, chat_jid, sender AS "from", recipient AS "to", timestamp, from_me, body, has_media, type
       FROM messages
       WHERE id = ?`,
    );
    return stmt.get(id) || null;
  }

  deleteMessageById(id: string): void {
    const stmt = this.db.prepare(`DELETE FROM messages WHERE id = ?`);
    stmt.run(id);
    this.db.prepare(`DELETE FROM media_sources WHERE message_id = ?`).run(id);
    this.db.prepare(`DELETE FROM message_quotes WHERE message_id = ?`).run(id);
  }

  deleteMessagesByChat(jid: string): void {
    const stmt = this.db.prepare(`DELETE FROM messages WHERE chat_jid = ?`);
    stmt.run(jid);
    this.db.prepare(`DELETE FROM media_sources WHERE chat_jid = ?`).run(jid);
    this.db.prepare(`DELETE FROM message_quotes WHERE chat_jid = ?`).run(jid);
  }

  upsertMessageQuote(
    messageId: string,
    chatJid: string,
    quote: { quotedId: string; author: string; text: string },
  ): void {
    this.db
      .prepare(
        `INSERT OR REPLACE INTO message_quotes
       (message_id, chat_jid, quoted_id, author, text)
       VALUES (?, ?, ?, ?, ?)`,
      )
      .run(messageId, chatJid, quote.quotedId, quote.author, quote.text);
  }

  getMessageQuote(
    messageId: string,
  ): { quotedId: string; author: string; text: string } | null {
    return (
      this.db
        .prepare(
          `SELECT quoted_id AS quotedId, author, text FROM message_quotes
         WHERE message_id = ?`,
        )
        .get(messageId) ?? null
    );
  }

  /** Stored reaction events of one message, oldest first. */
  listReactionEvents(messageId: string): string[] {
    return this.db
      .prepare(
        `SELECT data_json FROM message_reactions WHERE message_id = ? ORDER BY id`,
      )
      .all(messageId)
      .map((row: { data_json: string }) => row.data_json);
  }

  /** Download descriptor of a media message, so it survives a restart. */
  upsertMediaSource(
    messageId: string,
    chatJid: string,
    message: Uint8Array,
  ): void {
    this.db
      .prepare(
        `INSERT OR REPLACE INTO media_sources (message_id, chat_jid, message)
       VALUES (?, ?, ?)`,
      )
      .run(messageId, chatJid, Buffer.from(message));
  }

  getMediaSource(messageId: string): Uint8Array | null {
    const row = this.db
      .prepare(`SELECT message FROM media_sources WHERE message_id = ?`)
      .get(messageId);
    return row?.message ?? null;
  }

  insertMessageReaction(messageId: string, dataJson: string): void {
    const stmt = this.db.prepare(
      `INSERT INTO message_reactions (message_id, data_json, created_at)
       VALUES (?, ?, ?)`,
    );
    stmt.run(messageId, dataJson, Date.now());
  }

  insertMessageReceipt(messageId: string, dataJson: string): void {
    const stmt = this.db.prepare(
      `INSERT INTO message_receipts (message_id, data_json, created_at)
       VALUES (?, ?, ?)`,
    );
    stmt.run(messageId, dataJson, Date.now());
  }

  getIdempotencyRecord(key: string): StoredIdempotencyRecord | null {
    const stmt = this.db.prepare(
      `SELECT key, operation, scope_jid, request_fingerprint, response_json, message_id, created_at, expires_at
       FROM idempotency_keys
       WHERE key = ?`,
    );
    return stmt.get(key) || null;
  }

  upsertIdempotencyRecord(record: StoredIdempotencyRecord): void {
    const stmt = this.db.prepare(
      `INSERT INTO idempotency_keys
       (key, operation, scope_jid, request_fingerprint, response_json, message_id, created_at, expires_at)
       VALUES (@key, @operation, @scope_jid, @request_fingerprint, @response_json, @message_id, @created_at, @expires_at)
       ON CONFLICT(key) DO UPDATE SET
         operation=excluded.operation,
         scope_jid=excluded.scope_jid,
         request_fingerprint=excluded.request_fingerprint,
         response_json=excluded.response_json,
         message_id=excluded.message_id,
         created_at=excluded.created_at,
         expires_at=excluded.expires_at`,
    );
    stmt.run(record);
  }

  deleteExpiredIdempotencyRecords(now = Date.now()): number {
    const stmt = this.db.prepare(
      `DELETE FROM idempotency_keys WHERE expires_at <= ?`,
    );
    const info = stmt.run(now);
    return info.changes as number;
  }

  searchMessages(query: string, limit = 20): StoredMessage[] {
    const stmt = this.db.prepare(
      `SELECT id, chat_jid, sender AS "from", recipient AS "to", timestamp, from_me, body, has_media, type
       FROM messages
       WHERE body LIKE ? ESCAPE '\\'
       ORDER BY timestamp DESC
       LIMIT ?`,
    );
    return stmt.all(likeContains(query), limit);
  }

  upsertMedia(record: StoredMedia): void {
    const stmt = this.db.prepare(
      `INSERT OR REPLACE INTO media (message_id, chat_jid, file_path, filename, mimetype, size)
       VALUES (@message_id, @chat_jid, @file_path, @filename, @mimetype, @size)`,
    );
    stmt.run(record);
  }

  upsertContact(contact: StoredContact): void {
    const stmt = this.db.prepare(
      `INSERT INTO contacts (jid, name, pushname, number, is_group, is_my_contact, updated_at)
       VALUES (@jid, @name, @pushname, @number, @is_group, @is_my_contact, @updated_at)
       ON CONFLICT(jid) DO UPDATE SET
         name=COALESCE(excluded.name, contacts.name),
         pushname=COALESCE(excluded.pushname, contacts.pushname),
         number=COALESCE(excluded.number, contacts.number),
         is_group=COALESCE(excluded.is_group, contacts.is_group),
         is_my_contact=COALESCE(excluded.is_my_contact, contacts.is_my_contact),
         updated_at=excluded.updated_at`,
    );
    stmt.run(contact);
  }

  upsertLidMapping(mapping: StoredLidMapping): void {
    const stmt = this.db.prepare(
      `INSERT INTO lid_mappings (lid_jid, pn_jid, pn_number, updated_at)
       VALUES (@lid_jid, @pn_jid, @pn_number, @updated_at)
       ON CONFLICT(lid_jid) DO UPDATE SET
         pn_jid=excluded.pn_jid,
         pn_number=excluded.pn_number,
         updated_at=excluded.updated_at`,
    );
    stmt.run(mapping);
  }

  getLidForPn(pnJidOrNumber: string): string | null {
    const input = pnJidOrNumber || "";
    const isJid = input.includes("@");
    const stmt = this.db.prepare(
      `SELECT lid_jid FROM lid_mappings WHERE ${isJid ? "pn_jid" : "pn_number"} = ?`,
    );
    const row = stmt.get(input);
    return row?.lid_jid || null;
  }

  getPnForLid(
    lidJid: string,
  ): { pnJid: string | null; pnNumber: string | null } | null {
    const stmt = this.db.prepare(
      `SELECT pn_jid, pn_number FROM lid_mappings WHERE lid_jid = ?`,
    );
    const row = stmt.get(lidJid);
    if (!row) return null;
    return { pnJid: row.pn_jid || null, pnNumber: row.pn_number || null };
  }

  getContactById(jid: string): StoredContact | null {
    const stmt = this.db.prepare(
      `SELECT jid, name, pushname, number, is_group, is_my_contact, updated_at
       FROM contacts
       WHERE jid = ?`,
    );
    return stmt.get(jid) || null;
  }

  listContacts(limit = 100): StoredContact[] {
    const stmt = this.db.prepare(
      `SELECT jid, name, pushname, number, is_group, is_my_contact, updated_at
       FROM contacts
       ORDER BY updated_at DESC
       LIMIT ?`,
    );
    return stmt.all(limit);
  }

  searchContacts(query: string, limit = 20): StoredContact[] {
    const stmt = this.db.prepare(
      `SELECT jid, name, pushname, number, is_group, is_my_contact, updated_at
       FROM contacts
       WHERE name LIKE ? ESCAPE '\\' OR pushname LIKE ? ESCAPE '\\'
          OR number LIKE ? ESCAPE '\\' OR jid LIKE ? ESCAPE '\\'
       ORDER BY updated_at DESC
       LIMIT ?`,
    );
    const q = likeContains(query);
    return stmt.all(q, q, q, q, limit);
  }

  upsertGroupMeta(meta: StoredGroupMeta): void {
    const stmt = this.db.prepare(
      `INSERT INTO group_metadata (jid, subject, owner, subject_owner, size, creation, desc, updated_at)
       VALUES (@jid, @subject, @owner, @subject_owner, @size, @creation, @desc, @updated_at)
       ON CONFLICT(jid) DO UPDATE SET
         subject=COALESCE(excluded.subject, group_metadata.subject),
         owner=COALESCE(excluded.owner, group_metadata.owner),
         subject_owner=COALESCE(excluded.subject_owner, group_metadata.subject_owner),
         size=COALESCE(excluded.size, group_metadata.size),
         creation=COALESCE(excluded.creation, group_metadata.creation),
         desc=COALESCE(excluded.desc, group_metadata.desc),
         updated_at=excluded.updated_at`,
    );
    stmt.run(meta);
  }

  getGroupMeta(jid: string): StoredGroupMeta | null {
    const stmt = this.db.prepare(
      `SELECT jid, subject, owner, subject_owner, size, creation, desc, updated_at
       FROM group_metadata
       WHERE jid = ?`,
    );
    return stmt.get(jid) || null;
  }

  replaceGroupParticipants(
    groupJid: string,
    participants: StoredGroupParticipant[],
  ): void {
    const del = this.db.prepare(
      `DELETE FROM group_participants WHERE group_jid = ?`,
    );
    const ins = this.db.prepare(
      `INSERT OR REPLACE INTO group_participants
       (group_jid, participant_jid, admin, updated_at)
       VALUES (@group_jid, @participant_jid, @admin, @updated_at)`,
    );
    const tx = this.db.transaction(() => {
      del.run(groupJid);
      for (const p of participants) {
        ins.run(p);
      }
    });
    tx();
  }

  listGroupParticipants(jid: string): StoredGroupParticipant[] {
    const stmt = this.db.prepare(
      `SELECT group_jid, participant_jid, admin, updated_at
       FROM group_participants
       WHERE group_jid = ?
       ORDER BY participant_jid ASC`,
    );
    return stmt.all(jid);
  }

  getMediaByMessageId(messageId: string): StoredMedia | null {
    const stmt = this.db.prepare(
      `SELECT message_id, chat_jid, file_path, filename, mimetype, size FROM media WHERE message_id = ?`,
    );
    return stmt.get(messageId) || null;
  }

  listMediaByChat(jid: string): StoredMedia[] {
    const stmt = this.db.prepare(
      `SELECT message_id, chat_jid, file_path, filename, mimetype, size FROM media WHERE chat_jid IN ${jidsOf("@jid")}`,
    );
    return stmt.all({ jid });
  }

  stats(): {
    chats: number;
    messages: number;
    media: number;
    contacts: number;
  } {
    const chats = this.db.prepare("SELECT COUNT(*) as count FROM chats").get()
      .count as number;
    const messages = this.db
      .prepare("SELECT COUNT(*) as count FROM messages")
      .get().count as number;
    const media = this.db.prepare("SELECT COUNT(*) as count FROM media").get()
      .count as number;
    const contacts = this.db
      .prepare("SELECT COUNT(*) as count FROM contacts")
      .get().count as number;
    return { chats, messages, media, contacts };
  }

  close(): void {
    try {
      this.db.close();
    } catch (error) {
      log.warn({ err: error }, "Failed to close message store");
    }
  }
}
