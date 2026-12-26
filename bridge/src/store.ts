import { DatabaseSync } from 'node:sqlite';
import { randomUUID } from 'node:crypto';
import type { DurableEvent } from './protocol.ts';

/**
 * Bridge-side state: events the app has not confirmed yet, and the original
 * encoded messages, which replies, downloads and WhatsApp's retry requests need.
 */
export class Store {
  /** Names this numbering of events. A new file means a new numbering. */
  readonly id: string;
  #db: DatabaseSync;
  #push; #ack; #pending; #putRaw; #getRaw; #getRawAny; #putAlias; #getAlias; #last;

  constructor(path: string) {
    this.#db = new DatabaseSync(path);
    this.#db.exec(`
      PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 5000; PRAGMA cache_size = -1024;
      CREATE TABLE IF NOT EXISTS outbox (seq INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS raw (chat TEXT NOT NULL, id TEXT NOT NULL, ts INTEGER NOT NULL, body BLOB NOT NULL, PRIMARY KEY (chat, id)) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS raw_id ON raw (id);
      CREATE INDEX IF NOT EXISTS raw_ts ON raw (chat, ts);
      CREATE TABLE IF NOT EXISTS deadlines (chat TEXT NOT NULL, id TEXT NOT NULL, due INTEGER NOT NULL, PRIMARY KEY(chat,id)) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS deadlines_due ON deadlines(due);
      CREATE TABLE IF NOT EXISTS identity (id TEXT NOT NULL);
      CREATE TABLE IF NOT EXISTS done (task TEXT PRIMARY KEY) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS expiry (chat TEXT PRIMARY KEY, seconds INTEGER NOT NULL) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS members (chat TEXT PRIMARY KEY, digest TEXT NOT NULL) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS alias (lid TEXT PRIMARY KEY, pn TEXT NOT NULL) WITHOUT ROWID;`);
    if (!this.#db.prepare('SELECT id FROM identity').get()) this.#db.prepare('INSERT INTO identity VALUES (?)').run(randomUUID());
    this.id = (this.#db.prepare('SELECT id FROM identity').get() as { id: string }).id;
    const p = (sql: string) => this.#db.prepare(sql);
    this.#push = p('INSERT INTO outbox (body) VALUES (?)');
    this.#ack = p('DELETE FROM outbox WHERE seq <= ?');
    this.#pending = p('SELECT seq, body FROM outbox WHERE seq > ? ORDER BY seq LIMIT 50');
    this.#putRaw = p('INSERT INTO raw (chat, id, ts, body) VALUES (?, ?, ?, ?) ON CONFLICT DO UPDATE SET body = excluded.body, ts = excluded.ts');
    this.#getRaw = p('SELECT body FROM raw WHERE chat = ? AND id = ?');
    // A retry may use a phone JID for an earlier LID. Never cross chat
    // boundaries simply because another sender supplied the same message ID.
    this.#getRawAny = p('SELECT r.body FROM raw r JOIN alias a ON a.lid=r.chat WHERE r.id=? AND a.pn=? LIMIT 1');
    this.#putAlias = p('INSERT INTO alias VALUES (?, ?) ON CONFLICT DO UPDATE SET pn = excluded.pn WHERE pn <> excluded.pn');
    this.#getAlias = p('SELECT pn FROM alias WHERE lid = ?');
    this.#last = p('SELECT body FROM raw WHERE chat = ? ORDER BY ts DESC LIMIT 50');
  }

  transaction<T>(run: () => T): T {
    this.#db.exec('BEGIN IMMEDIATE');
    try {
      const out = run();
      this.#db.exec('COMMIT');
      return out;
    } catch (e) {
      this.#db.exec('ROLLBACK');
      throw e;
    }
  }

  push(event: DurableEvent): number { return Number(this.#push.run(JSON.stringify(event)).lastInsertRowid) }
  ack(seq: number) { this.#ack.run(seq) }

  /** Unconfirmed events after `seq`, a page at a time. */
  pending(after: number): (DurableEvent & { seq: number })[] {
    return (this.#pending.all(after) as { seq: number; body: string }[]).map(r => ({ ...JSON.parse(r.body), seq: r.seq }));
  }

  putRaw(chat: string, id: string, ts: number, body: Uint8Array) { this.#putRaw.run(chat, id, ts, body) }
  scheduleExpiry(chat: string, id: string, due: number) {
    this.#db.prepare('INSERT INTO deadlines VALUES (?,?,?) ON CONFLICT DO UPDATE SET due=min(due,excluded.due)').run(chat,id,due);
  }
  expire(now: number, resolve: (chat: string) => string) {
    const due = this.#db.prepare('SELECT chat,id FROM deadlines WHERE due<=? LIMIT 500').all(now) as {chat:string;id:string}[];
    if (!due.length) return false;
    this.transaction(() => {
      for (const {chat,id} of due) {
        this.#db.prepare('DELETE FROM raw WHERE chat=? AND id=?').run(chat,id);
        this.#db.prepare('DELETE FROM deadlines WHERE chat=? AND id=?').run(chat,id);
        this.push({event:'delete', chat:resolve(chat), id});
      }
    });
    return true;
  }
  getRaw(chat: string, id: string): Uint8Array | undefined {
    const row = (this.#getRaw.get(chat, id) ?? this.#getRawAny.get(id, chat)) as { body: Uint8Array } | undefined;
    return row?.body;
  }
  /** The newest messages of a chat, newest first. */
  lastRaw(chat: string): Uint8Array[] { return (this.#last.all(chat) as { body: Uint8Array }[]).map(r => r.body) }

  /** One-time work already finished for this account. */
  isDone(task: string): boolean { return !!this.#db.prepare('SELECT 1 FROM done WHERE task = ?').get(task) }
  setDone(task: string) { this.#db.prepare('INSERT OR IGNORE INTO done VALUES (?)').run(task) }
  /** Stored messages of every one-to-one chat. */
  *directRaw(): Generator<{ chat: string; body: Uint8Array }> {
    yield* this.#db.prepare("SELECT chat, body FROM raw WHERE chat NOT LIKE '%@g.us' ORDER BY ts").iterate() as Iterable<{ chat: string; body: Uint8Array }>;
  }

  /** Every stored message, a page at a time so that other work gets a turn. */
  rawAfter(chat: string, id: string, limit: number): { chat: string; id: string; ts: number; body: Uint8Array }[] {
    return this.#db.prepare('SELECT chat, id, ts, body FROM raw WHERE (chat, id) > (?, ?) ORDER BY chat, id LIMIT ?').all(chat, id, limit) as { chat: string; id: string; ts: number; body: Uint8Array }[];
  }
  dropRaw(chat: string) {
    this.#db.prepare('DELETE FROM deadlines WHERE chat = ?').run(chat);
    this.#db.prepare('DELETE FROM raw WHERE chat = ?').run(chat);
  }

  /** How long messages last in a chat. What we send there has to say so too. */
  expiry(chat: string): number { return (this.#db.prepare('SELECT seconds FROM expiry WHERE chat = ?').get(chat) as { seconds: number } | undefined)?.seconds ?? 0 }
  /** Returns true when that changed. */
  setExpiry(chat: string, seconds: number): boolean {
    if (this.expiry(chat) === seconds) return false;
    this.#db.prepare('INSERT INTO expiry VALUES (?, ?) ON CONFLICT DO UPDATE SET seconds = excluded.seconds').run(chat, seconds);
    return true;
  }

  /** Returns true when the group's members are not the ones the app was told. */
  setMembers(chat: string, digest: string): boolean {
    const sql = 'INSERT INTO members VALUES (?, ?) ON CONFLICT DO UPDATE SET digest = excluded.digest WHERE digest <> excluded.digest';
    return Number(this.#db.prepare(sql).run(chat, digest).changes) > 0;
  }

  /** Returns true when this mapping is new. */
  putAlias(lid: string, pn: string): boolean {
    const moved = Number(this.#putAlias.run(lid, pn).changes) > 0;
    if (moved) for (const table of ['raw', 'deadlines', 'expiry']) this.#db.prepare(`UPDATE OR REPLACE ${table} SET chat = ? WHERE chat = ?`).run(pn, lid);
    return moved;
  }
  alias(lid: string): string | undefined { return (this.#getAlias.get(lid) as { pn: string } | undefined)?.pn }

  wipe() { this.#db.exec('DELETE FROM outbox; DELETE FROM deadlines; DELETE FROM raw; DELETE FROM alias; DELETE FROM expiry; DELETE FROM members; DELETE FROM done;') }
  close() { this.#db.close() }
}
