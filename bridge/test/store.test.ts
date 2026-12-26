import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, test } from 'node:test';
import { Store } from '../src/store.ts';

const LID = '12345@lid';
const PN = '10000000001@s.whatsapp.net';
const ID = 'M1';

let dir: string, store: Store;

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), 'dak-store-'));
  store = new Store(join(dir, 'bridge.db'));
});

afterEach(() => {
  store.close();
  rmSync(dir, { recursive: true, force: true });
});

test('putAlias moves pending deadlines so expire removes the raw row', () => {
  const due = 1_700_000_000;
  store.putRaw(LID, ID, due - 100, new Uint8Array([1, 2, 3]));
  store.scheduleExpiry(LID, ID, due);

  assert.equal(store.putAlias(LID, PN), true);
  assert.equal(store.expire(due, () => PN), true);

  assert.equal(store.getRaw(PN, ID), undefined);
  assert.equal(store.getRaw(LID, ID), undefined);
  assert.deepEqual(store.lastRaw(PN), []);
});
