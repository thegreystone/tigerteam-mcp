/*
 * Copyright (C) 2026 Marcus Hirt
 *
 * This software is free:
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 *
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 * 3. The name of the author may not be used to endorse or promote products
 *    derived from this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE AUTHOR ``AS IS'' AND ANY EXPRESSED OR
 * IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED WARRANTIES
 * OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE DISCLAIMED.
 * IN NO EVENT SHALL THE AUTHOR BE LIABLE FOR ANY DIRECT, INDIRECT,
 * INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT
 * NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE OF
 * THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const dir = path.dirname(fileURLToPath(import.meta.url));
const source = fs.readFileSync(path.resolve(dir, '../../main/resources/operator-notifications.js'), 'utf8');
const { vectors, summaries } = JSON.parse(
  fs.readFileSync(path.join(dir, 'operator-notification-filter-vectors.json'), 'utf8'));

// Without any object of a browser: the filter must not need one, and the console includes it inline.
assert.ok(!/<\/script/i.test(source));
const page = vm.createContext({});
vm.runInContext(source, page);
const N = page.TigerTeamNotifications;
const plainObject = value => JSON.parse(JSON.stringify(value));

let checks = 0;
const test = async (name, body) => {
  try {
    await body();
    checks++;
  } catch (e) {
    e.message = name + ': ' + e.message;
    throw e;
  }
};

// ── The shared cases ──
for (const v of vectors) {
  await test(v.name, () => {
    const { rule, notify } = N.filter(v.event, v.settings, v.position, v.senders);
    assert.deepEqual({ rule, notify }, { rule: v.expect.rule, notify: v.expect.notify });
    assert.equal('content' in v.expect, notify);
    if (notify) assert.deepEqual(plainObject(N.content(v.event)), v.expect.content);
  });
}
await test('every rule decides at least one case', () => {
  assert.deepEqual([...new Set(vectors.map(v => v.expect.rule))].sort(), [1, 2, 3, 4, 5, 6, 7]);
});
await test('no text of an approval is shown', () => {
  for (const v of vectors.filter(v => v.event.details.approval && v.expect.notify))
    assert.ok(!JSON.stringify(N.content(v.event)).includes('rm -rf'));
});
await test('settings that are missing or damaged', () => {
  for (const raw of [undefined, null, 'x', {}, { messages: 'ALL', approvals: 'no', repliesToMe: 1 }])
    assert.deepEqual(plainObject(N.settings(raw)),
      { messages: 'off', approvals: true, repliesToMe: false, enabledAt: '' });
});
await test('events that are missing or damaged', () => {
  for (const event of [undefined, null, {}, { type: 'MESSAGE_POSTED', details: null }])
    assert.equal(N.filter(event, { messages: 'all', enabledAt: '2026-01-01T00:00:00Z' }, 0, null).notify, false);
});

// ── All tabs of one browser ──
const HISTORY = { storageInstanceId: 'store', historyResets: 4 };
const ALL = { messages: 'all', approvals: true, repliesToMe: false, enabledAt: '2026-12-31T12:00:00Z' };
const message = (seq, channel = 'team', more = {}) => ({ seq, channel, type: 'MESSAGE_POSTED', actorId: 'gemini',
  createdAt: '2026-12-31T12:00:05Z', mentions: [], details: { kind: 'COMMENT', body: 'Event ' + seq, ...more } });

/**
 * localStorage and navigator.locks as tabs share them. Real tabs run in processes of their own, so
 * reading and writing a position without its lock is an error here, although one thread runs all.
 */
function browser() {
  const data = new Map(), queues = new Map(), held = new Set(), log = [];
  const guarded = key => {
    if (key.includes('.position.') && !held.has(key)) log.push('without lock');
    return key;
  };
  return {
    data, log,
    localStorage: {
      getItem: key => data.get(guarded(key)) ?? null,
      setItem: (key, value) => { data.set(guarded(key), String(value)); log.push('write'); },
      removeItem: key => { data.delete(key); }
    },
    navigator: { locks: {
      request(name, work) {
        const turn = (queues.get(name) ?? Promise.resolve()).then(() => new Promise(r => setTimeout(r, 1)))
          .then(() => { held.add(name); return work(); }).finally(() => held.delete(name));
        queues.set(name, turn.catch(() => {}));
        return turn;
      }
    } }
  };
}
const seqs = hits => Array.from(hits, hit => hit.event.seq);

await test('a late tab shows nothing, also after the notification was dismissed', async () => {
  const shared = browser(), first = N.positions(shared), second = N.positions(shared);
  await first.start(HISTORY, 'team', 41);
  assert.deepEqual(seqs(await first.handle(HISTORY, 'team', [message(42)], ALL)), [42]);
  assert.deepEqual(seqs(await second.handle(HISTORY, 'team', [message(42)], ALL)), []);
  // Also in a tab that was opened later, and which starts with an older end of the channel.
  const third = N.positions(shared);
  await third.start(HISTORY, 'team', 41);
  assert.deepEqual(seqs(await third.handle(HISTORY, 'team', [message(42), message(43)], ALL)), [43]);
});
await test('tabs that get an event at the same time show it once', async () => {
  const shared = browser(), tabs = Array.from({ length: 8 }, () => N.positions(shared));
  await Promise.all(tabs.map(tab => tab.start(HISTORY, 'team', 41)));
  const hits = await Promise.all(tabs.map(tab => tab.handle(HISTORY, 'team', [message(42)], ALL)));
  assert.equal(hits.flat().length, 1);
  assert.ok(!shared.log.includes('without lock'));
});
await test('the position is saved before anything can be shown', async () => {
  const shared = browser(), tab = N.positions(shared);
  await tab.start(HISTORY, 'team', 41);
  shared.log.length = 0;
  await tab.handle(HISTORY, 'team', [message(42)], ALL).then(() => shared.log.push('show'));
  assert.deepEqual(shared.log, ['write', 'show']);
});
await test('the same seq after a history reset is another event', async () => {
  const shared = browser(), tab = N.positions(shared), next = { ...HISTORY, historyResets: 5 };
  await tab.start(HISTORY, 'team', 41);
  const before = await tab.handle(HISTORY, 'team', [message(42)], ALL);
  await tab.start(next, 'team', 41);
  const after = await tab.handle(next, 'team', [message(42)], ALL);
  assert.deepEqual([seqs(before), seqs(after)], [[42], [42]]);
  assert.notEqual(N.present(before)[0].tag, N.present(after)[0].tag);
  // Events that the server had already at the reset are old, although this key is new.
  const again = { ...HISTORY, historyResets: 6 };
  await tab.start(again, 'team', 42);
  assert.deepEqual(seqs(await tab.handle(again, 'team', [message(40), message(42)], ALL)), []);
});
await test('another database with the same count has its own position', async () => {
  const tab = N.positions(browser()), other = { storageInstanceId: 'other', historyResets: 4 };
  await tab.start(HISTORY, 'team', 100);
  await tab.start(other, 'team', 41);
  assert.deepEqual(seqs(await tab.handle(other, 'team', [message(42)], ALL)), [42]);
});
await test('one channel loads again while another continues', async () => {
  const tab = N.positions(browser());
  await tab.start(HISTORY, 'team', 40);
  await tab.start(HISTORY, 'ops', 40);
  assert.deepEqual(seqs(await tab.handle(HISTORY, 'team', [message(50)], ALL)), [50]);
  assert.deepEqual(seqs(await tab.handle(HISTORY, 'ops', [message(45, 'ops')], ALL)), [45]);
  await tab.start(HISTORY, 'team', 50);
  const [team, ops] = await Promise.all([
    tab.handle(HISTORY, 'team', [message(48), message(50), message(52)], ALL),
    tab.handle(HISTORY, 'ops', [message(51, 'ops')], ALL)]);
  assert.deepEqual([seqs(team), seqs(ops)], [[52], [51]]);
});
await test('an event that does not notify is handled too', async () => {
  const tab = N.positions(browser());
  await tab.start(HISTORY, 'team', 41);
  assert.deepEqual(seqs(await tab.handle(HISTORY, 'team', [message(42)], { ...ALL, messages: 'addressed' })), []);
  assert.deepEqual(seqs(await tab.handle(HISTORY, 'team', [message(42)], ALL)), []);
});
await test('without a start, a wrong channel or an unknown history nothing notifies', async () => {
  const shared = browser(), tab = N.positions(shared);
  assert.deepEqual(seqs(await tab.handle(HISTORY, 'team', [message(42)], ALL)), []);
  await tab.start(HISTORY, 'team', 42);
  assert.deepEqual(seqs(await tab.handle(HISTORY, 'team', [message(43, 'ops')], ALL)), []);
  for (const bad of [null, {}, { storageInstanceId: '', historyResets: 4 }, { storageInstanceId: 's' }]) {
    assert.equal(await tab.start(bad, 'team', 1), false);
    assert.deepEqual(seqs(await tab.handle(bad, 'team', [message(43)], ALL)), []);
  }
});
await test('the senders of a thread are asked for only in replies', async () => {
  const tab = N.positions(browser()), asked = [], mode = { ...ALL, messages: 'addressed', repliesToMe: true };
  await tab.start(HISTORY, 'team', 41);
  const senders = async event => {
    asked.push(event.seq);
    if (event.seq === 44) throw new Error('offline');
    return { root: 'operator', parent: 'gemini' };
  };
  const reply = { threadSeq: 30, replyToSeq: 35 };
  const hits = await tab.handle(HISTORY, 'team',
    [message(42), message(43, 'team', reply), message(44, 'team', reply)], mode, senders);
  assert.deepEqual([seqs(hits), asked], [[43], [43, 44]]);
  assert.deepEqual(plainObject(N.thread(message(1, 'team', reply))), { root: 30, parent: 35 });
  assert.deepEqual(plainObject(N.thread(message(1, 'team', { threadSeq: 30 }))), { root: 30, parent: 30 });
});
await test('a browser that cannot share the position gets no notifications', async () => {
  const good = browser();
  assert.equal(N.positions({}), null);
  assert.equal(N.positions({ localStorage: good.localStorage, navigator: {} }), null);
  assert.equal(N.positions({ navigator: good.navigator }), null);
  assert.equal(N.positions({ navigator: good.navigator, get localStorage() { throw new Error('denied'); } }), null);
  assert.equal(N.positions({ navigator: good.navigator,
    localStorage: { ...good.localStorage, setItem() { throw new Error('full'); } } }), null);
  assert.equal(good.data.size, 0, 'the probe leaves nothing behind');
  // It fails later: nothing is shown, because another tab would show it again.
  const full = browser(), tab = N.positions(full);
  await tab.start(HISTORY, 'team', 41);
  full.localStorage.setItem = () => { throw new Error('full'); };
  assert.deepEqual(seqs(await tab.handle(HISTORY, 'team', [message(42)], ALL)), []);
});

// ── After an interruption ──
for (const s of summaries) {
  await test('summary for ' + s.name, () => {
    const hits = Array.from({ length: s.hits }, (_, i) => ({ history: HISTORY, event: message(i + 1, i % 2 ? 'ops' : 'team') }));
    const shown = N.present(hits);
    assert.equal(shown.length, s.shown);
    assert.equal(new Set(Array.from(shown, n => n.tag)).size, s.shown);
    if (s.text !== null) assert.equal(shown[0].text, s.text);
  });
}

console.log('operator-notifications.js: ' + checks + ' checks passed, ' + vectors.length + ' of them shared cases');
