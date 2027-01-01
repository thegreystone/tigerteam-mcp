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
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

// The operator part of the console, with the real scripts for signing and notifications.
const dir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../main/resources');
const read = name => fs.readFileSync(path.join(dir, name), 'utf8');
const html = read('tigerteam-console.html');
const pageScript = /<script>([\s\S]*?)<\/script>/.exec(html)[1];
const authScript = read('operator-auth.js');
const notifyScript = read('operator-notifications.js');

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

const CLUSTER = '66d0b9fd-c404-414a-8d2a-127601722f41';
const STORE = 'a8cfccd5-9bd7-4f5c-8557-5a4475573100';
const NAME_1 = '1'.repeat(64);
const NAME_2 = '2'.repeat(64);
const sha = data => crypto.createHash('sha256').update(data).digest();
const hex = data => sha(data).toString('hex');
const json = text => JSON.parse(Buffer.from(text, 'base64url'));

// ── A small page ──
class Node {
  constructor(tag, text = '') {
    Object.assign(this, { tag, text, className: '', childNodes: [], parentNode: null, attributes: new Map(), dataset: {}, style: {},
      listeners: new Map(), value: '', checked: false, disabled: false, title: '', id: '', open: false, scrollTop: 0, scrollHeight: 0,
      clientHeight: 0 });
    const names = () => this.className.split(/\s+/).filter(Boolean);
    this.classList = {
      contains: c => names().includes(c),
      add: (...list) => { this.className = [...new Set([...names(), ...list])].join(' '); },
      remove: (...list) => { this.className = names().filter(c => !list.includes(c)).join(' '); },
      toggle: (c, on = !names().includes(c)) => on ? this.classList.add(c) : this.classList.remove(c)
    };
  }
  get nodeType() { return this.tag === '#text' ? 3 : 1; }
  get textContent() { return this.text + this.childNodes.map(n => n.textContent).join(''); }
  set textContent(value) { this.replaceChildren(...value === null || value === undefined || value === '' ? [] : [String(value)]); }
  get firstChild() { return this.childNodes[0] ?? null; }
  get children() { return this.childNodes.filter(n => n.nodeType === 1); }
  append(...nodes) {
    for (const n of nodes) {
      const node = n instanceof Node ? n : new Node('#text', String(n));
      node.remove();
      node.parentNode = this;
      this.childNodes.push(node);
    }
  }
  appendChild(node) { this.append(node); return node; }
  insertBefore(node, before) {
    this.append(node);
    this.childNodes.pop();
    this.childNodes.splice(before ? this.childNodes.indexOf(before) : this.childNodes.length, 0, node);
    return node;
  }
  replaceChildren(...nodes) {
    for (const n of this.childNodes) n.parentNode = null;
    this.childNodes = [];
    this.append(...nodes);
  }
  remove() {
    if (this.parentNode) this.parentNode.childNodes = this.parentNode.childNodes.filter(n => n !== this);
    this.parentNode = null;
  }
  cloneNode(deep) {
    const copy = Object.assign(new Node(this.tag, this.text), { className: this.className, href: this.href, title: this.title });
    if (deep) copy.append(...this.childNodes.map(n => n.cloneNode(true)));
    return copy;
  }
  contains(node) { return node === this || this.childNodes.some(n => n.contains(node)); }
  setAttribute(name, value) { this.attributes.set(name, String(value)); }
  getAttribute(name) { return this.attributes.get(name) ?? null; }
  removeAttribute(name) { this.attributes.delete(name); }
  addEventListener(type, run) { this.listeners.set(type, [...this.listeners.get(type) ?? [], run]); }
  fire(type, more = {}) {
    const event = { type, target: this, currentTarget: this, prevented: false, stopPropagation() {}, preventDefault() { this.prevented = true; }, ...more };
    for (const run of this.listeners.get(type) ?? []) run(event);
    return event;
  }
  click() { if (!this.disabled) this.fire('click'); }
  focus() {}
  scrollIntoView() {}
  setSelectionRange() {}
  showModal() { this.open = true; }
  close() {
    if (!this.open) return;
    this.open = false;
    this.fire('close');
  }
  all(test) { return this.childNodes.flatMap(n => [...test(n) ? [n] : [], ...n.all(test)]); }
  querySelectorAll(selector) {
    const parts = selector.split(',').map(s => s.trim());
    return this.all(n => n.nodeType === 1 && parts.some(s => s.startsWith('.') ? n.classList.contains(s.slice(1)) : n.tag === s));
  }
  querySelector(selector) { return this.querySelectorAll(selector)[0] ?? null; }
  button(label) { return this.all(n => n.tag === 'button' && n.textContent === label)[0]; }
}

/** A console with a server that answers from status, devices and answers, and with passkeys that need no person. */
class Console {
  status = { enrolled: false, clusterId: CLUSTER, hubEpoch: 7, hub: true, storageInstanceId: STORE, currentName: null,
    pendingPasskeyRequest: null, pendingSignedReset: false, ipv6LoopbackOccupied: false, olderHubWarning: null, activeHubNodeId: 'mac' };
  devices = [];
  cluster = { mode: 'HUB', voters: [] };
  channels = [{ name: 'team', lastEventSeq: 100 }];
  events = [];
  members = [];
  answers = new Map();
  requests = [];
  touches = [];
  passkeys = new Map();
  storage = new Map();
  shown = [];
  timers = new Map();

  constructor(change = {}) {
    Object.assign(this, change);
    this.open();
  }

  /** Also for a second tab or after a reload: the storage and the passkeys stay. */
  open() {
    const elements = new Map(), self = this;
    for (const [, tag, id] of html.matchAll(/<(\w+)[^>]*\bid="([^"]+)"/g)) elements.set(id, Object.assign(new Node(tag), { id }));
    this.listeners = new Map();
    this.document = { hidden: false, title: '', body: new Node('body'), activeElement: null, hasFocus: () => !this.document.hidden,
      getElementById: id => elements.get(id) ?? null, createElement: tag => new Node(tag), createElementNS: (_ns, tag) => new Node(tag), createTextNode: text => new Node('#text', String(text ?? '')),
      createDocumentFragment: () => new Node('fragment'), querySelectorAll: () => [], querySelector: () => null, addEventListener() {} };
    class Notification {
      static permission = 'default';
      static asked = 0;
      static async requestPermission() { Notification.asked++; return Notification.permission = 'granted'; }
      constructor(title, options) { self.shown.push(Object.assign(this, { title }, options)); }
      close() { this.closed = true; }
    }
    this.Notification = Notification;
    const window = { location: { origin: 'http://localhost:8089', hostname: this.hostname ?? 'localhost', port: '8089' },
      addEventListener() {}, focus() {} };
    let timer = 0;
    const page = { __TT_TEST_HOOK__: true, __TT_SKIP_AUTO_BOOT__: true, window, document: this.document, Notification, URL, TextEncoder, TextDecoder,
      atob, btoa, console,
      navigator: { userAgent: 'Mozilla/5.0 (Windows NT 10.0) Chrome/130.0 Safari/537.36 Edg/130.0', clipboard: { async writeText() {} },
        locks: { request: async (_key, run) => run() },
        credentials: { create: o => this.create(o.publicKey), get: o => this.get(o.publicKey) } },
      crypto: { subtle: crypto.webcrypto.subtle, randomUUID: () => crypto.randomUUID(), getRandomValues: a => crypto.webcrypto.getRandomValues(a) },
      localStorage: { getItem: k => this.storage.get(k) ?? null, setItem: (k, v) => this.storage.set(k, String(v)), removeItem: k => this.storage.delete(k) },
      fetch: (url, init) => this.answer(url, init),
      setTimeout: (run, ms) => { this.timers.set(++timer, { run, ms }); return timer; }, clearTimeout: id => this.timers.delete(id),
      setInterval: () => 0, clearInterval() {},
      TigerTeamPairing: { create: (root, actions) => (this.pairing = { root, actions, started: 0, closed: 0,
        start() { this.started++; }, close() { this.closed++; } }) } };
    page.globalThis = page;
    vm.createContext(page);
    if (!this.withoutScripts) for (const script of [authScript, notifyScript]) vm.runInContext(script, page);
    vm.runInContext(pageScript, page);
    this.page = page;
    this.ui = page.__TT_CONSOLE_EXPORT__;
    this.o = this.ui.operator;
    this.ui.bindUiEvents();
    this.o.bindOperator();
  }

  id(id) { return this.document.getElementById(id) ?? assert.fail('no element ' + id); }
  shows(id) { return this.id(id).style.display !== 'none'; }

  // ── Passkeys ──
  newKey(more = {}) {
    const pair = crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' });
    const id = crypto.randomBytes(20), spki = pair.publicKey.export({ type: 'spki', format: 'der' });
    this.passkeys.set(id.toString('base64url'), pair);
    return { keyId: hex(spki), keyType: 'webauthn_es256', level: 'APPROVE', publicKeySpki: spki.toString('base64url'),
      credentialId: id.toString('base64url'), rpId: 'localhost', deviceId: 'browser-1', deviceName: 'Office PC', isRoot: false,
      createdMs: 1, lastUsedMs: 2, revokedMs: 0, rootGeneration: 0, ...more };
  }
  async create(options) {
    this.touches.push({ create: options });
    if (this.refuse) throw new Error('cancelled');
    const key = this.newKey();
    return { rawId: new Uint8Array(Buffer.from(key.credentialId, 'base64url')).buffer, response: {
      getPublicKey: () => new Uint8Array(Buffer.from(key.publicKeySpki, 'base64url')).buffer, getPublicKeyAlgorithm: () => -7 } };
  }
  async get(options) {
    const id = Buffer.from(options.allowCredentials[0].id).toString('base64url');
    this.touches.push({ get: id });
    if (this.refuse) throw new Error('cancelled');
    const clientDataJSON = Buffer.from(JSON.stringify({ challenge: Buffer.from(options.challenge).toString('base64url') }));
    const authenticatorData = Buffer.concat([sha('localhost'), Buffer.from([5, 0, 0, 0, 1])]);
    return { response: { clientDataJSON, authenticatorData,
      signature: crypto.sign('sha256', Buffer.concat([authenticatorData, sha(clientDataJSON)]), this.passkeys.get(id).privateKey) } };
  }

  // ── Server ──
  async answer(url, init = {}) {
    const method = init.method ?? 'GET', [route, query = ''] = url.split('?'), body = init.body && JSON.parse(init.body);
    const request = { method, route, query: new URLSearchParams(query), body, headers: init.headers ?? {} };
    if (method !== 'GET') this.requests.push(request);
    const run = this.answers.get(method + ' ' + route) ?? this.answers.get(method);
    const [status, answer] = (run && await run(request)) || this.usual(request);
    return { ok: status < 300, status, statusText: '', json: async () => JSON.parse(JSON.stringify(answer)) };
  }
  usual({ method, route, query }) {
    if (method !== 'GET') return [200, {}];
    if (route === '/api/operator/status') return this.status ? [200, this.status] : [404, {}];
    if (route === '/api/operator/devices') return [200, { keys: this.devices }];
    if (route === '/api/channels') return [200, { channels: this.channels, cluster: this.cluster, historyResets: 0 }];
    if (route.endsWith('/approvals')) return [200, { approvalsAvailable: true, open: [], serverTime: new Date().toISOString() }];
    if (route.endsWith('/approval-policy')) return [200, { policy: { mode: 'OFF', entries: [], revision: 3 }, canDecide: false }];
    if (route.endsWith('/events')) {
      const after = Number(query.get('afterSeq')), events = this.events.filter(e => e.seq > after).slice(0, Number(query.get('limit') ?? 200));
      return [200, { events, lastSeq: events.at(-1)?.seq ?? after, hasMore: false, historyResets: 0 }];
    }
    if (/^\/api\/channels\/[^/]+$/.test(route)) return [200, { channel: { name: route.split('/')[3], coordinatorId: 'gemini', lastEventSeq: 100,
      lastChannelSeq: 1 }, members: this.members, documents: [{ name: 'notes.md', version: 4 }], recentEvents: [] }];
    if (route.endsWith('/docs')) return [200, { summary: { name: 'notes.md', version: 4 }, content: 'old', canWrite: true }];
    if (route.endsWith('/threads')) return [200, { threads: [] }];
    return [200, { agents: this.members.map(m => ({ channel: 'team', ...m })) }];
  }

  /** The last request, without what differs each time. With a passkey it has to be signed. */
  last() {
    const { method, route, body } = this.requests.at(-1);
    if (!body.claims) return { method, route, body };
    const { v, clusterId, keyId, requestId, ts, nameId, ...claims } = json(body.claims);
    assert.deepEqual([v, clusterId, keyId], [1, CLUSTER, this.key.keyId]);
    assert.match(requestId, /^[0-9a-f-]{36}$/);
    this.nameId = nameId;
    return { method, route, claims, payload: body.payload, touch: body.proof.type === 'webauthn' };
  }

  /** With the Creator key, and a passkey in this browser. */
  static async paired(change = {}) {
    const c = new Console(change);
    c.root = c.newKey({ isRoot: true, rootGeneration: 1, deviceId: 'browser-root', deviceName: 'Mac' });
    c.key = c.newKey({ deviceId: 'browser-1' });
    c.devices = [c.root, c.key];
    Object.assign(c.status, { enrolled: true, rootKeySha256: c.root.keyId, rootFingerprint16: c.root.keyId.slice(0, 16), rootDeviceName: 'Mac',
      rootGeneration: 1, enrolledAt: '2026-12-31T12:00:00Z', currentName: { nameId: NAME_1, gen: 1, name: 'Marcus', alias: 'marcus' } });
    c.storage.set('tigerteam.operator.browser', JSON.stringify({ [CLUSTER]: { keyId: c.key.keyId, roots: [c.root.keyId] } }));
    await c.ui.loadChannels();
    await c.o.refreshOperator();
    return c;
  }
  /** Waits for the page. The pauses that it makes itself end at once, but not the regular look every 5 seconds. */
  async until(condition) {
    for (const end = Date.now() + 10000; !condition();) {
      assert.ok(Date.now() < end, 'it did not happen: ' + condition);
      await new Promise(resolve => setTimeout(resolve, 1));
      for (const [id, t] of [...this.timers]) if (t.ms < 5000) { this.timers.delete(id); t.run(); }
    }
  }
  async finish(work) {
    let done = false;
    work.then(() => { done = true; }, () => { done = true; });
    await this.until(() => done);
    return work;
  }
}

const message = (seq, more = {}, details = {}) => ({ seq, channelSeq: seq, channel: 'team', type: 'MESSAGE_POSTED', actorId: 'claude',
  summary: 'text', mentions: [], createdAt: new Date(Date.now() + 1000).toISOString(), ...more, details: { kind: 'CHAT', body: 'text ' + seq, ...details } });

// ── Page ──
await test('the scripts are loaded before the page, and nothing is inline', () => {
  const markup = html.replace(/<script>[\s\S]*?<\/script>/, '<inline>');
  assert.match(markup, /<script src="\/operator-auth\.js"><\/script>\s*<script src="\/operator-notifications\.js"><\/script>\s*<script src="\/operator-pairing\.js"><\/script>\s*<inline>/);
  assert.equal(markup.match(/<script/g).length, 3);
  assert.doesNotMatch(markup, /\son[a-z]+\s*=/i);
});

// ── Without a Creator key ──
await test('without a Creator key, and with a server that has none, requests are as before', async () => {
  for (const change of [{}, { status: null }, { withoutScripts: true, status: null }]) {
    const c = new Console(change);
    await c.ui.loadChannels();
    await c.o.refreshOperator();
    assert.equal(c.o.readOnlyReason(), '');
    c.id('msgBody').value = ' Hello ';
    c.id('msgSubject').value = 'About';
    c.id('msgKind').value = 'SUGGESTION';
    await c.ui.sendMainChannelMsg();
    assert.deepEqual(c.last(), { method: 'POST', route: '/api/channels/team/messages', body: { kind: 'SUGGESTION', subject: 'About', body: 'Hello' } });
    assert.equal(c.touches.length, 0);
    assert.equal(c.shows('sessionBtn'), false);
    c.o.openOperatorDialog();
    assert.equal(c.shows('enrollOpenBtn'), Boolean(c.status));
    assert.equal(c.shows('operatorDevicesPart'), false);
  }
});

await test('a server that wants a signature gets one', async () => {
  const c = await Console.paired();
  c.o.op.status = { ...c.status, enrolled: false };
  let first = true;
  c.answers.set('POST', () => first ? (first = false, [401, { error: 'signed only', code: 'OPERATOR_SIGNATURE_REQUIRED' }]) : null);
  await c.ui.makeCoord('codex');
  assert.equal(c.requests.length, 2);
  assert.equal(c.last().claims.action, 'setCoordinator');
});

// ── Lock ──
await test('a browser without a passkey can change nothing', async () => {
  const c = await Console.paired();
  c.storage.clear();
  c.open();
  await c.ui.loadChannels();
  await c.o.refreshOperator();
  assert.match(c.o.readOnlyReason(), /passkey/);
  c.id('msgBody').value = 'Hello';
  await c.ui.sendMainChannelMsg();
  await assert.rejects(c.o.mutate('POST', '/x', {}, 'setCoordinator', {}), /passkey/);
  assert.equal(c.requests.length, 0);
  assert.equal(c.id('sendMsgBtn').disabled, true);
  const banner = c.id('operatorBanners');
  assert.match(banner.textContent, /does not know the Creator key.*“Mac”/);
  assert.ok(banner.firstChild.classList.contains('danger'));
  assert.ok(banner.button('Pair this browser…') && banner.button('Use a passkey I have…'));
  assert.equal(c.shows('sessionBtn'), false);
  // Once it knew the key, the same lock is no alarm.
  c.storage.set('tigerteam.operator.browser', JSON.stringify({ [CLUSTER]: { keyId: 'gone', roots: [c.root.keyId] } }));
  await c.o.refreshOperator();
  assert.match(banner.textContent, /no active passkey/);
  assert.ok(!banner.firstChild.classList.contains('danger'));
});

await test('a revoked passkey, a reset and a new Creator key lock the page, a short break does not', async () => {
  const c = await Console.paired();
  assert.equal(c.o.canSign(), true);
  c.answers.set('GET /api/operator/status', () => [503, { error: 'busy' }]);
  await c.o.refreshOperator();
  assert.equal(c.o.canSign(), true);
  c.answers.clear();
  c.status.pendingSignedReset = true;
  await c.o.refreshOperator();
  assert.equal(c.o.canSign(), false);
  assert.match(c.id('operatorBanners').textContent, /waits for the new key/);
  c.status.pendingSignedReset = false;
  c.key.revokedMs = 5;
  await c.o.refreshOperator();
  assert.equal(c.o.canSign(), false);
  assert.equal(c.o.op.auth, null);
});

await test('banners tell what is wrong with this machine', async () => {
  const c = await Console.paired();
  // Another address of the same machine has its own storage.
  c.hostname = '127.0.0.1';
  c.storage.clear();
  c.open();
  await c.o.refreshOperator();
  assert.equal(c.o.canSign(), false);
  assert.ok(!c.id('operatorBanners').firstChild.classList.contains('danger'));
  const link = c.id('operatorBanners').querySelector('a');
  assert.equal(link.href, 'http://localhost:8089/');
  Object.assign(c.status, { ipv6LoopbackOccupied: true, ipv6LoopbackProblem: 'Port 8089 on [::1] is taken.', olderHubWarning: 'The Hub mac needs 0.8.0.' });
  await c.o.refreshOperator();
  assert.match(c.id('operatorBanners').textContent, /Port 8089 on \[::1\] is taken\.The Hub mac needs 0\.8\.0\./);
});

await test('a Spoke with a passkey can write, one without cannot', async () => {
  const c = await Console.paired({ cluster: { mode: 'SPOKE', voters: [], activeHubNodeId: 'mac' } });
  c.status.hub = false;
  await c.o.refreshOperator();
  assert.equal(c.o.readOnlyReason(), '');
  assert.equal(c.id('sendMsgBtn').disabled, false);
  c.o.openOperatorDialog();
  assert.equal(c.shows('resetOpenBtn'), false);
  const plain = new Console({ cluster: { mode: 'SPOKE', voters: [] } });
  await plain.ui.loadChannels();
  await plain.o.refreshOperator();
  assert.match(plain.o.readOnlyReason(), /Spoke/);
});

// ── Signed requests ──
await test('every action signs exactly the fields that the server compares', async () => {
  const c = await Console.paired({ members: [{ agentId: 'codex', agentGuid: 'guid-1', role: 'COLLABORATOR', presence: 'OFFLINE' }] });
  const expect = (route, touch, claims, payload, method = 'POST') => {
    assert.deepEqual(c.last(), { method, route, touch, payload, claims: { channel: 'team', ...claims } });
    assert.equal(c.nameId, NAME_1);
  };
  const team = '/api/channels/team';

  c.id('msgBody').value = 'Hello';
  c.id('msgSubject').value = ' About ';
  c.id('msgKind').value = 'DIRECTIVE';
  await c.ui.sendMainChannelMsg();
  expect(team + '/messages', false, { action: 'postMessage', kind: 'DIRECTIVE', subject: 'About', bodySha256: hex('Hello'), replyToSeq: 0,
    broadcast: false, mentions: [] }, { body: 'Hello' });
  assert.equal(c.touches.length, 1);
  assert.match(c.id('sessionBtn').textContent, /^\d+ min · Lock$/);

  await c.ui.makeCoord('codex');
  expect(team + '/coordinator', true, { action: 'setCoordinator', agentId: 'codex', reason: 'Assigned by operator via web console' });

  c.ui.openForceReleaseModal('build:mac', 'codex');
  c.id('forceReleaseReasonInput').value = ' stuck ';
  await c.ui.submitForceReleaseModal();
  expect(team + '/locks/force-release', false, { action: 'forceReleaseLock', lockKey: 'build:mac', reason: 'stuck' });

  const release = c.o.releaseReservedMember({ agentId: 'codex', agentGuid: 'guid-1' });
  c.id('confirmDialogOkBtn').click();
  await release;
  expect(team + '/members/codex/release', true, { action: 'releaseName', agentId: 'codex', expectedAgentGuid: 'guid-1',
    reason: 'Released by operator via web console' });

  const forget = c.o.forgetMachine({ nodeId: 'old', storageInstanceId: 'store-2' });
  c.id('confirmDialogOkBtn').click();
  await forget;
  expect('/api/machines/store-2/forget', true, { action: 'forgetMachine', channel: '', storageInstanceId: 'store-2' });

  await c.o.retryCarryOver('copy.db');
  assert.deepEqual([c.last().route, c.last().claims], ['/api/history-copies/retry', { action: 'retryCarryOver', channel: '', file: 'copy.db' }]);

  await c.ui.refreshApprovals();
  await c.o.savePolicy('ALL', []);
  expect(team + '/approval-policy', true, { action: 'setApprovalPolicy', mode: 'ALL', remove: [], revision: 3 }, undefined, 'PUT');

  c.id('newChNameInput').value = ' New.Team ';
  c.id('newChDescInput').value = ' For tests ';
  await c.o.submitNewChannelModal();
  const plan = '# new.team — Master Coordination Plan\n\n- **Channel:** `new.team`\n- **Owner Role:** `COORDINATOR` (write authority moves '
    + 'automatically when the coordinator changes)\n\n## Goals & Milestones\n\n_Owned and maintained by the active channel coordinator._\n';
  expect('/api/channels', c.last().touch, { action: 'createChannel', channel: 'new.team', description: 'For tests', initialPlanSha256: hex(plan) },
    { initialPlan: plan });
});

await test('approvals: the epoch goes only with an allowed call', async () => {
  const c = await Console.paired();
  const record = { approvalId: 'a-1', type: 'ACTION', tier: 'OPERATOR', state: 'PENDING', tool: 'Bash', fingerprint: 'f'.repeat(64),
    requesterId: 'claude', harness: 'claude-code', cwd: '/', action: '{"command":"ls"}', expiresAt: new Date(Date.now() + 60000).toISOString() };
  c.answers.set('GET /api/channels/team/approvals/a-1', () => [200, record]);
  await c.ui.refreshApprovals();
  for (const decision of ['ALLOW', 'DENY']) {
    await c.ui.reviewApproval('a-1');
    c.id('approvalAdd').checked = true;
    await c.ui.decideApproval(decision);
    const { claims, touch } = c.last();
    assert.equal(touch, decision === 'ALLOW');
    assert.deepEqual(claims, { action: 'resolveApproval', channel: 'team', approvalId: 'a-1', decision, expectedFingerprint: record.fingerprint,
      reason: '', addToCoordinatorList: decision === 'ALLOW', ...decision === 'ALLOW' && { hubEpoch: 7 } });
  }
});

/** A question that waits. The Hub accepts an allowed call only for its own epoch. */
async function question(c) {
  const hub = { epoch: 7, state: 'PENDING' };
  hub.move = epoch => { c.status.hubEpoch = hub.epoch = epoch; };
  c.answers.set('GET /api/channels/team/approvals/a-1', () => [200, { approvalId: 'a-1', type: 'QUESTION', tier: 'OPERATOR', state: hub.state,
    requesterId: 'claude', action: 'May I?', expiresAt: new Date(Date.now() + 60000).toISOString() }]);
  c.answers.set('GET /api/channels/team/approval-policy', () => [200, { policy: { mode: 'OFF', entries: [], revision: 3 }, canDecide: true }]);
  c.answers.set('POST /api/channels/team/approvals/a-1/resolve', ({ body }) => {
    if (!body.claims) return c.status.enrolled ? [401, { error: 'signed only', code: 'OPERATOR_SIGNATURE_REQUIRED' }] : null;
    const { decision, hubEpoch } = json(body.claims);
    return decision === 'DENY' || hubEpoch === hub.epoch ? null : [409, { code: 'conflict', error: 'Another Hub' }];
  });
  await c.ui.refreshApprovals();
  await c.ui.reviewApproval('a-1');
  c.id('approvalReason').value = 'fine';
  return hub;
}
/** What the dialog lets the operator do. The reason has to stay in each case. */
function choices(c) {
  assert.deepEqual([c.id('approvalDialog').open, c.id('approvalReason').value], [true, 'fine']);
  assert.equal(c.id('approvalAllowBtn').disabled, c.id('approvalDenyBtn').disabled);
  return [...c.id('approvalAllowBtn').disabled ? [] : ['decide'], ...c.id('approvalReadBtn').hidden ? [] : ['read again']];
}

await test('approvals: after a refusal, the next click is for the active Hub and the request as it is now', async () => {
  const c = await Console.paired(), hub = await question(c);
  hub.move(8);
  await c.ui.decideApproval('ALLOW');
  assert.equal(c.last().claims.hubEpoch, 7);
  assert.equal(c.id('approvalErr').textContent, 'Another Hub');
  assert.deepEqual(choices(c), ['decide']);
  await c.ui.decideApproval('ALLOW');
  assert.deepEqual([c.last().claims.hubEpoch, c.last().claims.reason, c.id('approvalDialog').open], [8, 'fine', false]);

  // The Hub before had carried it out, and this one knows that: there is nothing to decide any more.
  const next = await question(c);
  next.move(9);
  next.state = 'ALLOWED';
  await c.ui.decideApproval('ALLOW');
  assert.match(c.id('approvalMeta').textContent, /ALLOWED/);
  assert.deepEqual(choices(c), []);
});

await test('approvals: after a refusal, nothing can be decided until the Hub and the request have both been read', async () => {
  for (const broken of ['/api/operator/status', '/api/operator/devices', '/api/channels/team/approvals/a-1']) {
    const c = await Console.paired(), hub = await question(c), route = 'GET ' + broken, works = c.answers.get(route);
    hub.move(8);
    c.answers.set(route, () => [503, { error: 'no answer' }]);
    await c.ui.decideApproval('ALLOW');
    assert.deepEqual(choices(c), ['read again'], broken);
    assert.match(c.id('approvalErr').textContent, /^Another Hub · The request could not be read: ./);
    // Neither a click that comes too early nor another failed read changes that.
    for (const decision of ['ALLOW', 'DENY']) await c.ui.decideApproval(decision);
    c.id('approvalReadBtn').click();
    assert.deepEqual(choices(c), []);
    await c.until(() => !c.id('approvalReadBtn').hidden);
    assert.deepEqual(choices(c), ['read again'], broken);

    works ? c.answers.set(route, works) : c.answers.delete(route);
    c.id('approvalReadBtn').click();
    await c.until(() => !c.id('approvalAllowBtn').disabled);
    assert.deepEqual(choices(c), ['decide']);
    assert.equal(c.id('approvalErr').textContent, 'Another Hub');
    assert.equal(c.requests.length, 1);
    await c.ui.decideApproval('ALLOW');
    assert.deepEqual([c.last().claims.hubEpoch, c.last().claims.reason, c.id('approvalDialog').open], [8, 'fine', false]);
  }
});

await test('approvals: a request that could not be read at first can be read again', async () => {
  const c = await Console.paired(), hub = await question(c), route = 'GET /api/channels/team/approvals/a-1', works = c.answers.get(route);
  c.answers.set(route, () => [503, { error: 'no answer' }]);
  await c.ui.reviewApproval('a-1');
  c.id('approvalReason').value = 'fine';
  assert.deepEqual([c.id('approvalMeta').textContent, c.id('approvalErr').textContent, ...choices(c)],
    ['', 'The request could not be read: no answer', 'read again']);
  c.answers.set(route, works);
  hub.move(8);
  c.id('approvalReadBtn').click();
  await c.until(() => !c.id('approvalAllowBtn').disabled);
  assert.deepEqual([c.id('approvalErr').textContent, c.id('approvalAction').textContent], ['', 'May I?']);
  await c.ui.decideApproval('ALLOW');
  assert.equal(c.last().claims.hubEpoch, 8);
});

await test('approvals: a Hub that changed while the request was open is no surprise for the operator', async () => {
  const c = await Console.paired(), hub = await question(c);
  // The regular look sees the new Hub. The dialog still shows what the old one knew.
  hub.move(8);
  await c.o.refreshOperator();
  await c.ui.decideApproval('ALLOW');
  assert.deepEqual([c.requests.length, c.touches.length], [0, 0]);
  assert.match(c.id('approvalErr').textContent, /Hub has changed/);
  assert.deepEqual(choices(c), ['decide']);
  await c.ui.decideApproval('ALLOW');
  assert.equal(c.last().claims.hubEpoch, 8);
});

await test('approvals: the key is set up while the request is open', async () => {
  for (const decision of ['ALLOW', 'DENY']) for (const epoch of [7, 8]) {
    const c = await Console.paired();
    c.status.enrolled = false;
    await c.o.refreshOperator();
    const hub = await question(c);
    assert.deepEqual(choices(c), ['decide']);
    c.status.enrolled = true;
    hub.move(epoch);
    await c.ui.decideApproval(decision);
    const refused = decision === 'ALLOW' && epoch === 8;
    assert.deepEqual([c.requests.length, c.touches.length], refused ? [1, 0] : [2, 1]);
    assert.ok(!c.requests[0].body.claims && !('hubEpoch' in c.requests[0].body));
    if (refused) {
      assert.deepEqual(choices(c), ['decide']);
      await c.ui.decideApproval(decision);
    }
    const { claims } = c.last();
    assert.deepEqual([claims.decision, claims.hubEpoch, claims.reason], [decision, decision === 'ALLOW' ? epoch : undefined, 'fine']);
    assert.equal(c.id('approvalDialog').open, false);
  }

  // Without a passkey in this browser there is nothing to click any more.
  const c = await Console.paired();
  c.storage.clear();
  c.status.enrolled = false;
  await c.o.refreshOperator();
  await question(c);
  c.status.enrolled = true;
  await c.ui.decideApproval('ALLOW');
  assert.equal(c.requests.length, 1);
  assert.match(c.id('approvalErr').textContent, /passkey/);
  assert.deepEqual(choices(c), []);
});

await test('tasks name every field, with a value for an unchanged one', async () => {
  const c = await Console.paired();
  const { commitTasks, work } = c.ui.tasks, sent = [];
  c.answers.set('POST', r => { sent.push(r.route); return null; });
  const data = { tasks: [], taskHistoryId: 'h-1', taskRevision: 1, tasksState: 'ESTABLISHED' };
  const change = { expectedRevision: 5, taskHistoryId: 'h-1' };
  const run = async (path, body) => {
    Object.assign(work, { data, selected: 't-1', error: '' });
    await commitTasks(path, body);
    const { claims, payload } = c.last();
    assert.equal(sent.at(-1), '/api/channels/team/tasks' + path);
    delete claims.channel;
    return payload ? { ...claims, payload } : claims;
  };
  assert.deepEqual(await run('', { name: 'Build', kind: 'WORK', description: 'Do it', taskHistoryId: 'h-1' }), { action: 'task.create',
    name: 'Build', descriptionSha256: hex('Do it'), kind: 'WORK', subject: {}, assignee: '', requirements: {}, dependsOn: [], sourceEventSeq: 0,
    taskHistoryId: 'h-1', payload: { description: 'Do it' } });
  assert.deepEqual(await run('/t-1', { ...change, action: 'CANCEL', reason: 'old' }), { action: 'task.update', taskId: 't-1', expectedRevision: 5,
    taskHistoryId: 'h-1', assignee: null, requirements: null, reason: 'old', operation: 'CANCEL', name: '', descriptionSha256: '', kind: '', subject: {},
    dependsOn: null, sourceEventSeq: 0, selected: 't-1' });
  assert.deepEqual(await run('/t-1/transfer', { ...change, assignee: '', position: 'LAST', reason: 'busy' }), { action: 'task.transfer', taskId: 't-1',
    expectedRevision: 5, taskHistoryId: 'h-1', assignee: '', requirements: null, reason: 'busy', position: 'LAST' });
  assert.deepEqual(await run('/reorder', { taskHistoryId: 'h-1', assignee: 'codex', seen: ['a', 'b'], wanted: ['b', 'a'] }),
    { action: 'task.reorder', taskHistoryId: 'h-1', assignee: 'codex', seen: ['a', 'b'], wanted: ['b', 'a'] });
  assert.deepEqual(await run('/use-hub', change), { action: 'task.useHub', ...change, selected: 't-1' });
});

await test('the task dialog signs everything that it sends without a Creator key', async () => {
  const task = { taskId: 't-1', label: 'T-1', name: 'Build', description: 'Do it', kind: 'WORK', status: 'READY', revision: 5, assignee: 'codex',
    requirements: {}, dependsOn: [] };
  const write = fields => {
    for (const [name, value] of Object.entries({ name: 'Test', description: 'Check it', reason: 'busy', assignee: '', position: 'FIRST', os: 'Linux' }))
      if (fields[name]) fields[name].value = value;
  };
  for (const op of ['CREATE', 'EDIT', 'CANCEL', 'TRANSFER', 'USE_HUB_TASKS']) {
    const sent = [];
    for (const c of [new Console(), await Console.paired()]) {
      const { work, openTaskDialog, saveTaskDialog, taskSaveState } = c.ui.tasks, choice = op === 'USE_HUB_TASKS';
      await c.ui.loadChannels();
      await c.o.refreshOperator();
      const data = { tasks: [task], taskHistoryId: 'h-1', taskRevision: 9, tasksState: choice ? 'CONFLICT' : 'ESTABLISHED', readOnly: choice };
      Object.assign(work, { data, detail: task, selected: 't-1', error: '' });
      c.answers.set('POST /api/channels/team/tasks/preview', () => [200, data]);
      openTaskDialog(op, ['CREATE', 'USE_HUB_TASKS'].includes(op) ? null : task);
      write(work.draft.fields);
      // For a transfer: "Transfer anyway"
      c.id('taskAck').checked = true;
      taskSaveState();
      await c.until(() => !work.draft.disabled);
      await saveTaskDialog();
      sent.push(c.requests.at(-1));
    }
    const [plain, signed] = sent, claims = json(signed.body.claims);
    assert.equal(signed.route, plain.route);
    assert.equal(plain.body.taskHistoryId, 'h-1');
    for (const [field, value] of Object.entries(plain.body)) {
      // Each signed request has an ID of its own, and "selected" only chooses the details in the answer.
      if (field === 'requestId' || field === 'selected') continue;
      assert.deepEqual(field === 'description' ? signed.body.payload.description : claims[field === 'action' ? 'operation' : field], value, op + ' ' + field);
    }
  }
});

await test('a refused choice of the tasks of this Hub says why', async () => {
  const c = await Console.paired();
  const { work, openTaskDialog, saveTaskDialog } = c.ui.tasks;
  const data = { tasks: [], taskHistoryId: 'h-1', taskRevision: 9, tasksState: 'PENDING', readOnly: true };
  Object.assign(work, { data, selected: '', error: '' });
  c.answers.set('POST /api/channels/team/tasks/use-hub', () => [409, { ...data, code: 'task_conflict', error: 'Refused', reason: 'No majority' }]);
  openTaskDialog('USE_HUB_TASKS', null);
  await c.until(() => !work.draft.disabled);
  await saveTaskDialog();
  assert.deepEqual([c.id('taskDialog').open, c.id('taskConflict').textContent], [true, 'No majority']);
});

await test('a lost answer repeats the same request, a refusal does not', async () => {
  const c = await Console.paired();
  let lost = 2;
  c.answers.set('POST', () => { if (lost-- > 0) throw new TypeError('Failed to fetch'); });
  await c.finish(c.ui.makeCoord('codex'));
  assert.equal(c.requests.length, 3);
  assert.equal(new Set(c.requests.map(r => JSON.stringify(r.body))).size, 1);
  assert.equal(c.touches.length, 1);
  c.requests = [];
  c.answers.set('POST', () => { throw new TypeError('Failed to fetch'); });
  await c.finish(assert.rejects(c.o.mutate('POST', '/x', {}, 'setCoordinator', { channel: 'team', fields: { agentId: 'a', reason: '' } }), /Look whether/));
  assert.equal(c.requests.length, 3);
  c.requests = [];
  c.answers.set('POST', () => [409, { error: 'changed', code: 'conflict' }]);
  await assert.rejects(c.o.mutate('POST', '/x', {}, 'setCoordinator', { channel: 'team', fields: { agentId: 'a', reason: '' } }), /changed/);
  assert.equal(c.requests.length, 1);
});

await test('another name in the meantime signs again, with that name', async () => {
  const c = await Console.paired();
  c.answers.set('POST', r => json(r.body.claims).nameId === NAME_2 ? null : [409, { error: 'name', code: 'stale_name', nameId: NAME_2 }]);
  await c.ui.makeCoord('codex');
  assert.equal(c.requests.length, 2);
  c.last();
  assert.equal(c.nameId, NAME_2);
});

// ── Passkeys ──
await test('set up: the fingerprint comes before the question of the system, and blockers keep the key', async () => {
  const c = new Console();
  c.devices = [c.newKey({ isRoot: true, rootGeneration: 2, revokedMs: 9 })];
  await c.o.refreshOperator();
  c.o.openPasskeyDialog('enroll');
  assert.equal(c.id('passkeyDevice').value, 'Edge on Windows');
  c.refuse = true;
  await c.o.passkeyStep();
  assert.ok(c.id('passkeyErr').textContent);
  c.refuse = false;
  await c.o.passkeyStep();
  const key = { ...c.o.passkeyFlow().key };
  assert.equal(c.id('passkeyFingerprint').textContent.replaceAll(' ', ''), key.keyId.slice(0, 16));
  assert.equal(c.requests.length, 0);
  assert.deepEqual([...c.touches.at(-1).create.excludeCredentials], []);

  c.answers.set('POST /api/operator/enroll', () => [409, { error: 'Update these machines first.', code: 'older_machines', blockers: [
    { nodeId: 'pi', storageInstanceId: 's', serverVersion: '0.7.0', online: false, lastContactAt: null, remediation: 'Install 0.8.0 there.' }] }]);
  await c.o.passkeyStep();
  assert.match(c.id('passkeyBlockers').textContent, /pi.*0\.7\.0.*offline.*Install 0\.8\.0 there\./);
  c.answers.set('POST /api/operator/enroll', r => {
    c.devices = [...c.devices, { ...key, deviceId: json(r.body.claims).deviceId, deviceName: 'Edge on Windows', isRoot: true, rootGeneration: 3 }];
    Object.assign(c.status, { enrolled: true, rootKeySha256: key.keyId, rootFingerprint16: key.keyId.slice(0, 16), rootGeneration: 3 });
    return [200, { enrolled: true }];
  });
  await c.o.passkeyStep();
  c.key = key;
  const { claims, touch } = c.last();
  assert.match(claims.deviceId, /^browser-[0-9a-f-]{36}$/);
  delete claims.deviceId;
  assert.equal(touch, true);
  assert.deepEqual(claims, { action: 'enrollRoot', channel: '', deviceName: 'Edge on Windows', rootGeneration: 3, previousRootKeyId: '', key });
  assert.match(c.id('passkeyText').textContent, /second one on another computer/);
  assert.equal(c.touches.filter(t => t.create).length, 2);
  assert.equal(c.o.canSign(), true);
  assert.equal(c.id('operatorBanners').childNodes.length, 0);
  await c.o.passkeyStep();
  assert.equal(c.id('passkeyDialog').open, false);
});

await test('replacing the Creator key: one request with both signatures', async () => {
  const c = await Console.paired();
  c.o.openPasskeyDialog('reset');
  c.id('passkeyReason').value = ' new PC ';
  await c.o.passkeyStep();
  const key = { ...c.o.passkeyFlow().key };
  assert.deepEqual([...c.touches.at(-1).create.excludeCredentials], []);
  await c.o.passkeyStep();
  const { route, body } = c.requests.at(-1);
  assert.equal(route, '/api/operator/reset');
  assert.deepEqual(Object.keys(body), ['enrollRoot', 'resetOperator']);
  const [enroll, reset] = [json(body.enrollRoot.claims), json(body.resetOperator.claims)];
  assert.deepEqual([enroll.keyId, enroll.rootGeneration, enroll.previousRootKeyId, enroll.key], [key.keyId, 2, c.root.keyId, key]);
  assert.deepEqual([reset.keyId, reset.action, reset.generation, reset.nextRootKeyId, reset.reason], [c.key.keyId, 'resetOperator', 1, key.keyId, 'new PC']);
  assert.equal(body.resetOperator.proof.type, 'webauthn');
});

await test('pairing this browser: the request proves the key, and the page takes it when it is confirmed', async () => {
  const c = await Console.paired();
  c.storage.clear();
  c.open();
  await c.o.refreshOperator();
  c.o.openPasskeyDialog('pair');
  c.id('passkeyDevice').value = 'Laptop';
  await c.o.passkeyStep();
  assert.equal([...c.touches.at(-1).create.excludeCredentials].length, 2);
  await c.o.passkeyStep();
  const { route, body } = c.requests.at(-1), key = { ...c.o.passkeyFlow().key };
  assert.equal(route, '/api/operator/passkey/request');
  assert.deepEqual(Object.keys(body), ['requestId', 'deviceId', 'deviceName', 'key', 'possessionProof']);
  assert.deepEqual([body.deviceName, body.key, body.possessionProof.type], ['Laptop', key, 'webauthn']);
  assert.match(c.id('passkeyNote').textContent, /Waiting for the other console/);
  assert.equal(c.o.canSign(), false);
  c.devices = [...c.devices, { ...key, deviceId: body.deviceId, deviceName: 'Laptop' }];
  await c.until(() => c.o.passkeyFlow().step === 'DONE');
  assert.equal(c.o.canSign(), true);
});

await test('pairing this browser: a denied request ends the wait, a Hub that does not answer for a moment does not', async () => {
  const c = await Console.paired();
  c.storage.clear();
  c.open();
  await c.o.refreshOperator();
  let requestId;
  c.answers.set('POST /api/operator/passkey/request', r => { requestId = r.body.requestId; return null; });
  // What each look finds. Without an answer of the Hub nothing is known.
  const looks = ['no Hub', 'no Hub', 'no Hub', 'open', 'none', 'none', 'no Hub', 'open', 'none', 'none', 'other', 'end'];
  c.answers.set('GET /api/operator/status', () => {
    const look = looks.shift();
    if (look === 'no Hub') return [503, { error: 'no Hub' }];
    return [200, { ...c.status, pendingPasskeyRequest: look === 'open' ? { requestId } : look === 'other' ? { requestId: 'r-2' } : null }];
  });
  c.o.openPasskeyDialog('pair');
  await c.o.passkeyStep();
  await c.o.passkeyStep();
  await c.until(() => c.o.passkeyFlow().step === 'CHECK');
  assert.deepEqual(looks, ['end']);
  assert.match(c.id('passkeyErr').textContent, /denied/);
  assert.equal(c.id('passkeyNextBtn').disabled, false);
});

await test('Cancel during the question of the browser: nothing is sent', async () => {
  for (const mode of ['reset', 'pair']) {
    const c = await Console.paired();
    const { get } = c;
    c.get = options => {
      c.id('passkeyCancelBtn').click();
      return get.call(c, options);
    };
    c.o.openPasskeyDialog(mode);
    await c.o.passkeyStep();
    await c.o.passkeyStep();
    assert.equal(c.id('passkeyDialog').open, false);
    assert.equal(c.requests.length, 0);
  }
});

await test('a request of another browser: only a checked one can be confirmed, and polls do not move the focus', async () => {
  const c = await Console.paired();
  const { deviceId, key } = (({ keyId, keyType, level, publicKeySpki, credentialId, rpId }) => ({ deviceId: 'browser-9',
    key: { keyId, keyType, level, publicKeySpki, credentialId, rpId } }))(c.newKey());
  const request = { requestId: 'request-0123456789', deviceId, deviceName: 'Tab\u202elet', key };
  const A = c.page.TigerTeamOperatorAuth;
  const transcriptHex = await A.sha256Hex(A.passkeyRequestInput({ clusterId: CLUSTER, ...request }));
  const pending = { ...request, fingerprint16: key.keyId.slice(0, 16), remainingSeconds: 170, transcriptHex };
  c.status.pendingPasskeyRequest = pending;
  await c.o.refreshOperator();
  const banners = c.id('operatorBanners'), banner = banners.firstChild;
  assert.ok(!banner.textContent.includes('\u202e'));
  assert.ok(banner.textContent.replaceAll(' ', '').includes(pending.fingerprint16));
  assert.equal(banner.fire('keydown', { key: 'Enter' }).prevented, true);
  c.status.pendingPasskeyRequest = { ...pending, remainingSeconds: 160 };
  await c.o.refreshOperator();
  assert.equal(banners.firstChild, banner);

  await c.o.decideBrowser({ ...pending, transcriptHex: '0'.repeat(64) }, true);
  await c.o.decideBrowser({ ...pending, fingerprint16: '0'.repeat(16) }, true);
  assert.equal(c.requests.length, 0);
  assert.match(banners.textContent, /does not fit its fingerprint/);
  c.status.pendingPasskeyRequest = { ...pending, requestId: 'request-9876543210' };
  await c.o.refreshOperator();
  assert.doesNotMatch(banners.textContent, /does not fit/);
  c.status.pendingPasskeyRequest = pending;
  await c.o.refreshOperator();

  banners.button('They match').click();
  await c.until(() => c.requests.length === 1 && !c.o.op.deciding);
  assert.deepEqual(c.last(), { method: 'POST', route: '/api/operator/pair/confirm', touch: true, payload: undefined, claims: { action: 'pairDevice',
    channel: '', pairId: request.requestId, transcript: transcriptHex, deviceId, deviceName: request.deviceName, keys: [key] } });
  banners.button('Deny').click();
  await c.until(() => c.requests.length === 2);
  assert.equal(c.last().route, '/api/operator/pair/cancel');
  assert.deepEqual(c.last().claims, { action: 'pairCancel', channel: '', pairId: request.requestId });
});

await test('a passkey that is paired already can be chosen, after it has signed', async () => {
  const c = await Console.paired();
  c.storage.clear();
  c.open();
  await c.o.refreshOperator();
  c.o.openPasskeyDialog('use');
  c.id('passkeyChoice').value = c.key.keyId;
  c.refuse = true;
  await c.o.passkeyStep();
  assert.equal(c.o.canSign(), false);
  c.refuse = false;
  await c.o.passkeyStep();
  assert.equal(c.o.canSign(), true);
  await c.o.refreshOperator();
  assert.equal(c.o.op.key.keyId, c.key.keyId);
  assert.equal(c.shows('sessionBtn'), true);
  c.id('sessionBtn').click();
  assert.equal(c.shows('sessionBtn'), false);
  assert.equal(c.o.op.auth.sessionEndsAtMs(), null);
});

// ── Devices, name, phone ──
await test('devices: one row for a phone, no Revoke for the Creator key, and a touch', async () => {
  const c = await Console.paired();
  c.devices.push(...['APPROVE', 'SIGN'].map(level => c.newKey({ level, keyType: 'ios_se_p256', deviceId: 'phone', deviceName: 'iPhone' })),
    c.newKey({ deviceId: 'old', deviceName: 'Old PC', revokedMs: 7 }));
  await c.o.refreshOperator();
  c.o.openOperatorDialog();
  const list = c.id('deviceList');
  const cards = list.childNodes.filter(n => n.classList.contains('card'));
  assert.equal(cards.length, 3);
  assert.deepEqual(cards.map(card => Boolean(card.button('Revoke'))), [false, true, true]);
  assert.match(cards[0].textContent, /Mac.*Creator key/);
  assert.match(list.textContent, /Revoked \(1\).*Old PC/);
  cards.find(card => card.textContent.includes('iPhone')).button('Revoke').click();
  c.id('confirmDialogOkBtn').click();
  await c.until(() => c.requests.length === 1);
  assert.deepEqual(c.last(), { method: 'POST', route: '/api/operator/devices/revoke', touch: true, payload: undefined,
    claims: { action: 'revokeDevice', channel: '', deviceId: 'phone', reason: 'Revoked by operator via web console' } });
});

await test('the name: the next number, and who has it already', async () => {
  const c = await Console.paired();
  c.o.openOperatorDialog();
  assert.equal(c.id('operatorName').value, 'Marcus');
  c.id('operatorName').value = ' Marcus H ';
  c.id('operatorAlias').value = 'MH';
  c.answers.set('POST', () => [409, { error: 'In use.', code: 'name_taken', conflicts: [{ channel: 'team', agentId: 'mh', displayName: 'MH' }] }]);
  await c.o.saveOperatorName();
  assert.deepEqual(c.last(), { method: 'POST', route: '/api/operator/name', touch: true, payload: undefined,
    claims: { action: 'setOperatorName', channel: '', gen: 2, name: 'Marcus H', alias: 'mh' } });
  assert.match(c.id('operatorNameErr').textContent, /In use\. mh \(MH\) in #team/);
});

await test('an agent with the name of the operator is pointed out', async () => {
  const c = await Console.paired({ members: [{ agentId: 'claude', displayName: 'ＭARCUS\u200b', role: 'COLLABORATOR', presence: 'ONLINE' }] });
  await c.ui.runAgentsPollTick();
  await c.o.refreshOperator();
  assert.match(c.id('nameConflictBanner').textContent, /claude.*not you/);
});

await test('a phone: a session first, signed looks without a touch, and exactly the shown keys', async () => {
  const c = await Console.paired();
  c.o.startPhonePairing();
  const { actions, started } = c.pairing;
  assert.equal(started, 1);
  c.answers.set('POST /api/operator/pair/start', () => [200, { pairId: 'p-1' }]);
  assert.equal((await actions.startPairing()).pairId, 'p-1');
  assert.deepEqual([c.last().claims, c.touches.length], [{ action: 'pairStart', channel: '' }, 2]);
  let headers;
  c.answers.set('GET /api/operator/pair/p-1', r => { headers = r.headers; return [200, { state: 'WAITING' }]; });
  assert.equal((await actions.getStatus('p-1')).state, 'WAITING');
  const claims = json(headers['X-TigerTeam-Operator-Claims']);
  assert.deepEqual([claims.action, claims.method, claims.path], ['read', 'GET', '/api/operator/pair/p-1']);
  assert.equal(json(headers['X-TigerTeam-Operator-Proof']).type, 'session');
  assert.equal(c.touches.length, 2);
  const phone = c.newKey({ keyType: 'ios_se_p256', credentialId: null, rpId: null });
  await actions.confirmPairing('p-1', { transcript: 'ab', deviceId: 'phone', deviceName: 'iPhone', keys: [phone], other: 1 });
  const { keyId, keyType, level, publicKeySpki, credentialId, rpId } = phone;
  assert.deepEqual(c.last().claims, { action: 'pairDevice', channel: '', pairId: 'p-1', transcript: 'ab', deviceId: 'phone', deviceName: 'iPhone',
    keys: [{ keyId, keyType, level, publicKeySpki, credentialId, rpId }] });
  await actions.cancelPairing('p-1');
  assert.equal(c.last().claims.action, 'pairCancel');
  c.o.openOperatorDialog();
  c.id('operatorCloseBtn').click();
  assert.ok(c.pairing.closed > 0);
});

// ── Badges ──
await test('badges: only what the server has checked, and only for the operator', async () => {
  const c = await Console.paired();
  const mark = (details, more = {}) => {
    const badge = c.o.operatorMark(message(1, { actorId: 'operator', createdAt: '2026-12-31T13:00:00Z', ...more }, details));
    return badge && badge.className.replace('badge ', '');
  };
  const signed = { operatorVerified: true, operatorVerification: 'verified', operatorLevel: 'APPROVE', operatorAuthMethod: 'passkey', operatorName: 'Marcus' };
  assert.equal(mark(signed), 'CREATOR');
  assert.equal(mark({ ...signed, operatorAuthMethod: 'ios' }), 'CREATOR');
  assert.equal(mark({ ...signed, operatorLevel: 'SIGN', operatorAuthMethod: 'session' }), 'CREATOR-SESSION');
  assert.equal(mark({ ...signed, operatorAuthMethod: 'session' }), 'CREATOR-SESSION');
  assert.equal(mark({ ...signed, operatorVerified: 'true' }), 'OPERATOR');
  assert.equal(mark(signed, { actorId: 'claude' }), null);
  assert.equal(mark(signed, { housekeeping: true }), 'OPERATOR');
  for (const reason of ['unknown_key', 'untrusted_key', 'revoked_key', 'insufficient_level', 'bad_signature', 'content_mismatch'])
    assert.equal(mark({ operatorVerified: false, operatorVerification: reason }), 'NOT-VERIFIED');
  for (const reason of ['unsigned', 'carried']) assert.equal(mark({ operatorVerified: false, operatorVerification: reason }), 'OPERATOR');
  assert.equal(mark({}), 'OPERATOR');
  const card = c.o.renderMessageCard(message(5, { actorId: 'operator' }, { ...signed, operatorDevice: 'iPhone' }), {});
  assert.match(card.textContent, /Marcusoperator✓ CREATOR · TOUCHiPhone/);
  const agent = c.o.renderMessageCard(message(6, {}, { ...signed, operatorDevice: 'iPhone' }), {});
  assert.doesNotMatch(agent.textContent, /CREATOR|Marcus|iPhone/);
});

// ── Notifications ──
await test('notifications: asked for once, shown once for all tabs, and counted while nobody looks', async () => {
  const c = await Console.paired();
  const { Notification } = c;
  c.o.notifyAbout(message(101, { mentions: ['operator'] }));
  await c.o.notify.queue;
  assert.deepEqual([Notification.asked, c.shown.length], [0, 0]);
  c.o.openOperatorDialog();
  c.id('notifyMessages').value = 'addressed';
  c.id('notifyApprovals').checked = true;
  await c.o.saveNotifySettings();
  await c.o.notify.queue;
  assert.equal(Notification.asked, 1);
  c.document.hidden = true;
  c.o.notifyAbout(message(102));
  c.o.notifyAbout(message(103, { mentions: ['operator'] }));
  c.o.notifyAbout(message(103, { mentions: ['operator'] }));
  await c.o.notify.queue;
  assert.deepEqual(c.shown.map(n => [n.title, n.body]), [['claude in #team', 'text 103']]);
  assert.match(c.document.title, /^\(1\) TigerTeam/);
  // What came while the connection was down
  c.events = [message(103, { mentions: ['operator'] }), message(104, {}, { kind: 'PERMISSION_REQUEST' }), message(105, { actorId: 'operator' })];
  c.o.catchUpNotifications();
  await c.o.notify.queue;
  assert.deepEqual(c.shown.slice(1).map(n => [n.title, n.body]), [['TigerTeam', 'An approval is waiting']]);
  c.document.hidden = false;
  c.o.clearUnread();
  assert.match(c.document.title, /^TigerTeam/);
  c.shown[0].onclick();
  await c.until(() => c.ui.getState().openThreadSeq === 103);
});

await test('notifications: a slow look for the sender does not lose the message', async () => {
  const c = await Console.paired();
  c.Notification.permission = 'granted';
  c.id('notifyMessages').value = 'addressed';
  c.id('notifyReplies').checked = true;
  await c.o.saveNotifySettings();
  c.events = [message(90, { actorId: 'operator' }), message(91)];
  c.o.notifyAbout(message(101, {}, { threadSeq: 90 }));
  c.o.notifyAbout(message(102, {}, { threadSeq: 91 }));
  c.o.notifyAbout(message(103, { mentions: ['operator'] }));
  await c.o.notify.queue;
  assert.deepEqual(c.shown.map(n => n.body), ['text 101', 'text 103']);
  assert.match(c.document.title, /^TigerTeam/);
});

await test('notifications: a click on one from another channel goes there', async () => {
  const c = await Console.paired({ channels: [{ name: 'team', lastEventSeq: 100 }, { name: 'other', lastEventSeq: 90 }] });
  c.Notification.permission = 'granted';
  c.id('notifyMessages').value = 'all';
  await c.o.saveNotifySettings();
  await c.o.notify.queue;
  c.o.notifyAbout(message(110, { channel: 'other' }));
  await c.o.notify.queue;
  assert.equal(c.shown.length, 1);
  c.shown[0].onclick();
  await c.until(() => c.ui.getState().currentChannel === 'other');
});

console.log(checks + ' checks passed');
