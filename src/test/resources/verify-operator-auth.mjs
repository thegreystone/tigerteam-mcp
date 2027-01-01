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
import v8 from 'node:v8';
import vm from 'node:vm';

const dir = path.dirname(fileURLToPath(import.meta.url));
const source = fs.readFileSync(path.resolve(dir, '../../main/resources/operator-auth.js'), 'utf8');
assert.ok(!/<\/script/i.test(source));
// The only places where the key of a session could get to the disk or to another page.
assert.ok(!/indexedDB|localStorage|sessionStorage|document\.cookie|BroadcastChannel|postMessage\(/.test(source));
// Older browsers and Node 18 do not have it, so no version of Node may pass with it.
delete String.prototype.isWellFormed;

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
const NOW = 1798677727000;
const HOUR = 3_600_000;
const NAME_1 = '1'.repeat(64);
const NAME_2 = '2'.repeat(64);
const sha = data => crypto.createHash('sha256').update(data).digest();
const un64 = text => Buffer.from(text, 'base64url');
const json = text => JSON.parse(un64(text));
const settle = () => new Promise(resolve => setImmediate(resolve));

/** A browser with passkeys that need no person, and a clock that the test moves. */
class Browser {
  now = NOW;
  timers = new Map();
  passkeys = new Map();
  created = [];
  asked = [];
  generated = [];
  open = 0;
  alg = -7;
  constructor() {
    const browser = this;
    const credentials = {
      create: options => this.touch(options, () => this.create(options.publicKey)),
      get: options => this.touch(options, () => this.get(options.publicKey))
    };
    const clock = { now: () => this.now };
    const subtle = new Proxy(crypto.webcrypto.subtle, { get: (target, name) => async (...args) => {
      const result = await target[name](...args);
      if (name === 'generateKey') browser.generated.push({ args, pair: result });
      return result;
    } });
    const web = { subtle, randomUUID: () => crypto.randomUUID(),
      getRandomValues: array => crypto.webcrypto.getRandomValues(array) };
    const page = {};
    new Function('globalThis', 'navigator', 'crypto', 'Date', 'setTimeout', 'clearTimeout', source)(page, { credentials },
      web, clock, (run, ms) => { this.timers.set(++this.ids, { run, at: this.now + ms }); return this.ids; },
      id => this.timers.delete(id));
    this.A = page.TigerTeamOperatorAuth;
  }
  ids = 0;
  async touch(options, answer) {
    assert.equal(this.open++, 0, 'one question at a time');
    try {
      await settle();
      if (this.wait) await this.wait;
      if (this.refuse) throw Object.assign(new Error('cancelled'), { name: 'NotAllowedError' });
      return answer();
    } finally {
      this.open--;
    }
  }
  create(options) {
    this.created.push(options);
    const pair = this.alg === -257 ? crypto.generateKeyPairSync('rsa', { modulusLength: 2048 })
      : crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' });
    const id = crypto.randomBytes(20);
    this.passkeys.set(id.toString('hex'), pair);
    const spki = pair.publicKey.export({ type: 'spki', format: 'der' });
    return { rawId: new Uint8Array(id).buffer, response: {
      getPublicKey: () => this.noKey ? null : new Uint8Array(spki).buffer, getPublicKeyAlgorithm: () => this.alg } };
  }
  get(options) {
    this.asked.push(options);
    const pair = this.passkeys.get(Buffer.from(options.allowCredentials[0].id).toString('hex'));
    const clientDataJSON = Buffer.from(JSON.stringify({ type: 'webauthn.get',
      challenge: Buffer.from(options.challenge).toString('base64url'), origin: 'http://localhost:8089',
      crossOrigin: false }));
    const authenticatorData = Buffer.concat([sha('localhost'), Buffer.from([5, 0, 0, 0, 1])]);
    const signature = crypto.sign('sha256', Buffer.concat([authenticatorData, sha(clientDataJSON)]), pair.privateKey);
    return { response: { clientDataJSON, authenticatorData, signature: this.change?.(signature) ?? signature } };
  }
  async pass(ms) {
    const end = this.now + ms;
    for (;;) {
      const [id, next] = [...this.timers].filter(([, t]) => t.at <= end).sort((a, b) => a[1].at - b[1].at)[0] ?? [];
      if (!next) break;
      this.now = Math.max(this.now, next.at);
      this.timers.delete(id);
      next.run();
    }
    this.now = end;
  }
}

// ── What the server checks ──
const publicKey = spki => crypto.createPublicKey({ key: un64(spki), type: 'spki', format: 'der' });
const input = (label, bytes) => Buffer.concat([label, bytes].flatMap(part => {
  const length = Buffer.alloc(4);
  length.writeUInt32BE(Buffer.byteLength(part));
  return [length, Buffer.from(part)];
}));
function checkPasskey(proof, key, signed) {
  assert.deepEqual(Object.keys(proof), ['v', 'type', 'authenticatorData', 'clientDataJSON', 'sig']);
  assert.deepEqual([proof.v, proof.type], [1, 'webauthn']);
  assert.equal(json(proof.clientDataJSON).challenge, sha(signed).toString('base64url'));
  assert.ok(crypto.verify('sha256', Buffer.concat([un64(proof.authenticatorData), sha(un64(proof.clientDataJSON))]),
    publicKey(key.publicKeySpki), un64(proof.sig)));
}
/** Returns the claims, and with a session also its certificate. */
function check({ claims, proof }, key) {
  const signed = input('tigerteam-operator-claims-v1', un64(claims));
  assert.equal(json(claims).keyId, key.keyId);
  if (proof.type === 'webauthn') {
    checkPasskey(proof, key, signed);
    return { claims: json(claims) };
  }
  assert.deepEqual([proof.v, proof.type, proof.sessionCertProofType, proof.sigFormat], [1, 'session', 'webauthn', 'p1363']);
  const cert = json(proof.sessionCert);
  checkPasskey(proof.sessionCertProof, key, input('tigerteam-session-cert-v1', un64(proof.sessionCert)));
  assert.deepEqual([cert.v, cert.clusterId, cert.parentKeyId, cert.level], [1, CLUSTER, key.keyId, 'SIGN']);
  assert.equal(cert.sessionKeyId, sha(un64(cert.sessionPublicKeySpki)).toString('hex'));
  assert.equal(un64(proof.sig).length, 64);
  assert.ok(crypto.verify('sha256', signed, { key: publicKey(cert.sessionPublicKeySpki), dsaEncoding: 'ieee-p1363' },
    un64(proof.sig)));
  return { claims: json(claims), cert };
}

async function setup(change = {}) {
  const browser = Object.assign(new Browser(), change);
  const key = await browser.A.createPasskey();
  const auth = browser.A.create({ clusterId: CLUSTER, key, nameId: NAME_1 });
  return { browser, key, auth, A: browser.A };
}
const MESSAGE = { channel: 'team', fields: { kind: 'DIRECTIVE', subject: '', replyToSeq: 0, broadcast: false, mentions: [] },
  payload: { body: 'Hello team' } };
const code = (promise, expected) => assert.rejects(promise, e => e.code === expected || assert.fail(`${e.code}: ${e.message}`));
const refusal = more => Object.assign(new Error('refused'), more);

// ── The values that Java, JavaScript and Swift share ──
const { A } = new Browser();
await test('shared values', async () => {
  const claims = '{"v":1,"clusterId":"' + CLUSTER + '","keyId":"' + NAME_1 + '","requestId":"req-test-1","ts":1798677727000,'
    + '"nameId":"","action":"postMessage","channel":"team","kind":"DIRECTIVE","subject":"","bodySha256":'
    + '"e9c4c5b53d6a5f7fa18a788bd91be90701eb02e2ca234b9696c598c3310b7612","replyToSeq":0,"broadcast":false,"mentions":[]}';
  assert.equal(await A.sha256Hex('Hello team'), 'e9c4c5b53d6a5f7fa18a788bd91be90701eb02e2ca234b9696c598c3310b7612');
  assert.equal(await A.sha256Hex(claims), '0d784dc088964983f4d964b70c0d69e1014f27c51cad8fb95971992227273f71');
  assert.equal(await A.sha256Hex(A.claimsInput(claims)), 'b54482e13f54a8a725b2bcf82f84c8ca21740da55793bb994a8b6b93c05b2ffe');
  assert.equal(await A.webauthnChallenge(A.claimsInput(claims)), 'tUSC4T9UqKclsrz4L4TIyiF0DaVXk7uZSotrk8BbL_4');
  const cert = '{"v":1,"clusterId":"' + CLUSTER + '","parentKeyId":"' + NAME_1 + '","sessionKeyId":"' + NAME_2
    + '","sessionPublicKeySpki":"TEST","level":"SIGN","issuedAtMs":1798677727000,"expiresAtMs":1798706527000}';
  assert.equal(await A.sha256Hex(A.sessionCertInput(cert)), '32f56186a1e87e25c63895074c2b312f659a3f2e039dd1e41322c7f4ab4b5b51');
  assert.equal(await A.webauthnChallenge(A.sessionCertInput(cert)), 'MvVhhqHofiXGOJUHTCsxL2WaPy4DndHkEyLH9KtLW1E');
});
await test('enc', () => {
  assert.deepEqual([...A.enc('a', '', new Uint8Array([0xc3]), 'é')],
    [0, 0, 0, 1, 97, 0, 0, 0, 0, 0, 0, 0, 1, 0xc3, 0, 0, 0, 2, 0xc3, 0xa9]);
  assert.equal(A.enc('x'.repeat(70_000)).length, 70_004);
  assert.deepEqual([...A.enc('x'.repeat(70_000)).slice(0, 4)], [0, 1, 0x11, 0x70]);
});
await test('base64url', () => {
  for (let n = 0; n < 70; n++) {
    const bytes = crypto.randomBytes(n);
    assert.equal(A.b64u(bytes), bytes.toString('base64url'));
    assert.deepEqual(Buffer.from(A.b64uDecode(A.b64u(bytes))), bytes);
  }
  assert.equal(A.b64u(new Uint8Array([0xfb, 0xff, 0xfe])), '-__-');
});
await test('passkey request', async () => {
  const request = { clusterId: 'c', requestId: 'r', deviceId: 'd', deviceName: 'n',
    key: { keyId: 'k', publicKeySpki: 's', credentialId: 'i' } };
  assert.deepEqual(A.passkeyRequestInput(request),
    A.enc('tigerteam-passkey-request-v1', 'c', 'r', 'd', 'n', 'k', 's', 'i'));
});

// ── Signatures in DER ──
const der = (r, s) => Uint8Array.from([0x30, r.length + s.length + 4, 2, r.length, ...r, 2, s.length, ...s]);
await test('DER', () => {
  const good = der([1, 2], [0, 0x80]);
  assert.deepEqual(A.strictDer(good), good);
  assert.deepEqual(A.strictDer(der([0, 0, 1, 2], [0, 0, 0x80])), good);
  assert.deepEqual(A.strictDer(der([1, 2], [0x80])), good);
  assert.deepEqual(A.strictDer(der([0, 0], [1])), der([0], [1]));
  assert.deepEqual(A.strictDer(Uint8Array.from([0x30, 0x81, 8, ...good.slice(2)])), good);
  const full = Array(32).fill(0xff);
  assert.deepEqual(A.strictDer(der(full, full)), der([0, ...full], [0, ...full]));
  for (const bad of [[], [0x30], [0x31, ...good.slice(1)], [...good, 0], good.slice(0, -1), [0x30, 8, 3, ...good.slice(3)],
    der([], [1]), der([1, ...full], [1]), [0x30, 3, 2, 1, 1], [0x30, 0x82, 0, 8, ...good.slice(2)],
    [0x30, 9, ...good.slice(2), 0], [0x30, 7, ...good.slice(2)]])
    assert.throws(() => A.strictDer(Uint8Array.from(bad)), { code: 'bad_signature' });
});

// ── Passkey ──
await test('create a passkey', async () => {
  const { browser, key } = await setup();
  const { rp, user, challenge, pubKeyCredParams, authenticatorSelection, ...more } = browser.created[0];
  assert.deepEqual(rp, { id: 'localhost', name: 'TigerTeam MCP' });
  assert.deepEqual([user.name, user.displayName, user.id.length, challenge.length], ['operator', 'TigerTeam Operator', 32, 32]);
  assert.notDeepEqual(user.id, challenge);
  assert.deepEqual(pubKeyCredParams, [{ type: 'public-key', alg: -7 }, { type: 'public-key', alg: -257 }]);
  assert.deepEqual(authenticatorSelection, { userVerification: 'required', residentKey: 'preferred' });
  assert.deepEqual([more.attestation, more.excludeCredentials], ['none', []]);
  assert.deepEqual(Object.keys(key), ['keyId', 'keyType', 'level', 'publicKeySpki', 'credentialId', 'rpId']);
  assert.deepEqual([key.keyType, key.level, key.rpId], ['webauthn_es256', 'APPROVE', 'localhost']);
  assert.equal(key.keyId, sha(un64(key.publicKeySpki)).toString('hex'));
  assert.ok(browser.passkeys.has(un64(key.credentialId).toString('hex')));
  assert.equal(browser.A.fingerprint(key), key.keyId.slice(0, 16));

  await browser.A.createPasskey({ name: 'Ada', known: [key.credentialId] });
  assert.deepEqual([browser.created[1].user.name, browser.created[1].user.displayName], ['Ada', 'Ada']);
  assert.equal(browser.A.b64u(browser.created[1].excludeCredentials[0].id), key.credentialId);
  assert.notDeepEqual(browser.created[1].user.id, user.id);
});
await test('a passkey that the server would refuse', async () => {
  for (const change of [{ alg: -8 }, { noKey: true }]) {
    const browser = Object.assign(new Browser(), change);
    await code(browser.A.createPasskey(), 'bad_key');
  }
});
await test('sign with a passkey', async () => {
  for (const alg of [-7, -257]) {
    const { browser, key, A } = await setup({ alg });
    assert.equal(key.keyType, alg === -7 ? 'webauthn_es256' : 'webauthn_rs256');
    checkPasskey(await A.signWithPasskey(key, A.enc('x')), key, input('x', '').subarray(0, 5));
    const { rpId, userVerification, allowCredentials } = browser.asked[0];
    assert.deepEqual([rpId, userVerification, allowCredentials.length], ['localhost', 'required', 1]);
  }
});
await test('the zeros of an authenticator are removed, but not from RSA', async () => {
  const pad = sig => Buffer.from([0x30, sig[1] + 1, 2, sig[3] + 1, 0, ...sig.subarray(4)]);
  const { browser, key, A } = await setup({ change: pad });
  checkPasskey(await A.signWithPasskey(key, A.enc('x')), key, A.enc('x'));
  let raw;
  const rsa = await setup({ alg: -257, change: sig => { raw = sig; return sig; } });
  assert.equal((await rsa.A.signWithPasskey(rsa.key, A.enc('x'))).sig, raw.toString('base64url'));
});
await test('a touch that was cancelled', async () => {
  const { browser, auth } = await setup();
  browser.refuse = true;
  await code(auth.sign('pairStart'), 'touch_failed');
  await code(auth.sign('postMessage', MESSAGE), 'touch_failed');
  await code(browser.A.createPasskey(), 'touch_failed');
  browser.refuse = false;
  await auth.sign('postMessage', MESSAGE);
});

// ── Levels ──
await test('levels', () => {
  const sign = ['read', 'postMessage', 'writeDocument', 'createChannel', 'forceReleaseLock', 'task.create', 'task.update',
    'task.transfer', 'task.reorder', 'task.useHub', 'pairCancel', 'retryCarryOver'];
  const approve = ['setApprovalPolicy', 'setCoordinator', 'removeMember', 'resetSession', 'releaseName', 'forgetMachine',
    'enrollRoot', 'pairStart', 'pairDevice', 'revokeDevice', 'setOperatorName', 'resetOperator'];
  for (const action of sign) assert.equal(A.levelOf(action), 'SIGN', action);
  for (const action of approve) assert.equal(A.levelOf(action), 'APPROVE', action);
  assert.equal(A.levelOf('resolveApproval', { decision: 'DENY' }), 'SIGN');
  assert.equal(A.levelOf('resolveApproval', { decision: 'ALLOW' }), 'APPROVE');
  for (const decision of [undefined, 'allow', 'deny', ''])
    assert.throws(() => A.levelOf('resolveApproval', { decision }), TypeError);
  for (const action of ['task.delete', 'toString', '', undefined]) assert.throws(() => A.levelOf(action), TypeError);
});
await test('APPROVE always needs a touch', async () => {
  const { browser, auth, key } = await setup();
  await auth.openSession();
  for (let n = 2; n < 4; n++) {
    const request = await auth.sign('setCoordinator', { channel: 'team', fields: { agentId: 'gemini', reason: '' } });
    assert.equal(request.proof.type, 'webauthn');
    assert.ok(!('payload' in request));
    const { claims } = check(request, key);
    assert.deepEqual([claims.channel, claims.agentId, claims.reason], ['team', 'gemini', '']);
    assert.equal(browser.asked.length, n);
  }
  await code(auth.sign('pairStart', { touch: false }), 'session_needed');
  assert.equal(browser.asked.length, 3);
});

// ── Session ──
await test('one touch for many messages', async () => {
  const { browser, auth, key } = await setup();
  const first = await auth.sign('postMessage', MESSAGE);
  const { claims, cert } = check(first, key);
  assert.deepEqual(first.payload, { body: 'Hello team' });
  assert.deepEqual(Object.keys(claims).slice(0, 8),
    ['v', 'clusterId', 'keyId', 'requestId', 'ts', 'nameId', 'action', 'channel']);
  assert.deepEqual([claims.v, claims.clusterId, claims.ts, claims.nameId, claims.action, claims.channel],
    [1, CLUSTER, NOW, NAME_1, 'postMessage', 'team']);
  assert.equal(claims.bodySha256, sha('Hello team').toString('hex'));
  assert.ok(claims.requestId.length >= 16 && claims.requestId.length <= 64);
  assert.deepEqual([cert.issuedAtMs, cert.expiresAtMs], [NOW, NOW + 8 * HOUR]);
  const second = check(await auth.sign('postMessage', MESSAGE), key);
  assert.equal(second.cert.sessionKeyId, cert.sessionKeyId);
  assert.notEqual(second.claims.requestId, claims.requestId);
  assert.equal(browser.asked.length, 1);
});
await test('the key of a session cannot leave the page', async () => {
  const { browser, auth } = await setup();
  await auth.openSession();
  const [{ args, pair }] = browser.generated;
  assert.deepEqual(args, [{ name: 'ECDSA', namedCurve: 'P-256' }, false, ['sign', 'verify']]);
  assert.equal(pair.privateKey.extractable, false);
  for (const value of Object.values(auth)) assert.equal(typeof value, 'function');
});
await test('nothing keeps the key after the session', async () => {
  v8.setFlagsFromString('--expose_gc');
  const collect = vm.runInNewContext('gc');
  const gone = async key => {
    for (let n = 0; n < 20 && key.deref(); n++) {
      await settle();
      collect();
    }
    return !key.deref();
  };
  for (const end of [auth => auth.endSession(), auth => auth.close(), (auth, browser) => browser.pass(HOUR / 2)]) {
    const { browser, auth } = await setup();
    await auth.sign('postMessage', MESSAGE);
    const key = new WeakRef(browser.generated.pop().pair.privateKey);
    assert.ok(!await gone(key), 'the session needs its key');
    await end(auth, browser);
    assert.ok(await gone(key));
    assert.equal(auth.sessionEndsAtMs(), null);
  }
});
await test('requests at the same time share one touch', async () => {
  const { browser, auth, key } = await setup();
  const all = await Promise.all([auth.openSession(), auth.sign('postMessage', MESSAGE), auth.sign('postMessage', MESSAGE)]);
  assert.equal(browser.asked.length, 1);
  assert.equal(check(all[1], key).cert.sessionKeyId, check(all[2], key).cert.sessionKeyId);
});
await test('touches wait for each other', async () => {
  const { browser, auth } = await setup();
  await Promise.all([auth.sign('pairStart'), auth.sign('postMessage', MESSAGE), auth.sign('pairStart')]);
  assert.equal(browser.asked.length, 3);
});
await test('the time of the request is the time of its touch', async () => {
  const { browser, auth, key } = await setup();
  let go;
  browser.wait = new Promise(resolve => { go = resolve; });
  const first = auth.sign('pairStart');
  const second = auth.sign('pairStart');
  await settle();
  browser.now += 100_000;
  go();
  assert.equal(check(await first, key).claims.ts, NOW);
  assert.equal(check(await second, key).claims.ts, NOW + 100_000);
});
await test('30 minutes without activity', async () => {
  const { browser, auth } = await setup();
  await auth.openSession();
  assert.equal(auth.sessionEndsAtMs(), NOW + HOUR / 2);
  assert.equal(browser.timers.size, 1, 'the key is dropped without another call');
  await browser.pass(HOUR / 2 - 1);
  await auth.sign('postMessage', { ...MESSAGE, touch: false });
  await browser.pass(HOUR / 2 - 1);
  auth.active();
  await browser.pass(HOUR / 2 - 1);
  assert.notEqual(auth.sessionEndsAtMs(), null);
  await browser.pass(1);
  assert.equal(auth.sessionEndsAtMs(), null);
  assert.equal(browser.timers.size, 0);
  auth.active();
  assert.equal(auth.sessionEndsAtMs(), null);
  await code(auth.sign('postMessage', { ...MESSAGE, touch: false }), 'session_needed');
  assert.equal(browser.asked.length, 1);
  await auth.sign('postMessage', MESSAGE);
  assert.equal(browser.asked.length, 2);
});
await test('a timer that comes late', async () => {
  const { browser, auth } = await setup();
  await auth.openSession();
  browser.now += HOUR / 2;
  auth.active();
  await code(auth.sign('postMessage', { ...MESSAGE, touch: false }), 'session_needed');
});
await test('8 hours', async () => {
  const { browser, auth } = await setup();
  await auth.openSession();
  while (browser.now < NOW + 7.9 * HOUR) {
    await browser.pass(HOUR / 4);
    auth.active();
  }
  assert.equal(auth.sessionEndsAtMs(), null, 'ends a minute early');
  const { auth: other, browser: b } = await setup();
  await other.openSession();
  while (b.now < NOW + 7.75 * HOUR) {
    await b.pass(HOUR / 4);
    other.active();
  }
  assert.equal(other.sessionEndsAtMs(), NOW + 8 * HOUR - 60_000);
});
await test('reading is no activity', async () => {
  const { browser, auth, key } = await setup();
  await code(auth.sign('read', { fields: { method: 'GET', path: '/a?b' }, touch: false }), 'session_needed');
  await auth.openSession();
  await browser.pass(HOUR / 4);
  const { claims } = check(await auth.sign('read', { fields: { method: 'GET', path: '/a?b' }, touch: false }), key);
  assert.deepEqual(Object.keys(claims), ['v', 'clusterId', 'keyId', 'ts', 'nonce', 'action', 'method', 'path']);
  assert.equal(un64(claims.nonce).length, 16);
  assert.equal(auth.sessionEndsAtMs(), NOW + HOUR / 2);
});
await test('close', async () => {
  const { browser, auth } = await setup();
  let go;
  browser.wait = new Promise(resolve => { go = resolve; });
  const opening = auth.openSession();
  while (!browser.open) await settle();
  auth.close();
  go();
  await code(opening, 'closed');
  assert.equal(auth.sessionEndsAtMs(), null);
  assert.equal(browser.timers.size, 0);
  await code(auth.sign('pairStart'), 'closed');
  const { auth: other, browser: b } = await setup();
  await other.openSession();
  other.close();
  assert.equal(other.sessionEndsAtMs(), null);
  assert.equal(b.timers.size, 0);
});

// ── What cannot be signed exactly ──
await test('values that JSON would change', async () => {
  const { browser, auth } = await setup();
  for (const bad of [undefined, NaN, Infinity, 1.5, 2 ** 53, '\ud83d', () => {}, ['ok', undefined], { x: '\udc00' }])
    await assert.rejects(auth.sign('pairStart', { fields: { pairId: bad } }), TypeError);
  for (const name of ['v', 'clusterId', 'keyId', 'requestId', 'ts', 'nameId', 'action', 'channel'])
    await assert.rejects(auth.sign('pairStart', { fields: { [name]: 'x' } }), TypeError);
  await assert.rejects(auth.sign('read', { fields: { channel: 'x' } }), TypeError);
  for (const payload of [{ body: '\ud83d' }, { body: 5 }, { other: 'x' }])
    await assert.rejects(auth.sign('postMessage', { ...MESSAGE, payload }), TypeError);
  await assert.rejects(auth.sign('postMessage', { ...MESSAGE, fields: { bodySha256: 'x' } }), TypeError);
  await code(auth.sign('postMessage', { ...MESSAGE, fields: { subject: 'x'.repeat(16_384) } }), 'too_large');
  assert.equal(browser.asked.length, 0, 'no touch for a request that is wrong');
});
await test('half a character', async () => {
  const { browser, auth, key } = await setup();
  const message = text => auth.sign('postMessage', { ...MESSAGE, payload: { body: text } });
  const subject = text => auth.sign('postMessage', { ...MESSAGE, fields: { ...MESSAGE.fields, subject: text } });
  for (const bad of ['\ud83d', '\udc2f', '\ud800', '\udbff', '\udc00', '\udfff', 'a\ud83d', '\ud83da', 'a\udc2f', '\udc2fa',
    '\udc2f\ud83d', '\ud83d\ud83d\udc2f', '\ud83d\udc2f\udc2f', '\ud83d\n\udc2f']) {
    await assert.rejects(message(bad), TypeError, JSON.stringify(bad));
    await assert.rejects(subject(bad), TypeError, JSON.stringify(bad));
  }
  assert.equal(browser.asked.length, 0, 'no touch for a request that is wrong');
  for (const good of ['', '\ud83d\udc2f', 'a\ud83d\udc2fb', '\ud83d\udc2f\ud83d\udc2f', '\ud800\udc00', '\udbff\udfff',
    '\ud7ff\ue000']) {
    assert.equal(check(await message(good), key).claims.bodySha256, sha(good).toString('hex'));
    assert.equal(check(await subject(good), key).claims.subject, good);
  }
});
await test('long texts', async () => {
  const { auth, key } = await setup();
  for (const [name, hash] of Object.entries({ body: 'bodySha256', content: 'contentSha256',
    initialPlan: 'initialPlanSha256', description: 'descriptionSha256' })) {
    const { claims } = check(await auth.sign('task.create', { payload: { [name]: 'é 👩‍💻\n' } }), key);
    assert.equal(claims[hash], sha('é 👩‍💻\n').toString('hex'));
  }
  const { claims } = check(await auth.sign('writeDocument', { fields: { expectedVersion: null } }), key);
  assert.equal(claims.expectedVersion, null);
});

// ── Signing again ──
async function attempts(auth, key, action, options, answers) {
  const sent = [];
  const send = async request => {
    sent.push(check(request, key));
    const answer = answers.shift();
    if (answer instanceof Error) throw answer;
    return answer;
  };
  try {
    return { sent, result: await auth.signAction(action, options, send) };
  } catch (error) {
    return { sent, error };
  }
}
await test('a request that works', async () => {
  const { auth, key } = await setup();
  const { sent, result } = await attempts(auth, key, 'postMessage', MESSAGE, ['done']);
  assert.deepEqual([sent.length, result], [1, 'done']);
});
await test('session_expired', async () => {
  const { browser, auth, key } = await setup();
  const expired = refusal({ status: 401, code: 'session_expired' });
  const { sent, result } = await attempts(auth, key, 'postMessage', MESSAGE, [expired, 'done']);
  assert.equal(result, 'done');
  assert.notEqual(sent[0].cert.sessionKeyId, sent[1].cert.sessionKeyId);
  assert.notEqual(sent[0].claims.requestId, sent[1].claims.requestId);
  assert.equal(browser.asked.length, 2);
  const again = await attempts(auth, key, 'postMessage', MESSAGE, [expired, expired, 'never']);
  assert.deepEqual([again.sent.length, again.error], [2, expired]);
  const quiet = await attempts(auth, key, 'postMessage', { ...MESSAGE, touch: false }, [expired]);
  assert.equal(quiet.error.code, 'session_needed');
});
await test('two requests with the same expired session need one touch', async () => {
  const { browser, auth } = await setup();
  await auth.openSession();
  const late = [];
  const sent = [];
  const send = request => {
    sent.push(request);
    return sent.length > 2 ? 'done' : new Promise((_, reject) => late.push(reject));
  };
  const both = [auth.signAction('postMessage', MESSAGE, send), auth.signAction('postMessage', MESSAGE, send)];
  while (late.length < 2) await settle();
  // Either request can be sent first, because both are signed at the same time.
  late[0](refusal({ code: 'session_expired' }));
  assert.equal(await Promise.race(both), 'done');
  late[1](refusal({ code: 'session_expired' }));
  assert.deepEqual(await Promise.all(both), ['done', 'done']);
  assert.equal(browser.asked.length, 2);
});
await test('another name', async () => {
  const { browser, auth, key } = await setup();
  const stale = refusal({ status: 409, nameId: NAME_2 });
  const { sent, result } = await attempts(auth, key, 'postMessage', MESSAGE, [stale, 'done']);
  assert.equal(result, 'done');
  assert.deepEqual(sent.map(s => s.claims.nameId), [NAME_1, NAME_2]);
  assert.equal(browser.asked.length, 1);
  assert.equal(check(await auth.sign('postMessage', MESSAGE), key).claims.nameId, NAME_2);
  auth.setNameId('');
  assert.equal(check(await auth.sign('postMessage', MESSAGE), key).claims.nameId, '');
});
await test('the operator must decide again about the name', async () => {
  const { auth, key } = await setup();
  const stale = refusal({ status: 409, nameId: NAME_2 });
  const { sent, error } = await attempts(auth, key, 'setOperatorName', { fields: { gen: 2, name: 'M', alias: 'm' } }, [stale]);
  assert.deepEqual([sent.length, error], [1, stale]);
});
await test('no second attempt for anything else', async () => {
  const { auth, key } = await setup();
  for (const e of [new Error('network'), refusal({ status: 409 }), refusal({ status: 409, nameId: NAME_1 }),
    refusal({ status: 409, nameId: 'x' }), refusal({ status: 500, nameId: NAME_2 }), refusal({ code: 'bad_signature' }),
    refusal({ code: 'fresh_touch_required' }), refusal({ code: 'revoked_key', status: 409, nameId: NAME_2 }),
    refusal({ code: 'revoked_key' })]) {
    const { sent, error } = await attempts(auth, key, 'postMessage', MESSAGE, [e, 'never']);
    assert.deepEqual([sent.length, error], [1, e]);
  }
  assert.equal(auth.sessionEndsAtMs(), null, 'a revoked key has no session');
});

console.log(`${checks} checks passed`);
