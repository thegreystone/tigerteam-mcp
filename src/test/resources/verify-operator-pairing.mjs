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
const source = fs.readFileSync(path.resolve(dir, '../../main/resources/operator-pairing.js'), 'utf8');

// The console may include it inline. Text of others must never be read as HTML.
assert.ok(!/<\/script/i.test(source));
assert.ok(!/innerHTML|outerHTML|insertAdjacentHTML|document\.write|importNode|adoptNode/.test(source));
const page = vm.createContext({});
vm.runInContext(source, page);
const P = page.TigerTeamPairing;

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

// ── A small browser: only what the view uses ──
const SVG = 'http://www.w3.org/2000/svg';
const HTML = 'http://www.w3.org/1999/xhtml';

class Node {
  constructor(document, name, ns) {
    Object.assign(this, { document, localName: name, namespaceURI: ns, childNodes: [], parent: null, listeners: [] });
    this.attributes = [];
    this.style = { setProperty(key, value) { this[key] = value; } };
  }
  setAttribute(name, value) { this.attributes.push({ name, value: String(value) }); }
  getAttribute(name) { return this.attributes.find(a => a.name === name)?.value ?? null; }
  append(...nodes) {
    for (const n of nodes) {
      const node = typeof n === 'string' ? Object.assign(new Node(this.document, '#text'), { data: n }) : n;
      node.parent = this;
      this.childNodes.push(node);
    }
  }
  replaceChildren(...nodes) {
    // A browser takes the focus away from an element that leaves the page.
    if (this.childNodes.some(c => c.all().includes(this.document.activeElement))) this.document.activeElement = null;
    this.childNodes = [];
    this.append(...nodes);
  }
  get textContent() { return this.data ?? this.childNodes.map(c => c.textContent).join(''); }
  set textContent(text) { this.childNodes = []; if (text) this.append(String(text)); }
  all() { return [this, ...this.childNodes.flatMap(c => c.all())]; }
  focus() { if (this.localName === 'button' || this.tabIndex !== undefined) this.document.activeElement = this; }
  addEventListener(type, listener, capture = false) { this.listeners.push({ type, listener, capture }); }
  click() { if (!this.disabled) for (const l of this.listeners) if (l.type === 'click') l.listener({}); }
  /** Like a browser: capture from the outside, then Enter clicks the button that has the focus. */
  key(key, code = key) {
    const event = { key, code, prevented: false, stopped: false,
      preventDefault() { this.prevented = true; }, stopPropagation() { this.stopped = true; } };
    const chain = [];
    for (let n = this; n; n = n.parent) chain.unshift(n);
    for (const n of chain)
      for (const l of n.listeners) if (l.type === 'keydown' && l.capture && !event.stopped) l.listener(event);
    if (!event.prevented && this.localName === 'button' && key === 'Enter') this.click();
    return event;
  }
}

/** Enough XML for these tests: elements, attributes and text. */
function parse(document, text) {
  const top = new Node(document, '#document');
  let at = top;
  for (const [, close, name, attributes, empty, chars] of
    text.matchAll(/<(\/?)([\w:]+)((?:\s+[\w:-]+="[^"]*")*)\s*(\/?)>|([^<]+)/g)) {
    if (chars !== undefined) at.append(chars);
    else if (close) at = at.parent;
    else {
      const given = [...attributes.matchAll(/([\w:-]+)="([^"]*)"/g)];
      const e = new Node(document, name, given.find(a => a[1] === 'xmlns')?.[2] ?? at.namespaceURI);
      for (const [, key, value] of given) e.setAttribute(key, value);
      at.append(e);
      if (!empty) at = e;
    }
  }
  return { documentElement: top.childNodes[0] };
}

const settle = async () => { for (let i = 0; i < 30; i++) await null; };
const QR = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 65 65" shape-rendering="crispEdges">'
  + '<rect width="65" height="65" fill="#fff"/><path fill="#000" d="M4 4h7v1h-7zM12 4h1v1h-1z"/></svg>';
const PAIR_ID = 'oKGio6SlpqeoqaqrrK2urw';
const TEXT = 'tigerteam://pair?v=2&d=secret';
const DEVICE = { transcript: '59', deviceId: 'd1', deviceName: 'Test iPhone', keys: [{ keyId: 'k1' }, { keyId: 'k2' }] };

class Browser {
  now = 0;
  timers = new Map();
  ids = 0;
  clipboardText = 'before';
  permission = 'granted';
  reads = 0;
  constructor() {
    const document = this.document = { activeElement: null,
      createElement: name => new Node(document, name, HTML),
      createElementNS: (ns, name) => new Node(document, name, ns) };
    const browser = this;
    this.DOMParser = class { parseFromString(text) { return parse(document, text); } };
    this.performance = { now: () => this.now };
    this.navigator = {
      permissions: { query: async ({ name }) => {
        assert.equal(name, 'clipboard-read');
        if (browser.permission === 'unknown') throw new TypeError('unknown permission');
        return { state: browser.permission };
      } },
      clipboard: {
        writeText: async text => {
          if (browser.noWrite) throw new Error('denied');
          browser.clipboardText = text;
        },
        readText: async () => {
          browser.reads++;
          if (browser.noRead) throw new Error('not focused');
          return browser.clipboardText;
        }
      }
    };
  }
  setInterval = (run, every) => this.add(run, every, every);
  setTimeout = (run, after) => this.add(run, after);
  clearInterval = id => this.timers.delete(id);
  clearTimeout = id => this.timers.delete(id);
  add(run, after, every) {
    this.timers.set(++this.ids, { run, at: this.now + after, every });
    return this.ids;
  }
  async pass(ms) {
    const end = this.now + ms;
    for (;;) {
      const [id, next] = [...this.timers].filter(([, t]) => t.at <= end).sort((a, b) => a[1].at - b[1].at)[0] ?? [];
      if (!next) break;
      this.now = next.at;
      if (next.every) next.at += next.every;
      else this.timers.delete(id);
      next.run();
      await settle();
    }
    this.now = end;
    await settle();
  }
}

const problemOf = status => Object.assign(new Error('problem ' + status), { status });
const never = () => new Promise(() => {});

/** The view with a server that answers what the test puts into "status". */
function open() {
  const browser = new Browser();
  const outside = new Node(browser.document, 'dialog', HTML);
  const root = new Node(browser.document, 'div', HTML);
  outside.append(root);
  const t = { browser, root, outside, calls: [], asked: 0,
    status: { pairId: PAIR_ID, state: 'WAITING', remainingSeconds: 120, otherDevice: false },
    start: async () => ({ pairId: PAIR_ID, qrText: TEXT, svg: QR, expiresEpochSec: 1 }),
    get: async () => t.status, confirm: async () => {}, cancel: async () => {} };
  t.view = P.create(root, {
    startPairing: () => { t.calls.push('start'); return t.start(); },
    getStatus: id => { assert.equal(id, PAIR_ID); t.asked++; return t.get(); },
    confirmPairing: (id, device) => { t.calls.push(['confirm', id, device]); return t.confirm(); },
    cancelPairing: id => { t.calls.push(['cancel', id]); return t.cancel(); }
  }, browser);
  t.set = async (state, more = {}) => {
    t.status = { pairId: PAIR_ID, state, remainingSeconds: 100, otherDevice: false, deviceName: 'Test iPhone',
      ...(state === 'COMPARING' ? { code: '372425', device: DEVICE } : {}), ...more };
    await browser.pass(1000);
  };
  /** What a person sees. */
  t.text = () => (function visible(n) {
    return n.style.display === 'none' ? '' : n.data ?? n.childNodes.map(visible).join(n.localName === 'p' ? '' : '\n');
  })(root);
  t.buttons = () => root.all().filter(n => n.localName === 'button').map(b => b.textContent);
  t.button = label => root.all().find(n => n.localName === 'button' && n.textContent === label);
  t.click = async label => { t.button(label).click(); await settle(); };
  t.sees = (...parts) => { for (const part of parts) assert.ok(t.text().includes(part), `"${part}" in ${t.text()}`); };
  t.not = (...parts) => { for (const part of parts) assert.ok(!t.text().includes(part), `no "${part}" in ${t.text()}`); };
  return t;
}
async function started() {
  const t = open();
  t.view.start();
  await settle();
  return t;
}
async function comparing(more) {
  const t = await started();
  await t.set('COMPARING', more);
  return t;
}
const EXPIRED_NOTE = 'The copied pairing code has expired and can no longer be used.';
const OTHER = 'Another device tried to use this code. Cancel and start a new pairing.';

// ── Text ──
await test('code', () => {
  assert.equal(P.formatCode('372425'), '372 425');
  assert.equal(P.formatCode('000007'), '000 007');
  for (const bad of [372425, '37242', '3724250', '37242x', '372 425', '', null, undefined, '372425\n'])
    assert.equal(P.formatCode(bad), null);
});
await test('time', () => {
  assert.deepEqual([120, 119, 61, 9, 0].map(P.formatTime), ['2:00', '1:59', '1:01', '0:09', '0:00']);
});
await test('name', () => {
  assert.equal(P.plainName(' Test\n\u202E iPhone\u0007 '), 'Test iPhone');
  assert.equal(P.plainName('<b>x</b>'), '<b>x</b>');
  for (const none of [undefined, null, 5, ' \u2066 ']) assert.equal(P.plainName(none), 'Unnamed device');
});

// ── QR code ──
const qr = text => { const b = new Browser(); return P.qrElement(b.document, b.DOMParser, text); };
await test('the QR code of the server', () => {
  const svg = qr(QR);
  assert.deepEqual(svg.all().map(e => [e.localName, e.namespaceURI]), [['svg', SVG], ['rect', SVG], ['path', SVG]]);
  assert.equal(svg.getAttribute('viewBox'), '0 0 65 65');
  assert.equal(svg.childNodes[0].getAttribute('fill'), '#ffffff');
  assert.equal(svg.childNodes[1].getAttribute('d'), 'M4 4h7v1h-7zM12 4h1v1h-1z');
});
for (const [name, from, to] of [
  ['script', '</svg>', '<script>alert(1)</script></svg>'],
  ['script first', '<rect', '<script/><rect'],
  ['text', '</svg>', 'x</svg>'],
  ['event on svg', '<svg ', '<svg onload="alert(1)" '],
  ['event on rect', '<rect ', '<rect onclick="alert(1)" '],
  ['event on path', '<path ', '<path onclick="alert(1)" '],
  ['style', '<path ', '<path style="fill:url(//x)" '],
  ['link', '<path ', '<path href="//x" '],
  ['other shape', '<rect ', '<image '],
  ['other second shape', '<path ', '<use '],
  ['child of rect', 'fill="#fff"/>', 'fill="#fff"><animate/></rect>'],
  ['child of path', '1h-1z"/>', '1h-1z"><animate/></path>'],
  ['other namespace', SVG, HTML],
  ['namespace of a child', '<rect ', `<rect xmlns="${HTML}" `],
  ['not square', '0 0 65 65', '0 0 65 66'],
  ['rect too small', 'rect width="65"', 'rect width="64"'],
  ['rect too low', 'height="65"', 'height="64"'],
  ['path data', 'M4 4h7', 'M4 4url(x)h7'],
  ['no path data', / d="[^"]*"/, ''],
  ['no path', /<path[^>]*>/, ''],
  ['other root', /^<svg(.*)svg>$/, '<g$1g>']
]) await test('QR code with ' + name, () => {
  const changed = QR.replace(from, to);
  assert.notEqual(changed, QR);
  assert.equal(qr(changed), null);
});
await test('no QR code', () => { for (const none of [null, undefined, 5, {}]) assert.equal(qr(none), null); });

// ── States ──
await test('waiting', async () => {
  const t = open();
  let go;
  t.start = () => new Promise(resolve => { go = resolve; });
  t.view.start();
  t.view.start();
  t.sees('Confirm with your passkey');
  assert.deepEqual(t.calls, ['start']);
  go({ pairId: PAIR_ID, qrText: TEXT, svg: QR });
  await settle();
  assert.deepEqual(t.buttons(), ['Copy pairing code', 'Cancel']);
  t.sees('Time left: 2:00');
  t.not('secret');
  const svg = t.root.all().find(n => n.localName === 'svg');
  assert.equal(svg.parent.style.background, '#ffffff');
  assert.equal(svg.parent.style.colorScheme, 'light');
  assert.equal(svg.parent.style['forced-color-adjust'], 'none');
});
await test('a QR code that is not safe is not shown', async () => {
  const t = open();
  t.start = async () => ({ pairId: PAIR_ID, qrText: TEXT, svg: QR.replace('<rect', '<script/><rect') });
  t.view.start();
  await settle();
  t.sees('The QR code cannot be shown');
  assert.ok(!t.root.all().some(n => ['svg', 'script'].includes(n.localName)));
  await t.click('Copy pairing code');
  assert.equal(t.browser.clipboardText, TEXT);
});
await test('the time goes on without an answer, but there is only one request at a time', async () => {
  const t = await started();
  t.get = never;
  await t.browser.pass(5000);
  assert.equal(t.asked, 2);
  t.sees('Time left: 1:55');
  await t.browser.pass(200_000);
  t.sees('Time left: 0:00');
});
await test('the same state keeps the buttons and the focus', async () => {
  const t = await started();
  const copy = t.button('Copy pairing code');
  copy.focus();
  await t.browser.pass(3000);
  assert.equal(t.button('Copy pairing code'), copy);
  assert.equal(t.browser.document.activeElement, copy);
});
await test('claimed', async () => {
  const t = await started();
  await t.set('CLAIMED', { deviceName: '<img src=x onerror=alert(1)>' });
  t.sees('<img src=x onerror=alert(1)> scanned the code — verifying keys…', 'Time left: 1:40');
  assert.ok(!t.root.all().some(n => ['img', 'svg'].includes(n.localName)));
  assert.deepEqual(t.buttons(), ['Cancel']);
});
await test('comparing', async () => {
  const t = await started();
  t.button('Cancel').focus();
  await t.set('COMPARING');
  t.sees('Test iPhone wants to be paired. Does it show 372 425?', 'Time left: 1:40');
  assert.deepEqual(t.buttons(), ['They match', 'They differ']);
  assert.equal(t.browser.document.activeElement.localName, 'p');
});
await test('Enter does nothing in the comparison', async () => {
  const t = await comparing();
  t.outside.addEventListener('keydown', () => t.calls.push('outside'));
  for (const label of ['They match', 'They differ'])
    for (const [key, code] of [['Enter', 'Enter'], ['Enter', 'NumpadEnter'], ['Unidentified', 'NumpadEnter']]) {
      t.button(label).focus();
      const event = t.button(label).key(key, code);
      assert.ok(event.prevented && event.stopped);
    }
  assert.ok(t.browser.document.activeElement.key('Enter').prevented);
  await settle();
  assert.deepEqual(t.calls, ['start']);
  assert.ok(!t.button('They match').key('Tab').prevented);
  assert.ok(!t.button('They match').key(' ', 'Space').prevented);
});
await test('Enter works in the other views', async () => {
  const t = await started();
  t.button('Cancel').key('Enter');
  await settle();
  assert.deepEqual(t.calls, ['start', ['cancel', PAIR_ID]]);
  t.button('New code').key('Enter');
  assert.deepEqual(t.calls.at(-1), 'start');
});
await test('they match', async () => {
  const t = await comparing();
  let done;
  t.confirm = () => new Promise(resolve => { done = resolve; });
  await t.click('They match');
  assert.ok(t.button('They match').disabled && t.button('They differ').disabled);
  await t.browser.pass(2000);
  assert.deepEqual(t.calls, ['start', ['confirm', PAIR_ID, DEVICE]]);
  done();
  await settle();
  assert.equal(t.text().trim(), 'Paired');
  const asked = t.asked;
  await t.browser.pass(5000);
  assert.equal(t.asked, asked);
  t.view.close();
  assert.equal(t.calls.length, 2);
});
await test('a confirmation that failed can be repeated', async () => {
  const t = await comparing();
  t.confirm = async () => { throw new Error('The touch was cancelled.'); };
  await t.click('They match');
  t.sees('The device is not confirmed yet. The touch was cancelled.', '372 425');
  await t.browser.pass(2000);
  t.sees('The touch was cancelled.');
  t.confirm = async () => {};
  await t.click('They match');
  t.sees('Paired');
  t.not('cancelled');
});
await test('the answer to the confirmation got lost', async () => {
  const t = await comparing();
  t.confirm = async () => { throw new Error('network'); };
  await t.click('They match');
  await t.set('PAIRED');
  assert.equal(t.text().trim(), 'Paired');
});
await test('a confirmation that succeeds late still counts', async () => {
  const t = await comparing();
  let done;
  t.confirm = () => new Promise(resolve => { done = resolve; });
  await t.click('They match');
  t.get = async () => { throw problemOf(410); };
  await t.browser.pass(1000);
  t.sees('This pairing ended or the Hub changed. Start a new code.', 'can already be paired');
  done();
  await settle();
  assert.equal(t.text().trim(), 'Paired');
});
await test('they differ', async () => {
  const t = await comparing();
  await t.click('They differ');
  assert.deepEqual(t.calls, ['start', ['cancel', PAIR_ID]]);
  t.sees('The codes differ, so the device was not paired.');
  assert.deepEqual(t.buttons(), ['New code']);
});
await test('a cancel that failed', async () => {
  const t = await comparing();
  t.cancel = async () => { throw problemOf(409); };
  await t.click('They differ');
  t.sees('The pairing was not cancelled. problem 409', '372 425');
  assert.ok(!t.button('They differ').disabled);
});
await test('another code or device is a new view', async () => {
  const t = await comparing();
  const old = t.button('They match');
  await t.set('COMPARING');
  assert.equal(t.button('They match'), old);
  const other = { ...DEVICE, deviceId: 'd2' };
  await t.set('COMPARING', { device: other });
  assert.notEqual(t.button('They match'), old);
  const second = t.button('They match');
  await t.set('COMPARING', { device: other, code: '000007' });
  assert.notEqual(t.button('They match'), second);
  t.sees('000 007');
  await t.click('They match');
  assert.deepEqual(t.calls.at(-1), ['confirm', PAIR_ID, other]);
});
await test('nothing to confirm without a code or a device', async () => {
  for (const bad of [{ code: undefined }, { code: '12345' }, { code: 372425 }, { device: undefined },
    { pairId: 'other' }, { state: 'NEW' }]) {
    const t = await started();
    await t.set('COMPARING', bad);
    assert.equal(t.button('They match'), undefined);
    t.sees('does not understand');
    await t.set('COMPARING');
    t.not('does not understand');
    await t.set('COMPARING', bad);
    assert.deepEqual(t.buttons(), ['Cancel']);
  }
});
await test('another device', async () => {
  const t = await started();
  for (const state of ['CLAIMED', 'COMPARING']) {
    await t.set(state);
    t.not(OTHER);
    await t.set(state, { otherDevice: true });
    t.sees(OTHER);
    assert.equal(t.root.childNodes[0].getAttribute('role'), 'alert');
  }
  await t.click('They differ');
  t.not(OTHER);
});
for (const [state, reason, text] of [['EXPIRED', undefined, 'The pairing code has expired.'],
  ['CANCELLED', 'OPERATOR', 'The pairing was cancelled.'], ['CANCELLED', undefined, 'The pairing was cancelled.'],
  ['CANCELLED', 'WRONG_SECRET', 'wrong code three times'], ['CANCELLED', 'WRONG_REVEAL', 'sent a wrong answer']])
  await test(state + ' ' + reason, async () => {
    const t = await started();
    await t.set(state, { reason });
    t.sees(text);
    assert.deepEqual(t.buttons(), ['New code']);
    const asked = t.asked;
    await t.browser.pass(5000);
    assert.equal(t.asked, asked);
    t.status = { pairId: PAIR_ID, state: 'WAITING', remainingSeconds: 120, otherDevice: false };
    await t.click('New code');
    await t.browser.pass(1000);
    assert.deepEqual(t.buttons(), ['Copy pairing code', 'Cancel']);
  });
await test('the Hub changed', async () => {
  for (const act of [async t => { t.get = async () => { throw problemOf(410); }; await t.browser.pass(1000); },
    async t => { t.cancel = async () => { throw problemOf(410); }; await t.click('Cancel'); }]) {
    const t = await started();
    await act(t);
    t.sees('This pairing ended or the Hub changed. Start a new code.');
    t.not('can already be paired', 'problem');
    assert.deepEqual(t.buttons(), ['New code']);
  }
});
await test('no connection for a while', async () => {
  const t = await started();
  t.get = async () => { throw problemOf(503); };
  await t.browser.pass(1000);
  t.sees('Trying again. problem 503');
  t.get = async () => t.status;
  await t.browser.pass(1000);
  t.not('problem');
});
await test('the start failed', async () => {
  const t = open();
  t.start = async () => { throw new Error('No machine has an address.'); };
  t.view.start();
  await settle();
  t.sees('The pairing did not start.', 'No machine has an address.');
  assert.deepEqual(t.buttons(), ['New code']);
  assert.equal(t.browser.timers.size, 0);
});
await test('a late answer does not change a new pairing', async () => {
  const t = await started();
  let late;
  t.get = () => new Promise(resolve => { late = resolve; });
  await t.browser.pass(1000);
  await t.click('Cancel');
  const old = late;
  await t.click('New code');
  old({ ...t.status, state: 'EXPIRED' });
  await settle();
  assert.deepEqual(t.buttons(), ['Copy pairing code', 'Cancel']);
});
await test('close', async () => {
  const t = await started();
  t.cancel = async () => { throw problemOf(503); };
  t.view.close();
  await settle();
  assert.deepEqual(t.calls, ['start', ['cancel', PAIR_ID]]);
  assert.equal(t.text().trim(), '');
  assert.equal(t.browser.timers.size, 0);
  t.view.close();
  assert.equal(t.calls.length, 2);
});
await test('close before the pairing has started', async () => {
  const t = open();
  let go;
  t.start = () => new Promise(resolve => { go = resolve; });
  t.view.start();
  t.view.close();
  go({ pairId: PAIR_ID, qrText: TEXT, svg: QR });
  await settle();
  assert.deepEqual(t.calls, ['start', ['cancel', PAIR_ID]]);
  assert.equal(t.text().trim(), '');
  assert.equal(t.browser.timers.size, 0);
});

// ── Clipboard ──
await test('the clipboard is emptied after 120 seconds', async () => {
  const t = await started();
  await t.browser.pass(5000);
  await t.click('Copy pairing code');
  assert.equal(t.browser.clipboardText, TEXT);
  t.sees('Copied.');
  await t.browser.pass(119_999);
  assert.equal(t.browser.clipboardText, TEXT);
  await t.browser.pass(1);
  assert.equal(t.browser.clipboardText, '');
  t.not('Copied.', EXPIRED_NOTE);
});
await test('a second copy starts the 120 seconds again', async () => {
  const t = await started();
  await t.click('Copy pairing code');
  await t.browser.pass(60_000);
  await t.click('Copy pairing code');
  await t.browser.pass(119_000);
  assert.equal(t.browser.clipboardText, TEXT);
  await t.browser.pass(1000);
  assert.equal(t.browser.clipboardText, '');
});
await test('the clipboard is emptied when the pairing ends', async () => {
  for (const end of [t => t.set('PAIRED'), t => t.set('EXPIRED'), t => t.click('Cancel'),
    async t => { t.view.close(); await settle(); }]) {
    const t = await started();
    await t.click('Copy pairing code');
    await end(t);
    assert.equal(t.browser.clipboardText, '');
    assert.equal(t.browser.timers.size, 0);
  }
});
await test('other text stays in the clipboard', async () => {
  const t = await started();
  await t.click('Copy pairing code');
  t.browser.clipboardText = 'my text';
  await t.set('EXPIRED');
  assert.equal(t.browser.clipboardText, 'my text');
  t.not(EXPIRED_NOTE);
});
await test('without the permission it only says that the code has expired', async () => {
  for (const no of ['denied', 'prompt', 'unknown']) {
    const t = await started();
    t.browser.permission = no;
    await t.click('Copy pairing code');
    t.browser.clipboardText = 'my text';
    await t.set('EXPIRED');
    assert.equal(t.browser.reads, 0);
    assert.equal(t.browser.clipboardText, 'my text');
    t.sees(EXPIRED_NOTE);
    await t.click('New code');
    t.not(EXPIRED_NOTE);
  }
});
await test('the browser refuses to read', async () => {
  const t = await started();
  t.browser.noRead = true;
  await t.click('Copy pairing code');
  await t.set('EXPIRED');
  assert.equal(t.browser.clipboardText, TEXT);
  t.sees(EXPIRED_NOTE);
});
await test('no clipboard', async () => {
  const t = await started();
  t.browser.noWrite = true;
  await t.click('Copy pairing code');
  t.sees('The clipboard is not available.');
  await t.set('EXPIRED');
  assert.equal(t.browser.reads, 0);
  t.not(EXPIRED_NOTE);
});
await test('a copy that ends after the pairing', async () => {
  const t = await started();
  let write;
  const { clipboard } = t.browser.navigator;
  const real = clipboard.writeText;
  clipboard.writeText = text => new Promise(resolve => { write = () => resolve(real(text)); });
  await t.click('Copy pairing code');
  await t.click('Cancel');
  clipboard.writeText = real;
  write();
  await settle();
  assert.equal(t.browser.clipboardText, '');
  assert.equal(t.browser.timers.size, 0);
});

console.log(`${checks} checks passed`);
