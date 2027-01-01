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
import os from 'node:os';
import path from 'node:path';
import vm from 'node:vm';
import { execFileSync } from 'node:child_process';
import { performance } from 'node:perf_hooks';
import { fileURLToPath } from 'node:url';

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
function resolveConsoleHtmlPath() {
  if (process.argv[2]) {
    return path.resolve(process.argv[2]);
  }
  const sameDir = path.join(scriptDir, 'tigerteam-console.html');
  if (fs.existsSync(sameDir)) {
    return sameDir;
  }
  return path.resolve(scriptDir, '..', '..', 'main', 'resources', 'tigerteam-console.html');
}

const htmlPath = resolveConsoleHtmlPath();
const html = fs.readFileSync(htmlPath, 'utf8');

// ── 1. Static HTML / CSP / XSS / Anchor Contract (§2.2, §2.3, §6 Case 1 & 6) ──
assert.ok(html.includes('<title>TigerTeam MCP — Live Operator Console</title>'), 'Preserved page title');
assert.ok(html.includes('<img class="brand-mark" src="/icon-64.png"'), 'Topbar renders /icon-64.png brand mark');
for (const iconHref of ['/favicon.ico', '/icon-16.png', '/icon-32.png', '/apple-touch-icon.png']) {
  assert.ok(html.includes(`href="${iconHref}"`), `Head links ${iconHref}`);
}
const markupWithoutScript = html.replace(/<script>[\s\S]*?<\/script>/gi, '');
assert.equal((markupWithoutScript.match(/<img\b/gi) || []).length, 1, 'Only the static topbar brand-mark <img> exists in console HTML markup');
for (const forbidden of ['.innerHTML', 'outerHTML', 'insertAdjacentHTML', 'document.write', 'eval(', 'new Function(', '<form']) {
  assert.equal(html.includes(forbidden), false, `Forbidden token must not appear in console HTML: ${forbidden}`);
}
for (const requiredAnchor of ['editorDirty', 'docConflictBanner', 'remoteDocDeleted', 'docLoadSeq', 'editGeneration', 'docEditor', 'docSummary', 'saveDocBtn', 'discardDraftBtn']) {
  assert.ok(html.includes(requiredAnchor), `Required draft-guard anchor missing: ${requiredAnchor}`);
}

const scriptMatch = /<script>([\s\S]*?)<\/script>/.exec(html);
assert.ok(scriptMatch, 'Expected inline <script> block');
const scriptSource = scriptMatch[1];
const extractedJsPath = path.join(os.tmpdir(), `tigerteam-console-check-${process.pid}-${Date.now()}.js`);
try {
  fs.writeFileSync(extractedJsPath, scriptSource, 'utf8');
  execFileSync(process.execPath, ['--check', extractedJsPath], { stdio: 'pipe' });
} finally {
  try { fs.unlinkSync(extractedJsPath); } catch (_e) {}
}
console.log('[PASS] Static safety scan & node --check syntax verification');

// ── Minimal Deterministic DOM + Browser Environment Shim for Extracted Script ──
class FakeNode {
  constructor(nodeType, tagName = '') {
    this.nodeType = nodeType;
    this.tagName = tagName.toUpperCase();
    this.className = '';
    this._textContent = '';
    this.childNodes = [];
    this.parentNode = null;
    this.attributes = new Map();
    this.dataset = {};
    this.style = {};
    this.listeners = new Map();
    this.value = '';
    this.checked = false;
    this.disabled = false;
    this.readOnly = false;
    this.title = '';
    this.href = '';
    this.target = '';
    this.rel = '';
    this.type = '';
    this.id = '';
    this.scrollTop = 0;
    this.scrollHeight = 400;
    this.clientHeight = 400;
    this.open = false;
    const self = this;
    this.classList = {
      add(...cls) {
        const set = new Set(self.className.split(/\s+/).filter(Boolean));
        cls.forEach(c => set.add(c));
        self.className = Array.from(set).join(' ');
      },
      remove(...cls) {
        const set = new Set(self.className.split(/\s+/).filter(Boolean));
        cls.forEach(c => set.delete(c));
        self.className = Array.from(set).join(' ');
      },
      toggle(c, force) {
        const set = new Set(self.className.split(/\s+/).filter(Boolean));
        const shouldHave = force !== undefined ? Boolean(force) : !set.has(c);
        if (shouldHave) set.add(c); else set.delete(c);
        self.className = Array.from(set).join(' ');
      },
      contains(c) {
        return self.className.split(/\s+/).filter(Boolean).includes(c);
      }
    };
  }
  get textContent() {
    if (this.nodeType === 3) return this._textContent;
    return this.childNodes.map(c => c.textContent).join('');
  }
  set textContent(v) {
    this.childNodes = [];
    if (this.nodeType === 3) {
      this._textContent = String(v ?? '');
    } else if (v !== null && v !== undefined && String(v) !== '') {
      const t = new FakeNode(3, '#text');
      t._textContent = String(v);
      t.parentNode = this;
      this.childNodes.push(t);
    }
  }
  appendChild(child) {
    if (!child) return child;
    child.parentNode = this;
    this.childNodes.push(child);
    return child;
  }
  append(...nodes) {
    for (const n of nodes) {
      if (typeof n === 'string') {
        const t = new FakeNode(3, '#text');
        t._textContent = n;
        this.appendChild(t);
      } else if (n) {
        this.appendChild(n);
      }
    }
  }
  replaceChildren(...nodes) {
    this.childNodes = [];
    this.append(...nodes);
  }
  remove() {
    if (!this.parentNode) return;
    this.parentNode.childNodes = this.parentNode.childNodes.filter(c => c !== this);
    this.parentNode = null;
  }
  setAttribute(k, v) {
    this.attributes.set(String(k), String(v));
  }
  getAttribute(k) {
    return this.attributes.has(String(k)) ? this.attributes.get(String(k)) : null;
  }
  cloneNode(deep) {
    const copy = new FakeNode(this.nodeType, this.tagName);
    copy.className = this.className;
    copy._textContent = this._textContent;
    copy.href = this.href;
    copy.target = this.target;
    copy.rel = this.rel;
    copy.type = this.type;
    copy.title = this.title;
    copy.attributes = new Map(this.attributes);
    copy.dataset = Object.assign({}, this.dataset);
    if (deep) {
      for (const ch of this.childNodes) copy.appendChild(ch.cloneNode(true));
    }
    return copy;
  }
  addEventListener(type, fn) {
    const arr = this.listeners.get(type) || [];
    arr.push(fn);
    this.listeners.set(type, arr);
  }
  click() {
    if (this.disabled) return;
    const arr = this.listeners.get('click') || [];
    for (const fn of arr) {
      fn({ target: this, currentTarget: this, stopPropagation() {}, preventDefault() {} });
    }
  }
  // Like a browser: an element that is gone or in a closed section does not take the focus.
  focus() { if(this.ownerDocument && !this.disabled && this.shown())this.ownerDocument.activeElement=this; }
  contains(node) {
    for(let n=node;n;n=n.parentNode)if(n===this)return true;
    return false;
  }
  shown() {
    for(let n=this;n.parentNode;n=n.parentNode){
      if(!n.parentNode.childNodes.includes(n))return false;
      if(n.parentNode.tagName==='DETAILS' && !n.parentNode.open && n.tagName!=='SUMMARY')return false;
    }
    return true;
  }
  scrollIntoView() {}
  // A test can give a list a layout, which then says where each of its rows is.
  getBoundingClientRect() { return this.parentNode?.layout?.(this) ?? { top: 0, bottom: 400 }; }
  setSelectionRange() {}
  showModal() { this.open = true; }
  close() { this.open = false; }
  querySelectorAll(selector) {
    const out = [];
    const match = (el) => {
      if (el.nodeType !== 1) return false;
      return selector.split(',').some(sel => {
        const s = sel.trim();
        if (s.startsWith('.')) return el.classList.contains(s.slice(1));
        return el.tagName === s.toUpperCase();
      });
    };
    const walk = (node) => {
      for (const ch of node.childNodes) {
        if (match(ch)) out.push(ch);
        walk(ch);
      }
    };
    walk(this);
    return out;
  }
  querySelector(selector) {
    return this.querySelectorAll(selector)[0] || null;
  }
}

function createHarness(fetchHandler) {
  const elementsById = new Map();
  // Pre-seed every ID referenced in HTML
  const idRegex = /\bid="([^"]+)"/g;
  let m;
  while ((m = idRegex.exec(html)) !== null) {
    const el = new FakeNode(1, 'DIV');
    el.id = m[1];
    elementsById.set(m[1], el);
  }
  const storage = new Map();
  const clipboardWrites = [];
  // A test can swap writeText, or remove the clipboard, to model one that is slow, refuses or is missing.
  const navigatorObj = { clipboard: { writeText: async (text) => { clipboardWrites.push(String(text)); } } };
  // Timers are recorded and never run by themselves. A test runs the ones it wants.
  const timers = new Map();
  let nextTimerId = 1;
  const docObj = {
    hidden: false,
    getElementById(id) {
      if (!elementsById.has(id)) {
        const el = new FakeNode(1, 'DIV');
        el.id = id;
        el.ownerDocument = docObj;
        elementsById.set(id, el);
      }
      return elementsById.get(id);
    },
    createElement(tag) { const el=new FakeNode(1,tag);el.ownerDocument=docObj;return el; },
    createElementNS(_ns, tag) { const el=new FakeNode(1,tag);el.ownerDocument=docObj;return el; },
    createTextNode(txt) { const t = new FakeNode(3, '#text'); t._textContent = String(txt ?? ''); return t; },
    querySelectorAll() { return []; },
    addEventListener(name,fn) {
      if(name==='keydown')this.onTestKey=fn;
    }
  };

  for(const el of elementsById.values())el.ownerDocument=docObj;
  const sandbox = {
    __TT_TEST_HOOK__: true,
    __TT_SKIP_AUTO_BOOT__: true,
    window: { location: { origin: 'http://127.0.0.1:8089' } },
    document: docObj,
    navigator: navigatorObj,
    localStorage: {
      getItem: (k) => storage.has(k) ? storage.get(k) : null,
      setItem: (k, v) => storage.set(k, String(v))
    },
    URL,
    fetch: (...args) => fetchHandler(...args),
    setTimeout: (fn, ms) => { const id = nextTimerId++; timers.set(id, { fn, ms }); return id; },
    clearTimeout: (id) => { timers.delete(id); },
    setInterval: () => 1,
    clearInterval: () => {},
    console
  };
  sandbox.globalThis = sandbox;
  vm.runInNewContext(scriptSource, sandbox, { filename: 'tigerteam-console.js' });
  return { api: sandbox.__TT_CONSOLE_EXPORT__, elementsById, storage, docObj, clipboardWrites,
    navigator: navigatorObj, window: sandbox.window, timers };
}

function deferred() {
  let resolve, reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

function jsonResp(status, obj, jsonPromiseOverride = null) {
  return {
    ok: status >= 200 && status < 300,
    status,
    statusText: 'HTTP ' + status,
    json: () => jsonPromiseOverride ? jsonPromiseOverride : Promise.resolve(obj)
  };
}

function msgEv(seq, channelSeq, channel, actorId, kind, body, extraDetails = {}, mentions = []) {
  return {
    seq,
    channelSeq,
    channel,
    type: 'MESSAGE_POSTED',
    actorId,
    targetId: null,
    summary: `${actorId}: [${kind}] ${body}`,
    details: Object.assign({ kind, body }, extraDetails),
    mentions,
    createdAt: '2026-12-21T21:00:00Z'
  };
}

async function flushMicrotasks(rounds = 8) {
  for (let i = 0; i < rounds; i++) {
    await Promise.resolve();
  }
}

// ── 2. §6 Case 6: Adversarial XSS, Markdown, snake_case, @mention & Doc-Chip Cache Invalidation ──
{
  const h = createHarness(async () => jsonResp(200, {}));
  h.api.bumpRenderContextIfChanged(['codex', 'claude'], ['PLAN.md', 'designs/tt-5.md']);

  const xssImg = h.api.renderMarkdown('<img src=x onerror=alert(1)>', { mode: 'message', mentions: [] });
  assert.equal(xssImg.querySelectorAll('img').length, 0, 'Zero <img> elements created for raw HTML');
  assert.ok(xssImg.textContent.includes('<img src=x onerror=alert(1)>'), 'Raw HTML rendered as literal text');

  const jsUrl = h.api.renderMarkdown('[click](javascript:alert(1)) and [data](data:text/html,boom)', { mode: 'document' });
  assert.equal(jsUrl.querySelectorAll('a').length, 0, 'Unsafe javascript:/data: links must not create <a>');

  const mdImage = h.api.renderMarkdown('![pic](https://evil.example/p.png) and ![bad](javascript:evil())', { mode: 'document' });
  assert.equal(mdImage.querySelectorAll('img').length, 0, 'Markdown ![alt](url) must NEVER create <img>');
  const safeLinks = mdImage.querySelectorAll('a');
  assert.equal(safeLinks.length, 1);
  assert.equal(safeLinks[0].rel, 'noopener noreferrer');
  assert.equal(safeLinks[0].target, '_blank');

  const snake = h.api.renderMarkdown('Keep last_tool_call_at and waiters_json intact, *italic* and **bold** ok.', { mode: 'document' });
  assert.equal(snake.querySelectorAll('em').length, 1);
  assert.equal(snake.querySelectorAll('em')[0].textContent, 'italic');
  assert.ok(snake.textContent.includes('last_tool_call_at'));

  const mentions = h.api.renderMarkdown('Hello @RegisterForReflection @codex @claude @coordinator!', {
    mode: 'message',
    mentions: ['codex', 'coordinator']
  });
  const pills = mentions.querySelectorAll('.mention-pill');
  assert.equal(pills.length, 2, 'Only @codex and @coordinator (present in ev.mentions & allowed) become pills');
  assert.deepEqual(pills.map(p => p.textContent), ['@codex', '@coordinator']);

  const docChipsBefore = h.api.renderMarkdown('Read `PLAN.md` and `reviews/new.md`', { mode: 'document' });
  assert.equal(docChipsBefore.querySelectorAll('.doc-chip').length, 1, 'Only known PLAN.md is a doc-chip initially');
  h.api.bumpRenderContextIfChanged(['codex', 'claude'], ['PLAN.md', 'designs/tt-5.md', 'reviews/new.md']);
  const docChipsAfter = h.api.renderMarkdown('Read `PLAN.md` and `reviews/new.md`', { mode: 'document' });
  assert.equal(docChipsAfter.querySelectorAll('.doc-chip').length, 2, 'Cache invalidated when knownDocNames updates');

  const rich = h.api.renderMarkdown('# Heading\n\n| A | B |\n|---|---:|\n| 1 | 2 |\n\n```java\nint x = 1;\n```\n\n> > > > > > Deep quote', { mode: 'document' });
  assert.equal(rich.querySelectorAll('table').length, 1);
  assert.equal(rich.querySelectorAll('pre').length, 1);
  assert.ok(rich.querySelectorAll('blockquote').length <= 5, 'Nested blockquotes bounded to maxDepth=4');

  const dlg = h.docObj.getElementById('newChannelDialog');
  dlg.showModal();
  assert.equal(dlg.open, true);
  dlg.close();
  assert.equal(dlg.open, false);

  assert.equal(h.api.isLoopbackHttpUrl('http://127.0.0.1:8089/'), true);
  assert.equal(h.api.isLoopbackHttpUrl('http://localhost:8089/'), true);
  assert.equal(h.api.isLoopbackHttpUrl('https://192.168.1.20:9443'), false);
  assert.deepEqual([0, 1, 2, 3, 4].map(s => h.api.computeNextBackoffMs(s)), [3000, 6000, 12000, 24000, 24000]);
}
console.log('[PASS] §6 Case 6: Adversarial XSS, Markdown, snake_case, @mentions, doc-chip invalidation & backoff');

// ── 3. §6 Case 7: All 9 Deterministic C1 / T5-5 / codex P1 Gap-Free SSE Reconciler Traces ──

function snapshotBody(ch, events) {
  const last = events.length ? events[events.length - 1] : { seq: 0, channelSeq: 0 };
  return {
    channel: { name: ch, coordinatorId: 'gemini', lastEventSeq: last.seq, lastChannelSeq: last.channelSeq },
    members: [{ agentId: 'gemini', role: 'COORDINATOR' }],
    documents: [],
    recentEvents: events
  };
}

// Trace 7.1: Delayed first subscription (snapshot ..100, 101 committed before subscribe, 102 live before afterSeq=100 returns [101, 102])
{
  const afterDef = deferred();
  const h = createHarness(async (url) => {
    if (url.includes('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [msgEv(100, 1, 'ch', 'gemini', 'CHAT', 'm100')]));
    if (url.includes('/events?afterSeq=100')) return afterDef.promise;
    return jsonResp(200, { agents: [] });
  });
  await h.api.selectChannel('ch', true);
  h.api.handleSseOpen();
  await flushMicrotasks();
  h.api.handleLiveEvent(msgEv(102, 3, 'ch', 'codex', 'CHAT', 'm102'));
  assert.equal(h.api.getState().verifiedCursorSeq, 100, 'Live 102 alone must NOT advance verifiedCursorSeq');
  afterDef.resolve(jsonResp(200, {
    events: [msgEv(101, 2, 'ch', 'claude', 'CHAT', 'm101'), msgEv(102, 3, 'ch', 'codex', 'CHAT', 'm102')],
    lastSeq: 102, lastChannelSeq: 3, hasMore: false
  }));
  await flushMicrotasks();
  const st = h.api.getState();
  assert.deepEqual(Array.from(st.eventsBySeq.keys()).sort((a, b) => a - b), [100, 101, 102]);
  assert.equal(st.verifiedCursorSeq, 102);
  assert.equal(st.verifiedChannelSeq, 3);
  assert.equal(st.catchUpInFlight, false);
  assert.equal(st.catchUpIncomplete, false);
}

// Trace 7.2: Delayed snapshot (live 102 arrives BEFORE snapshot ..100 resolves, then afterSeq=100 returns [101, 102])
{
  const snapDef = deferred();
  const h = createHarness(async (url) => {
    if (url.includes('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('?recentEventLimit=60')) return snapDef.promise;
    if (url.includes('/events?afterSeq=100')) {
      return jsonResp(200, {
        events: [msgEv(101, 2, 'ch', 'claude', 'CHAT', 'm101'), msgEv(102, 3, 'ch', 'codex', 'CHAT', 'm102')],
        lastSeq: 102, lastChannelSeq: 3, hasMore: false
      });
    }
    return jsonResp(200, { agents: [] });
  });
  h.api.handleSseOpen();
  const selPromise = h.api.selectChannel('ch', true);
  await flushMicrotasks();
  h.api.handleLiveEvent(msgEv(102, 3, 'ch', 'codex', 'CHAT', 'm102'));
  snapDef.resolve(jsonResp(200, snapshotBody('ch', [msgEv(100, 1, 'ch', 'gemini', 'CHAT', 'm100')])));
  await selPromise;
  await flushMicrotasks(14);
  const st = h.api.getState();
  assert.deepEqual(Array.from(st.eventsBySeq.keys()).sort((a, b) => a - b), [100, 101, 102]);
  assert.equal(st.verifiedCursorSeq, 102);
}

// Trace 7.3: Multi-page catch-up with live duplicate & trailing live arrival 104 after final REST page (103)
{
  let afterCalls = [];
  const page2Def = deferred();
  const h = createHarness(async (url) => {
    if (url.includes('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [msgEv(100, 1, 'ch', 'gemini', 'CHAT', 'm100')]));
    if (url.includes('/events?afterSeq=100')) {
      afterCalls.push(100);
      return jsonResp(200, {
        events: [msgEv(101, 2, 'ch', 'claude', 'CHAT', 'm101'), msgEv(102, 3, 'ch', 'codex', 'CHAT', 'm102')],
        lastSeq: 102, lastChannelSeq: 3, hasMore: true
      });
    }
    if (url.includes('/events?afterSeq=102')) {
      afterCalls.push(102);
      return page2Def.promise;
    }
    if (url.includes('/events?afterSeq=103')) {
      afterCalls.push(103);
      return jsonResp(200, {
        events: [msgEv(104, 5, 'ch', 'codex', 'CHAT', 'm104')],
        lastSeq: 104, lastChannelSeq: 5, hasMore: false
      });
    }
    return jsonResp(200, { agents: [] });
  });
  await h.api.selectChannel('ch', true);
  h.api.handleSseOpen();
  await flushMicrotasks();
  h.api.handleLiveEvent(msgEv(102, 3, 'ch', 'codex', 'CHAT', 'm102'));
  h.api.handleLiveEvent(msgEv(104, 5, 'ch', 'codex', 'CHAT', 'm104'));
  page2Def.resolve(jsonResp(200, {
    events: [msgEv(103, 4, 'ch', 'claude', 'CHAT', 'm103')],
    lastSeq: 103, lastChannelSeq: 4, hasMore: false
  }));
  await flushMicrotasks(12);
  let st = h.api.getState();
  assert.deepEqual(Array.from(st.eventsBySeq.keys()).sort((a, b) => a - b), [100, 101, 102, 103, 104]);
  assert.equal(st.verifiedCursorSeq, 103, 'Strictly REST-proven cursor stays 103, NOT trailing live 104');
  // Subsequent reconnect/checkpoint starts at afterSeq=103 to confirm 104
  h.api.handleSseOpen();
  await flushMicrotasks(12);
  assert.equal(afterCalls.includes(103), true);
  assert.equal(h.api.getState().verifiedCursorSeq, 104);
}

// Trace 7.4: Channel switch mid-flight delaying BOTH response headers AND await res.json() body parsing
{
  const chAJsonDef = deferred();
  const h = createHarness(async (url) => {
    if (url.includes('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/alpha?')) return jsonResp(200, snapshotBody('alpha', [msgEv(10, 1, 'alpha', 'gemini', 'CHAT', 'a10')]));
    if (url.includes('/api/channels/alpha/events?afterSeq=10')) return jsonResp(200, null, chAJsonDef.promise);
    if (url.includes('/api/channels/beta?')) return jsonResp(200, snapshotBody('beta', [msgEv(500, 1, 'beta', 'gemini', 'CHAT', 'b500')]));
    if (url.includes('/api/channels/beta/events?afterSeq=500')) return jsonResp(200, { events: [], lastSeq: 500, lastChannelSeq: 1, hasMore: false });
    return jsonResp(200, { agents: [] });
  });
  h.api.handleSseOpen();
  await h.api.selectChannel('alpha', true);
  await flushMicrotasks();
  // Switch to beta while alpha's res.json() is still pending!
  await h.api.selectChannel('beta', true);
  chAJsonDef.resolve({ events: [msgEv(11, 2, 'alpha', 'codex', 'CHAT', 'a11-stale')], lastSeq: 11, lastChannelSeq: 2, hasMore: false });
  await flushMicrotasks(12);
  const st = h.api.getState();
  assert.equal(st.currentChannel, 'beta');
  assert.deepEqual(Array.from(st.eventsBySeq.keys()), [500], 'Zero alpha rows leaked into beta after delayed res.json()');
  assert.equal(st.verifiedCursorSeq, 500);
}

// Trace 7.5: Failed-fetch trace (codex P1): afterSeq=100 fails 500 -> catchUpIncomplete=true, live 103 does NOT advance cursor or saved read cursor -> Retry recovers [101, 102, 103]
{
  let shouldFail = true;
  let requestedAfterSeqs = [];
  const h = createHarness(async (url) => {
    if (url.includes('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [msgEv(100, 1, 'ch', 'gemini', 'CHAT', 'm100')]));
    if (url.includes('/events?afterSeq=')) {
      const aSeq = Number(/afterSeq=(\d+)/.exec(url)[1]);
      requestedAfterSeqs.push(aSeq);
      if (shouldFail) return jsonResp(500, { error: 'boom' });
      return jsonResp(200, {
        events: [
          msgEv(101, 2, 'ch', 'claude', 'CHAT', 'm101'),
          msgEv(102, 3, 'ch', 'codex', 'CHAT', 'm102'),
          msgEv(103, 4, 'ch', 'codex', 'CHAT', 'm103')
        ],
        lastSeq: 103, lastChannelSeq: 4, hasMore: false
      });
    }
    return jsonResp(200, { agents: [] });
  });
  await h.api.selectChannel('ch', true);
  h.api.handleLiveEvent(msgEv(102, 3, 'ch', 'codex', 'CHAT', 'm102'));
  h.api.handleSseOpen();
  await flushMicrotasks(12);
  let st = h.api.getState();
  assert.equal(st.catchUpInFlight, false);
  assert.equal(st.catchUpIncomplete, true);
  assert.equal(st.verifiedCursorSeq, 100);
  assert.equal(h.elementsById.get('catchUpBanner').style.display, 'flex');

  // Live 103 arrives while catchUpIncomplete === true
  h.api.handleLiveEvent(msgEv(103, 4, 'ch', 'codex', 'CHAT', 'm103'));
  st = h.api.getState();
  assert.deepEqual(Array.from(st.eventsBySeq.keys()).sort((a, b) => a - b), [100, 102, 103]);
  assert.equal(st.verifiedCursorSeq, 100);
  assert.equal(st.catchUpIncomplete, true);
  assert.equal(JSON.parse(h.storage.get('tigerteam.readCursor.ch')).lastReadSeq, 100, 'Persisted read cursor capped at verifiedCursorSeq=100');

  // Retry succeeds from afterSeq=100
  shouldFail = false;
  await h.api.reconcileCatchUp(st.currentSelectionGen, st.currentSseGen);
  st = h.api.getState();
  assert.equal(requestedAfterSeqs[requestedAfterSeqs.length - 1], 100);
  assert.deepEqual(Array.from(st.eventsBySeq.keys()).sort((a, b) => a - b), [100, 101, 102, 103]);
  assert.equal(st.verifiedCursorSeq, 103);
  assert.equal(st.catchUpIncomplete, false);
  assert.equal(h.elementsById.get('catchUpBanner').style.display, 'none');
  assert.equal(JSON.parse(h.storage.get('tigerteam.readCursor.ch')).lastReadSeq, 103);
}

// Trace 7.6: 20-page cap + live traffic + retry continues from P20
{
  const h = createHarness(async (url) => {
    if (url.includes('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [msgEv(100, 1, 'ch', 'gemini', 'CHAT', 'm100')]));
    if (url.includes('/events?afterSeq=')) {
      const aSeq = Number(/afterSeq=(\d+)/.exec(url)[1]);
      const next = aSeq + 1;
      const more = next < 122;
      return jsonResp(200, {
        events: [msgEv(next, next - 99, 'ch', 'codex', 'CHAT', 'm' + next)],
        lastSeq: next, lastChannelSeq: next - 99, hasMore: more
      });
    }
    return jsonResp(200, { agents: [] });
  });
  await h.api.selectChannel('ch', true);
  h.api.handleSseOpen();
  await flushMicrotasks(240);
  let st = h.api.getState();
  assert.equal(st.catchUpInFlight, false);
  assert.equal(st.catchUpIncomplete, true);
  assert.equal(st.verifiedCursorSeq, 120, '20 pages advance cursor 100 -> 120');
  h.api.handleLiveEvent(msgEv(125, 26, 'ch', 'codex', 'CHAT', 'm125'));
  assert.equal(h.api.getState().verifiedCursorSeq, 120);
  await h.api.reconcileCatchUp(st.currentSelectionGen, st.currentSseGen);
  st = h.api.getState();
  assert.equal(st.catchUpIncomplete, false);
  assert.equal(st.verifiedCursorSeq, 122);
}

// Trace 7.7: Zero-progress guard (hasMore=true with lastSeq <= cursor) + retry
{
  let stuck = true;
  const h = createHarness(async (url) => {
    if (url.includes('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [msgEv(100, 1, 'ch', 'gemini', 'CHAT', 'm100')]));
    if (url.includes('/events?afterSeq=')) {
      if (stuck) return jsonResp(200, { events: [], lastSeq: 100, lastChannelSeq: 1, hasMore: true });
      return jsonResp(200, { events: [msgEv(101, 2, 'ch', 'codex', 'CHAT', 'm101')], lastSeq: 101, lastChannelSeq: 2, hasMore: false });
    }
    return jsonResp(200, { agents: [] });
  });
  await h.api.selectChannel('ch', true);
  h.api.handleSseOpen();
  await flushMicrotasks(12);
  assert.equal(h.api.getState().catchUpIncomplete, true);
  assert.equal(h.api.getState().verifiedCursorSeq, 100);
  h.api.handleLiveEvent(msgEv(105, 3, 'ch', 'codex', 'CHAT', 'm105'));
  assert.equal(h.api.getState().verifiedCursorSeq, 100);
  stuck = false;
  const st = h.api.getState();
  await h.api.reconcileCatchUp(st.currentSelectionGen, st.currentSseGen);
  assert.equal(h.api.getState().catchUpIncomplete, false);
  assert.equal(h.api.getState().verifiedCursorSeq, 101);
}

// Trace 7.8: Out-of-order live SSE 103 before 102 with disconnect before 102 -> reconnect recovers 102 from afterSeq=100
{
  let reconnectPhase = false;
  const h = createHarness(async (url) => {
    if (url.includes('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [msgEv(100, 1, 'ch', 'gemini', 'CHAT', 'm100')]));
    if (url.includes('/events?afterSeq=100')) {
      if (!reconnectPhase) return jsonResp(200, { events: [], lastSeq: 100, lastChannelSeq: 1, hasMore: false });
      return jsonResp(200, {
        events: [msgEv(102, 2, 'ch', 'claude', 'CHAT', 'm102'), msgEv(103, 3, 'ch', 'codex', 'CHAT', 'm103')],
        lastSeq: 103, lastChannelSeq: 3, hasMore: false
      });
    }
    return jsonResp(200, { agents: [] });
  });
  await h.api.selectChannel('ch', true);
  h.api.handleSseOpen();
  await flushMicrotasks(10);
  h.api.handleLiveEvent(msgEv(103, 3, 'ch', 'codex', 'CHAT', 'm103'));
  assert.equal(h.api.getState().verifiedCursorSeq, 100);
  h.api.handleSseError();
  reconnectPhase = true;
  h.api.handleSseOpen();
  await flushMicrotasks(12);
  const st = h.api.getState();
  assert.deepEqual(Array.from(st.eventsBySeq.keys()).sort((a, b) => a - b), [100, 102, 103]);
  assert.equal(st.verifiedCursorSeq, 103);
}

// Trace 7.9: Stale finally vs superseding flight & same-gen coalescing (T5-5)
{
  let fetchCount = 0;
  const flight1Def = deferred();
  const flight2Def = deferred();
  const h = createHarness(async (url) => {
    if (url.includes('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [msgEv(100, 1, 'ch', 'gemini', 'CHAT', 'm100')]));
    if (url.includes('/events?afterSeq=100')) {
      fetchCount++;
      return fetchCount === 1 ? flight1Def.promise : flight2Def.promise;
    }
    return jsonResp(200, { agents: [] });
  });
  await h.api.selectChannel('ch', true);
  h.api.handleSseOpen(); // starts (selGen=1, sGen=1) -> fetchCount=1
  await flushMicrotasks();
  const st1 = h.api.getState();
  // Duplicate trigger for same (1, 1) must coalesce!
  h.api.reconcileCatchUp(st1.currentSelectionGen, st1.currentSseGen);
  assert.equal(fetchCount, 1, 'Same-(selGen, sGen) call must coalesce without second fetch');

  // Superseding reconnect (selGen=1, sGen=2) starts flight 2
  h.api.handleSseOpen();
  await flushMicrotasks();
  assert.equal(fetchCount, 2);

  // Stale flight 1 rejects; its finally MUST leave flight 2's catchUpInFlight=true intact and touch zero banners!
  flight1Def.reject(new Error('stale abort'));
  await flushMicrotasks(10);
  assert.equal(h.api.getState().catchUpInFlight, true, 'Stale finally must not clear superseding catchUpInFlight');
  assert.equal(h.api.getState().catchUpIncomplete, false);

  flight2Def.resolve(jsonResp(200, { events: [msgEv(101, 2, 'ch', 'codex', 'CHAT', 'm101')], lastSeq: 101, lastChannelSeq: 2, hasMore: false }));
  await flushMicrotasks(12);
  assert.equal(h.api.getState().catchUpInFlight, false);
  assert.equal(h.api.getState().verifiedCursorSeq, 101);
}
console.log('[PASS] §6 Case 7: All 9 deterministic C1 / T5-5 / codex P1 gap-free SSE reconciliation traces');

// ── 4. §6 Case 8: Monotonic Thread Rollups (2->3->3->3), Paged Cursor (200/250/251), Direct 51/54 Approval Targets & Draft Isolation ──

// Trace 8.1: Live-before-list (1->3->3) AND Reversed-response non-regression (2->3->3->3) + Auto-mentioned footer
{
  const h = createHarness(async () => jsonResp(200, { threads: [] }));
  await h.api.selectChannel('ch', true);
  // Live-before-list: live operator COMMENT on root 60 before /threads knows root 60
  h.api.handleLiveEvent(msgEv(62, 12, 'ch', 'operator', 'COMMENT', 'Operator comment', { threadSeq: 60, autoMentions: ['codex'] }));
  let e60 = h.api.getState().threadsByRootSeq.get(60);
  assert.equal(h.api.getDisplayedReplyCount(e60), 1);
  assert.equal(e60.hasOperatorAdvice, true, 'Any operator reply sets hasOperatorAdvice=true');

  // Reversed-response trace on root 40: T1 populates {replyCount: 2, lastReplySeq: 45} -> displayed 2
  h.api.mergeServerThreadMeta(40, { threadSeq: 40, replyCount: 2, lastReplySeq: 45, participants: ['alice', 'bob'], hasOperatorAdvice: false });
  assert.equal(h.api.getDisplayedReplyCount(h.api.getState().threadsByRootSeq.get(40)), 2);

  // Live 48 raises displayed count to 3
  h.api.handleLiveEvent(msgEv(48, 9, 'ch', 'operator', 'SUGGESTION', 'Try LIKE prefilter', { threadSeq: 40, autoMentions: ['codex'] }));
  assert.equal(h.api.getDisplayedReplyCount(h.api.getState().threadsByRootSeq.get(40)), 3);

  // Drawer /threads/40 returns {replyCount: 3, lastReplySeq: 48} -> prunes 48, displayed stays 3
  h.api.mergeServerThreadMeta(40, { threadSeq: 40, replyCount: 3, lastReplySeq: 48, participants: ['alice', 'bob', 'operator'], hasOperatorAdvice: true });
  assert.equal(h.api.getDisplayedReplyCount(h.api.getState().threadsByRootSeq.get(40)), 3);
  assert.equal(h.api.getState().threadsByRootSeq.get(40).liveReplySeqsAfterServer.size, 0);

  // Delayed stale T2 /threads arrives with {threadSeq: 40, replyCount: 2, lastReplySeq: 45} (and omits root 60) -> MUST stay 3 and retain root 60!
  h.api.mergeServerThreadMeta(40, { threadSeq: 40, replyCount: 2, lastReplySeq: 45, participants: ['alice', 'bob'], hasOperatorAdvice: false });
  assert.equal(h.api.getDisplayedReplyCount(h.api.getState().threadsByRootSeq.get(40)), 3, 'Delayed /threads must NOT regress 3 -> 2');
  assert.equal(h.api.getState().threadsByRootSeq.has(60), true, 'Root 60 omitted by stale /threads must be retained');
}

// The rollup bar marks an operator note with an icon only, named for hovering and screen readers (#6552, #6555).
{
  const h = createHarness(async (url) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [msgEv(60, 1, 'ch', 'gemini', 'PROPOSAL', 'Plan')]));
    return jsonResp(200, {});
  });
  await h.api.selectChannel('ch', true);
  h.api.handleLiveEvent(msgEv(61, 2, 'ch', 'operator', 'COMMENT', 'Looks fine', { threadSeq: 60 }));
  await flushMicrotasks(10);
  const marks = h.elementsById.get('timelineItems').querySelectorAll('.advice-pill');
  assert.equal(marks.length, 1, 'one mark on the rollup bar of thread 60');
  assert.equal(marks[0].textContent, '', 'no words and no 💡, which marks a Suggestion');
  const icon = marks[0].childNodes[0];
  assert.equal(icon.tagName, 'SVG', 'the mark is a drawn icon');
  assert.equal(icon.getAttribute('fill'), 'currentColor', 'in the purple of the mark');
  assert.equal(icon.getAttribute('aria-hidden'), 'true', 'the label is on the mark, not on the drawing');
  assert.equal(icon.childNodes.length, 3, 'a head, a body and a check mark');
  assert.equal(marks[0].title, 'Operator note in thread');
  assert.equal(marks[0].getAttribute('aria-label'), 'Operator note in thread');
}

// Trace 8.2: Paged Thread Drawer with newer live SSE tail (page 1 ends at 200, metadata through 250, live 251 arrives -> next page uses afterSeq=200!) + switching to shorter thread resets cursor
{
  let seenThreadUrls = [];
  const h = createHarness(async (url) => {
    seenThreadUrls.push(url);
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [
      msgEv(40, 1, 'ch', 'alice', 'PROPOSAL', 'Root 40'),
      msgEv(10, 1, 'ch', 'bob', 'PROPOSAL', 'Short root 10')
    ]));
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/threads/40?afterSeq=0')) {
      return jsonResp(200, {
        channel: 'ch', threadSeq: 40, threadChannelSeq: 1,
        root: msgEv(40, 1, 'ch', 'alice', 'PROPOSAL', 'Root 40'),
        replyCount: 3, participants: ['alice', 'bob'], notifyOnOperatorReply: ['alice', 'bob'],
        hasOperatorAdvice: false, lastReplySeq: 250, lastReplyAt: '2026-12-21T21:00:00Z',
        hasMoreReplies: true,
        replies: [msgEv(200, 2, 'ch', 'bob', 'COMMENT', 'Reply 200', { threadSeq: 40 })]
      });
    }
    if (url.includes('/threads/40?afterSeq=200')) {
      return jsonResp(200, {
        channel: 'ch', threadSeq: 40, threadChannelSeq: 1,
        root: msgEv(40, 1, 'ch', 'alice', 'PROPOSAL', 'Root 40'),
        replyCount: 4, participants: ['alice', 'bob'], notifyOnOperatorReply: ['alice', 'bob'],
        hasOperatorAdvice: false, lastReplySeq: 251, lastReplyAt: '2026-12-21T21:00:00Z',
        hasMoreReplies: false,
        replies: [msgEv(250, 3, 'ch', 'alice', 'COMMENT', 'Reply 250', { threadSeq: 40 })]
      });
    }
    if (url.includes('/threads/10?afterSeq=0')) {
      return jsonResp(200, {
        channel: 'ch', threadSeq: 10, threadChannelSeq: 1,
        root: msgEv(10, 1, 'ch', 'bob', 'PROPOSAL', 'Short root 10'),
        replyCount: 1, participants: ['bob'], notifyOnOperatorReply: ['bob'],
        hasOperatorAdvice: false, lastReplySeq: 15, lastReplyAt: '2026-12-21T21:00:00Z',
        hasMoreReplies: false,
        replies: [msgEv(15, 2, 'ch', 'bob', 'COMMENT', 'Reply 15', { threadSeq: 10 })]
      });
    }
    return jsonResp(200, { events: [], lastSeq: 40, lastChannelSeq: 1, hasMore: false });
  });
  await h.api.selectChannel('ch', true);
  await h.api.openThreadDrawer(40);
  // Live 251 arrives BEFORE clicking Load more replies!
  h.api.handleLiveEvent(msgEv(251, 4, 'ch', 'bob', 'COMMENT', 'Live 251', { threadSeq: 40, autoMentions: ['alice'] }));
  assert.equal(h.api.getState().drawerPagedCursorSeq, 200, 'drawerPagedCursorSeq stays 200 (not 250 or live 251)');
  await h.api.loadMoreThreadReplies();
  assert.ok(seenThreadUrls.some(u => u.includes('/threads/40?afterSeq=200')), 'Next page requested afterSeq=200');
  assert.deepEqual(Array.from(h.api.getState().openThreadRepliesBySeq.keys()).sort((a, b) => a - b), [200, 250, 251]);
  assert.ok(h.elementsById.get('threadRepliesContainer').textContent.includes('Auto-mentioned: @alice'));
  assert.ok(h.elementsById.get('threadNotifyPreview').textContent.includes('Auto-mentions on reply (current members): @alice, @bob'));

  // Switching to shorter thread 10 resets drawerPagedCursorSeq from 250 -> 15!
  await h.api.openThreadDrawer(10);
  assert.equal(h.api.getState().openThreadSeq, 10);
  assert.equal(h.api.getState().drawerPagedCursorSeq, 15);
  assert.deepEqual(Array.from(h.api.getState().openThreadRepliesBySeq.keys()), [15]);
}

// Trace 8.3 & 8.4 & 8.5: Direct replyToSeq on Approve (51) vs Deny (54) in thread 40, root request, ordinary comment, draft isolation & Spoke disable
{
  const postedPayloads = [];
  const send51Def = deferred();
  const root40 = msgEv(40, 1, 'ch', 'coord', 'PERMISSION_REQUEST', 'Root perm req');
  const req51 = msgEv(51, 2, 'ch', 'claude', 'PERMISSION_REQUEST', 'May I run mvn test?', { threadSeq: 40 });
  const req54 = msgEv(54, 3, 'ch', 'codex', 'PERMISSION_REQUEST', 'May I run native build?', { threadSeq: 40 });

  const h = createHarness(async (url, init) => {
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [root40, req51, req54]));
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/threads/40')) {
      return jsonResp(200, {
        channel: 'ch', threadSeq: 40, threadChannelSeq: 1, root: root40,
        replyCount: 2, participants: ['coord', 'claude', 'codex'], notifyOnOperatorReply: ['coord', 'claude', 'codex'],
        hasOperatorAdvice: false, lastReplySeq: 54, lastReplyAt: '2026-12-21T21:00:00Z',
        hasMoreReplies: false, replies: [req51, req54]
      });
    }
    if (url.endsWith('/messages') && init && init.method === 'POST') {
      const parsed = JSON.parse(init.body);
      postedPayloads.push(parsed);
      if (parsed.replyToSeq === 51) return send51Def.promise;
      return jsonResp(200, msgEv(60 + postedPayloads.length, 10, 'ch', 'operator', parsed.kind, parsed.body, {
        threadSeq: 40,
        ...(parsed.replyToSeq !== 40 ? { replyToSeq: parsed.replyToSeq } : {})
      }));
    }
    return jsonResp(200, {});
  });
  await h.api.selectChannel('ch', true);

  // Non-broadcast replies 51 & 54 are hidden from top-level timeline cards, only root 40 renders top-level
  assert.equal(h.elementsById.get('timelineItems').childNodes.length, 1);

  // 1. Click Approve on 51 -> openThreadSeq=40, composerTargetSeq=51, target chip visible
  h.api.clickPermissionAction(req51, true);
  await flushMicrotasks(10);
  assert.equal(h.api.getState().openThreadSeq, 40);
  assert.equal(h.api.getState().composerTargetSeq, 51);
  assert.equal(h.elementsById.get('threadTargetChip').style.display, 'flex');
  assert.ok(h.elementsById.get('threadTargetLabel').textContent.includes('@claude'));
  assert.equal(h.elementsById.get('threadMsgBody').value, 'Approved: ');

  // Start sending approval for 51 (stalls in send51Def), then user immediately clicks Deny on 54 before 51 finishes!
  h.elementsById.get('threadMsgBody').value = 'Approved: go ahead claude';
  const pSend51 = h.api.submitThreadReply();
  // Release busy flag check: while 51 is in flight, user selects Deny on 54 (updates draft & target to 54)
  h.api.clickPermissionAction(req54, false);
  h.elementsById.get('threadMsgBody').value = 'Denied: wait for lock release';
  assert.equal(h.api.getState().composerTargetSeq, 54);

  // Now delayed completion for 51 arrives -> MUST NOT clobber 54's draft or target, MUST release threadSendInFlight!
  send51Def.resolve(jsonResp(200, msgEv(55, 4, 'ch', 'operator', 'DIRECTIVE', 'Approved: go ahead claude', { threadSeq: 40, replyToSeq: 51 })));
  await pSend51;
  assert.equal(h.api.getState().threadSendInFlight, false, 'Busy state released after flight completes');
  assert.equal(h.api.getState().composerTargetSeq, 54, 'Late completion for 51 left target 54 intact');
  assert.equal(h.elementsById.get('threadMsgBody').value, 'Denied: wait for lock release', 'Late completion for 51 left 54 draft intact');

  // Submit Deny on 54 -> posts replyToSeq: 54 and clears matching draft!
  await h.api.submitThreadReply();
  assert.equal(h.api.getState().composerTargetSeq, null);
  assert.equal(h.elementsById.get('threadMsgBody').value, '');

  // Click Approve on root 40 -> submits replyToSeq: 40
  h.api.clickPermissionAction(root40, true);
  assert.equal(h.api.getState().composerTargetSeq, 40);
  assert.equal(h.elementsById.get('threadTargetChip').style.display, 'none', 'Root target needs no nested reply chip');
  await h.api.submitThreadReply();

  // Ordinary root comment submits replyToSeq: 40
  h.api.setThreadKindSelection('COMMENT');
  h.elementsById.get('threadMsgBody').value = 'General thread comment';
  await h.api.submitThreadReply();

  assert.deepEqual(postedPayloads.map(p => ({ kind: p.kind, replyToSeq: p.replyToSeq })), [
    { kind: 'DIRECTIVE', replyToSeq: 51 },
    { kind: 'DIRECTIVE', replyToSeq: 54 },
    { kind: 'DIRECTIVE', replyToSeq: 40 },
    { kind: 'COMMENT', replyToSeq: 40 }
  ]);

  // Spoke disables mutation controls and blocks clickPermissionAction
  h.api.setClusterModeForTest('SPOKE');
  h.api.clickPermissionAction(req51, true);
  assert.equal(h.api.getState().composerTargetSeq, null, 'Spoke ignores Approve/Deny click');
  assert.equal(h.elementsById.get('sendThreadMsgBtn').disabled, true);
}
console.log('[PASS] §6 Case 8: Monotonic rollups (2->3->3->3), paged cursor (200/250/251), direct 51/54 approval targets, draft isolation & Spoke guards');

// ── 5. Round 2 Regression Suite (Codex P1-1, P1-2, P1-3, P2) ──

// 5.1 P1-1a: Drawer-fetched old thread (40) and delayed older live event (39) must NEVER move backward history boundary (500)
{
  const beforeCalls = [];
  const snapEvents = [];
  for (let s = 500; s <= 559; s++) {
    snapEvents.push(msgEv(s, s, 'ch', 'gemini', 'CHAT', 'msg ' + s));
  }
  const h = createHarness(async (url) => {
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', snapEvents));
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/threads/40')) {
      return jsonResp(200, {
        channel: 'ch', threadSeq: 40, threadChannelSeq: 40,
        root: msgEv(40, 40, 'ch', 'alice', 'PROPOSAL', 'Old root 40'),
        replyCount: 1, participants: ['alice', 'bob'], notifyOnOperatorReply: ['alice', 'bob'],
        hasOperatorAdvice: false, lastReplySeq: 45, lastReplyAt: '2026-12-21T20:00:00Z',
        hasMoreReplies: false,
        replies: [msgEv(45, 45, 'ch', 'bob', 'COMMENT', 'Old reply 45', { threadSeq: 40 })]
      });
    }
    if (url.includes('/events?beforeSeq=')) {
      const bSeq = Number(/beforeSeq=(\d+)/.exec(url)[1]);
      beforeCalls.push(bSeq);
      const page = [];
      for (let s = bSeq - 50; s < bSeq; s++) {
        page.push(msgEv(s, s, 'ch', 'claude', 'CHAT', 'msg ' + s));
      }
      return jsonResp(200, { events: page, oldestSeq: bSeq - 50, oldestChannelSeq: bSeq - 50, hasMore: (bSeq - 50) > 1, replicaLocal: false });
    }
    return jsonResp(200, {});
  });
  await h.api.selectChannel('ch', true);
  assert.equal(h.api.getState().historyBoundarySeq, 500);
  assert.equal(h.api.getState().historyHasMoreBefore, true);

  // Open old thread 40 (outside 500..559 window) + inject delayed older live event 39
  await h.api.openThreadDrawer(40);
  assert.equal(h.api.getState().openThreadSeq, 40);
  assert.equal(h.api.getState().eventsBySeq.has(40), false, 'Old drawer root 40 kept out of contiguous timeline');
  assert.equal(h.api.getState().eventsBySeq.has(45), false, 'Old drawer reply 45 kept out of contiguous timeline');
  h.api.handleLiveEvent(msgEv(39, 39, 'ch', 'codex', 'CHAT', 'delayed 39'));
  assert.equal(h.api.getState().historyBoundarySeq, 500, 'Boundary stays 500 despite drawer 40 and delayed live 39');

  // Load earlier history MUST request beforeSeq=500 (not 40 or 39!) so 450..499 are loaded
  await h.api.loadEarlierHistory();
  assert.deepEqual(beforeCalls, [500]);
  assert.equal(h.api.getState().historyBoundarySeq, 450);
  assert.equal(h.api.getState().eventsBySeq.has(499), true, 'Message 499 is reachable');
}

// 5.2 P1-1b: Stalled backward load on channel A must NOT leave channel B stuck in historyLoadingBefore=true
{
  const stallADef = deferred();
  const h = createHarness(async (url) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) return jsonResp(200, snapshotBody('a', [msgEv(200, 10, 'a', 'gemini', 'CHAT', 'a200')]));
    if (url.includes('/api/channels/a/events?beforeSeq=200')) return stallADef.promise;
    if (url.includes('/api/channels/b?')) return jsonResp(200, snapshotBody('b', [msgEv(300, 5, 'b', 'gemini', 'CHAT', 'b300')]));
    if (url.includes('/api/channels/b/events?beforeSeq=300')) {
      return jsonResp(200, { events: [msgEv(299, 4, 'b', 'codex', 'CHAT', 'b299')], oldestSeq: 299, oldestChannelSeq: 4, hasMore: true, replicaLocal: false });
    }
    return jsonResp(200, {});
  });
  await h.api.selectChannel('a', true);
  const pLoadA = h.api.loadEarlierHistory();
  assert.equal(h.api.getState().historyLoadingBefore, true);

  // Switch to channel B while A's backward fetch is stalled
  await h.api.selectChannel('b', true);
  assert.equal(h.api.getState().historyHasMoreBefore, true);
  assert.equal(h.api.getState().historyLoadingBefore, false, 'Selection reset historyLoadingBefore for B');

  // Release A's stalled fetch with old A events; must NOT pollute B or lock B's historyLoadingBefore
  stallADef.resolve(jsonResp(200, { events: [msgEv(199, 9, 'a', 'claude', 'CHAT', 'a199')], oldestSeq: 199, oldestChannelSeq: 9, hasMore: true, replicaLocal: false }));
  await pLoadA;
  assert.equal(h.api.getState().currentChannel, 'b');
  assert.equal(h.api.getState().eventsBySeq.has(199), false, 'Stale backward page from A ignored on B');
  assert.equal(h.api.getState().historyBoundarySeq, 300);
  assert.equal(h.api.getState().historyLoadingBefore, false);

  // B can still load earlier history normally
  await h.api.loadEarlierHistory();
  assert.equal(h.api.getState().eventsBySeq.has(299), true);
  assert.equal(h.api.getState().historyBoundarySeq, 299);
}

// 5.3 P1-2a: Failed/slow channel switch & slow/failed openDoc block wrong-channel and wrong-doc writes
{
  const mutations = [];
  let failB = true;
  const slowDocDef = deferred();
  const h = createHarness(async (url, init) => {
    if (init && init.method && init.method !== 'GET') {
      mutations.push({ method: init.method, url, body: init.body ? JSON.parse(init.body) : null });
    }
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) {
      return jsonResp(200, {
        channel: { name: 'a', coordinatorId: 'gemini', lastEventSeq: 10, lastChannelSeq: 1 },
        members: [{ agentId: 'gemini', role: 'COORDINATOR' }, { agentId: 'codex', role: 'COLLABORATOR' }],
        documents: [
          { name: 'PLAN.md', version: 1, updatedBy: 'gemini' },
          { name: 'designs/slow.md', version: 3, updatedBy: 'codex' },
          { name: 'designs/broken.md', version: 2, updatedBy: 'claude' }
        ],
        recentEvents: [msgEv(10, 1, 'a', 'gemini', 'CHAT', 'hello a')]
      });
    }
    if (url.includes('/api/channels/a/docs?name=PLAN.md')) {
      return jsonResp(200, { summary: { name: 'PLAN.md', version: 1, updatedBy: 'gemini', acl: {} }, content: 'Alpha PLAN v1' });
    }
    if (url.includes('/api/channels/a/docs?name=designs%2Fslow.md')) return slowDocDef.promise;
    if (url.includes('/api/channels/a/docs?name=designs%2Fbroken.md')) return jsonResp(500, { error: 'disk error' });
    if (url.includes('/docs/revisions')) return jsonResp(200, { revisions: [] });
    if (url.includes('/api/channels/b?') && failB) return jsonResp(500, { error: 'B unavailable' });
    return jsonResp(200, {});
  });

  await h.api.selectChannel('a', true);
  await flushMicrotasks(10);
  assert.equal(h.api.getState().loadedDocChannel, 'a');
  assert.equal(h.api.getState().loadedDocName, 'PLAN.md');
  assert.equal(h.elementsById.get('docEditor').value, 'Alpha PLAN v1');

  // Switch to B fails -> A's editor/doc state is synchronously invalidated; zero mutations can reach B!
  await h.api.selectChannel('b', true);
  assert.equal(h.api.getState().snapshotLoaded, false);
  assert.equal(h.api.getState().snapshotFailed, true);
  assert.equal(h.api.getState().loadedDocChannel, null);
  assert.equal(h.elementsById.get('docEditor').value, '');
  assert.equal(h.elementsById.get('saveDocBtn').disabled, true);

  h.elementsById.get('msgBody').value = 'Try msg on failed B';
  await h.api.saveDoc();
  await h.api.sendMainChannelMsg();
  await h.api.makeCoord('codex');
  await h.api.resetMemberSession('codex');
  h.api.openForceReleaseModal('lock-1', 'codex');
  await h.api.submitForceReleaseModal();
  assert.equal(mutations.length, 0, 'Zero mutations permitted on unloaded/failed channel B');

  // Return to A, test slow openDoc and failed openDoc
  await h.api.selectChannel('a', true);
  await flushMicrotasks(10);
  assert.equal(h.elementsById.get('docEditor').value, 'Alpha PLAN v1');

  const pSlow = h.api.openDoc('designs/slow.md', true);
  assert.equal(h.api.getState().docLoading, true);
  assert.equal(h.api.getState().loadedDocName, null);
  assert.equal(h.elementsById.get('docEditor').value, '', 'Previous doc content cleared while new doc loads');
  assert.equal(h.elementsById.get('saveDocBtn').disabled, true);
  await h.api.saveDoc();
  assert.equal(mutations.length, 0, 'Save blocked while openDoc is slow/in-flight');

  // Switch to a failing doc; stale slowDoc resolution afterwards is ignored and failed doc cannot be saved
  await h.api.openDoc('designs/broken.md', true);
  slowDocDef.resolve(jsonResp(200, { summary: { name: 'designs/slow.md', version: 3, updatedBy: 'codex', acl: {} }, content: 'Slow doc' }));
  await pSlow;
  assert.equal(h.api.getState().docLoadFailed, true);
  assert.equal(h.api.getState().loadedDocName, null);
  assert.equal(h.elementsById.get('saveDocBtn').disabled, true);
  await h.api.saveDoc();
  assert.equal(mutations.length, 0, 'Save blocked after openDoc failure');
}

// 5.4 P1-2b: Reselecting active dirty doc preserves draft; editing draft while PUT is pending retains newer text & rebases version
{
  const putPayloads = [];
  const put1Def = deferred();
  let serverVersion = 1;
  let serverContent = 'Initial v1';
  const h = createHarness(async (url, init) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) {
      return jsonResp(200, {
        channel: { name: 'a', coordinatorId: 'gemini', lastEventSeq: 1, lastChannelSeq: 1 },
        members: [{ agentId: 'gemini', role: 'COORDINATOR' }],
        documents: [{ name: 'PLAN.md', version: serverVersion, updatedBy: 'operator' }],
        recentEvents: [msgEv(1, 1, 'a', 'gemini', 'CHAT', 'init')]
      });
    }
    if (url.includes('/api/channels/a/docs?name=PLAN.md')) {
      return jsonResp(200, { summary: { name: 'PLAN.md', version: serverVersion, updatedBy: 'operator', acl: {} }, content: serverContent });
    }
    if (url.endsWith('/api/channels/a/docs') && (!init || !init.method || init.method === 'GET')) {
      return jsonResp(200, [{ name: 'PLAN.md', version: serverVersion, updatedBy: 'operator' }]);
    }
    if (url.endsWith('/api/channels/a/docs') && init && init.method === 'PUT') {
      const body = JSON.parse(init.body);
      putPayloads.push(body);
      if (putPayloads.length === 1) return put1Def.promise;
      serverVersion = body.expectedVersion + 1;
      serverContent = body.content;
      return jsonResp(200, { name: 'PLAN.md', version: serverVersion, updatedBy: 'operator', acl: {} });
    }
    if (url.includes('/docs/revisions')) return jsonResp(200, { revisions: [] });
    return jsonResp(200, {});
  });

  await h.api.selectChannel('a', true);
  await flushMicrotasks(10);
  assert.equal(h.elementsById.get('docEditor').value, 'Initial v1');

  // Edit draft and reselect the already-active document PLAN.md -> MUST preserve dirty draft!
  h.elementsById.get('docEditor').value = 'Draft v2';
  await h.api.requestOpenDoc('PLAN.md');
  assert.equal(h.elementsById.get('docEditor').value, 'Draft v2', 'Reselecting current dirty doc preserved draft');
  assert.equal(h.api.getState().editorDirty, true);

  // Start PUT #1 with 'Draft v2' (expectedVersion: 1), then keep typing 'Draft v3 newer' while PUT #1 is pending!
  const pSave1 = h.api.saveDoc();
  h.elementsById.get('docEditor').value = 'Draft v3 newer';
  serverVersion = 2;
  serverContent = 'Draft v2';
  put1Def.resolve(jsonResp(200, { name: 'PLAN.md', version: 2, updatedBy: 'operator', acl: {} }));
  await pSave1;

  assert.equal(h.elementsById.get('docEditor').value, 'Draft v3 newer', 'Newer edits made during pending PUT retained');
  assert.equal(h.api.getState().editorDirty, true, 'Dirty flag stays true for unsaved v3 edits');
  assert.equal(h.api.getState().currentDocVersion, 2, 'Acknowledged v2 becomes new expectedVersion base');

  // Saving again submits 'Draft v3 newer' against expectedVersion: 2 and cleanly clears dirty
  await h.api.saveDoc();
  assert.deepEqual(putPayloads.map(p => ({ content: p.content, expectedVersion: p.expectedVersion })), [
    { content: 'Draft v2', expectedVersion: 1 },
    { content: 'Draft v3 newer', expectedVersion: 2 }
  ]);
  assert.equal(h.api.getState().editorDirty, false);
  assert.equal(h.api.getState().currentDocVersion, 3);
}

// 5.5 P1-2c: Main composer draft ownership across channel switches, delayed success/failure & duplicate-send prevention
{
  const sentPosts = [];
  const postADef = deferred();
  const postAFailDef = deferred();
  let callIdx = 0;
  const h = createHarness(async (url, init) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) return jsonResp(200, snapshotBody('a', [msgEv(10, 1, 'a', 'gemini', 'CHAT', 'a10')]));
    if (url.includes('/api/channels/b?')) return jsonResp(200, snapshotBody('b', [msgEv(20, 1, 'b', 'gemini', 'CHAT', 'b20')]));
    if (url.endsWith('/messages') && init && init.method === 'POST') {
      callIdx++;
      sentPosts.push({ url, body: JSON.parse(init.body) });
      if (callIdx === 1) return postADef.promise;
      if (callIdx === 2) return postAFailDef.promise;
      return jsonResp(200, msgEv(99, 2, 'b', 'operator', 'DIRECTIVE', 'ok'));
    }
    return jsonResp(200, {});
  });

  await h.api.selectChannel('a', true);
  h.elementsById.get('msgKind').value = 'DIRECTIVE';
  h.elementsById.get('msgSubject').value = 'Subj A';
  h.elementsById.get('msgBody').value = 'Hello A';

  const pSendA1 = h.api.sendMainChannelMsg();
  assert.equal(h.api.getState().mainSendInFlight, true);
  // Duplicate call while in flight must be ignored
  await h.api.sendMainChannelMsg();
  assert.equal(sentPosts.length, 1, 'Duplicate main send blocked while in flight');

  // Switch to B and type a new draft before A's send completes
  await h.api.selectChannel('b', true);
  h.elementsById.get('msgSubject').value = 'Subj B';
  h.elementsById.get('msgBody').value = 'Newer draft in B';

  postADef.resolve(jsonResp(200, msgEv(11, 2, 'a', 'operator', 'DIRECTIVE', 'Hello A')));
  await pSendA1;
  assert.equal(h.elementsById.get('msgBody').value, 'Newer draft in B', 'Delayed A send completion did NOT erase B draft');
  assert.equal(h.elementsById.get('msgSubject').value, 'Subj B', 'Delayed A send completion did NOT erase B subject');

  // Switch back to A, start failing send #2, switch to B, reject A's send -> no error shown on B
  await h.api.selectChannel('a', true);
  h.elementsById.get('msgBody').value = 'Will fail on A';
  const pSendA2 = h.api.sendMainChannelMsg();
  await h.api.selectChannel('b', true);
  h.elementsById.get('msgBody').value = 'Clean B draft';
  postAFailDef.reject(new Error('Hub timeout on A'));
  await pSendA2;
  assert.equal(h.elementsById.get('mainComposerErr').textContent, '', 'Stale send error from A suppressed on B');
  assert.equal(h.elementsById.get('msgBody').value, 'Clean B draft');
}

// 5.5b #6363: a new message is a Directive or a Suggestion, and nothing else is sent
{
  const sentPosts = [];
  const h = createHarness(async (url, init) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) return jsonResp(200, snapshotBody('a', [msgEv(10, 1, 'a', 'gemini', 'ADVICE', 'old advice')]));
    if (url.endsWith('/messages') && init && init.method === 'POST') {
      sentPosts.push(JSON.parse(init.body));
      return jsonResp(200, msgEv(90 + sentPosts.length, 1 + sentPosts.length, 'a', 'operator', 'DIRECTIVE', 'ok'));
    }
    return jsonResp(200, {});
  });
  await h.api.selectChannel('a', true);
  h.elementsById.get('msgBody').value = 'Plain';
  await h.api.sendMainChannelMsg();
  h.api.setMainKindSelection('SUGGESTION');
  assert.equal(h.elementsById.get('msgKind').value, 'SUGGESTION');
  h.api.setMainKindSelection('CHAT');
  assert.equal(h.elementsById.get('msgKind').value, 'SUGGESTION', 'A kind that is not offered becomes a Suggestion');
  h.elementsById.get('msgBody').value = 'Consider this';
  await h.api.sendMainChannelMsg();
  h.api.setMainKindSelection('DIRECTIVE');
  h.elementsById.get('msgBody').value = 'Do this';
  await h.api.sendMainChannelMsg();
  // Whatever sets the field, only an offered kind leaves the console.
  h.elementsById.get('msgKind').value = 'BLOCKER';
  h.elementsById.get('msgBody').value = 'Stop';
  await h.api.sendMainChannelMsg();
  assert.deepEqual(sentPosts.map(p => p.kind), ['DIRECTIVE', 'SUGGESTION', 'DIRECTIVE', 'SUGGESTION'], 'Directive is the default');
  h.api.setThreadKindSelection('ADVICE');
  assert.equal(h.api.getState().threadSelectedKind, 'SUGGESTION', 'A thread reply never offers Advice');
  h.api.setThreadKindSelection('DECISION');
  assert.equal(h.api.getState().threadSelectedKind, 'DECISION');
}

// 5.6 P1-3: Approve/Deny resets broadcast checkbox across threads AND within the same thread unless explicitly opted in on that draft
{
  const payloads = [];
  const root40 = msgEv(40, 1, 'ch', 'alice', 'PROPOSAL', 'Thread 40');
  const root60 = msgEv(60, 2, 'ch', 'bob', 'PROPOSAL', 'Thread 60');
  const req61 = msgEv(61, 3, 'ch', 'claude', 'PERMISSION_REQUEST', 'Run tests?', { threadSeq: 60 });
  const req62 = msgEv(62, 4, 'ch', 'codex', 'PERMISSION_REQUEST', 'Run package?', { threadSeq: 60 });

  const h = createHarness(async (url, init) => {
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [root40, root60, req61, req62]));
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/threads/40')) {
      return jsonResp(200, { channel: 'ch', threadSeq: 40, threadChannelSeq: 1, root: root40, replyCount: 0, participants: ['alice'], notifyOnOperatorReply: ['alice'], hasOperatorAdvice: false, lastReplySeq: 0, lastReplyAt: '', hasMoreReplies: false, replies: [] });
    }
    if (url.includes('/threads/60')) {
      return jsonResp(200, { channel: 'ch', threadSeq: 60, threadChannelSeq: 2, root: root60, replyCount: 2, participants: ['bob', 'claude', 'codex'], notifyOnOperatorReply: ['bob', 'claude', 'codex'], hasOperatorAdvice: false, lastReplySeq: 62, lastReplyAt: '', hasMoreReplies: false, replies: [req61, req62] });
    }
    if (url.endsWith('/messages') && init && init.method === 'POST') {
      const p = JSON.parse(init.body);
      payloads.push(p);
      return jsonResp(200, msgEv(70 + payloads.length, 10, 'ch', 'operator', p.kind, p.body, { threadSeq: 60, replyToSeq: p.replyToSeq, broadcast: p.broadcast }));
    }
    return jsonResp(200, {});
  });

  await h.api.selectChannel('ch', true);
  await h.api.openThreadDrawer(40);
  h.elementsById.get('threadBroadcastChk').checked = true;

  // Approve 61 under root 60 -> MUST reset broadcast checkbox to false!
  h.api.clickPermissionAction(req61, true);
  await flushMicrotasks(8);
  assert.equal(h.elementsById.get('threadBroadcastChk').checked, false, 'Broadcast reset on cross-thread Approve');
  await h.api.submitThreadReply();

  // Check broadcast in thread 60, then click Deny on sibling request 62 in same thread 60 -> MUST reset to false!
  h.elementsById.get('threadBroadcastChk').checked = true;
  h.api.clickPermissionAction(req62, false);
  assert.equal(h.elementsById.get('threadBroadcastChk').checked, false, 'Broadcast reset on same-thread Deny');
  await h.api.submitThreadReply();

  // Now click Approve on 62 and deliberately opt in to broadcast=true on this draft
  h.api.clickPermissionAction(req62, true);
  assert.equal(h.elementsById.get('threadBroadcastChk').checked, false);
  h.elementsById.get('threadBroadcastChk').checked = true;
  await h.api.submitThreadReply();

  assert.deepEqual(payloads.map(p => ({ replyToSeq: p.replyToSeq, broadcast: p.broadcast })), [
    { replyToSeq: 61, broadcast: false },
    { replyToSeq: 62, broadcast: false },
    { replyToSeq: 62, broadcast: true }
  ]);
}

// 5.7 P2: Interactive Markdown controls (.doc-chip, .copy-btn) work both BEFORE and AFTER docPreviewCache & messageRenderCache hits
{
  const openedDocs = [];
  const h = createHarness(async (url) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) {
      return jsonResp(200, {
        channel: { name: 'a', coordinatorId: 'gemini', lastEventSeq: 10, lastChannelSeq: 1 },
        members: [{ agentId: 'gemini', role: 'COORDINATOR' }, { agentId: 'codex', role: 'COLLABORATOR' }],
        documents: [
          { name: 'PLAN.md', version: 1, updatedBy: 'gemini' },
          { name: 'designs/tt-5.md', version: 8, updatedBy: 'gemini-macos' }
        ],
        recentEvents: [msgEv(10, 1, 'a', 'gemini', 'CHAT', 'Check `designs/tt-5.md` and ```js\nconst ok = 1;\n```', {}, ['codex'])]
      });
    }
    if (url.includes('/docs?name=PLAN.md')) {
      openedDocs.push('PLAN.md');
      return jsonResp(200, { summary: { name: 'PLAN.md', version: 1, updatedBy: 'gemini', acl: {} }, content: 'See `designs/tt-5.md` for details.' });
    }
    if (url.includes('/docs?name=designs%2Ftt-5.md')) {
      openedDocs.push('designs/tt-5.md');
      return jsonResp(200, { summary: { name: 'designs/tt-5.md', version: 8, updatedBy: 'gemini-macos', acl: {} }, content: '# Design v8\nBack to `PLAN.md`.' });
    }
    if (url.includes('/docs/revisions')) return jsonResp(200, { revisions: [] });
    return jsonResp(200, {});
  });

  await h.api.selectChannel('a', true);
  await flushMicrotasks(12);
  assert.equal(h.api.getState().currentDoc, 'PLAN.md');

  // 1. Before cache hit on PLAN.md preview: click .doc-chip for designs/tt-5.md -> opens designs/tt-5.md
  const chipMiss = h.elementsById.get('docPreviewBox').querySelector('.doc-chip');
  assert.ok(chipMiss, 'Expected .doc-chip on initial preview render');
  chipMiss.click();
  await flushMicrotasks(12);
  assert.equal(h.api.getState().currentDoc, 'designs/tt-5.md', 'Doc chip opened designs/tt-5.md on initial render');

  // Return to PLAN.md -> hits docPreviewCache! Click .doc-chip on cloned cached preview -> MUST still open designs/tt-5.md!
  await h.api.requestOpenDoc('PLAN.md');
  await flushMicrotasks(12);
  assert.equal(h.api.getState().currentDoc, 'PLAN.md');
  assert.ok(h.api.getState().docPreviewCacheSize >= 2, 'Both docs cached in docPreviewCache');
  const chipHit = h.elementsById.get('docPreviewBox').querySelector('.doc-chip');
  assert.ok(chipHit, 'Expected .doc-chip on cached preview render');
  chipHit.click();
  await flushMicrotasks(12);
  assert.equal(h.api.getState().currentDoc, 'designs/tt-5.md', 'Doc chip STILL opens designs/tt-5.md after docPreviewCache hit');

  // 2. Message render cache hit: switch back to PLAN.md, re-render cached message event 10 -> click .doc-chip & .copy-btn on cached clone!
  await h.api.requestOpenDoc('PLAN.md');
  await flushMicrotasks(12);
  const ev10 = h.api.getState().eventsBySeq.get(10);
  const cachedMsgClone = h.api.renderCachedEventMarkdown(ev10);
  assert.ok(h.api.getState().messageRenderCacheSize >= 1);
  const msgChip = cachedMsgClone.querySelector('.doc-chip');
  assert.ok(msgChip, 'Expected .doc-chip in cached message clone');
  msgChip.click();
  await flushMicrotasks(12);
  assert.equal(h.api.getState().currentDoc, 'designs/tt-5.md', 'Cached message .doc-chip opened designs/tt-5.md');

  const copyBtn = cachedMsgClone.querySelector('.copy-btn');
  assert.ok(copyBtn, 'Expected .copy-btn in cached message clone');
  copyBtn.click();
  await flushMicrotasks(4);
  assert.equal(copyBtn.textContent, 'Copied', 'Cached message .copy-btn listener fired after clone');
}

// 5.8 C-1a: Sending an approval resets composer kind back to COMMENT so follow-up remarks do NOT go out as DIRECTIVE
{
  const payloads = [];
  const root60 = msgEv(60, 1, 'ch', 'bob', 'PROPOSAL', 'Thread 60');
  const req61 = msgEv(61, 2, 'ch', 'claude', 'PERMISSION_REQUEST', 'Run verify?', { threadSeq: 60 });

  const h = createHarness(async (url, init) => {
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [root60, req61]));
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/threads/60')) {
      return jsonResp(200, {
        channel: 'ch', threadSeq: 60, threadChannelSeq: 1, root: root60,
        replyCount: 1, participants: ['bob', 'claude'], notifyOnOperatorReply: ['bob', 'claude'],
        hasOperatorAdvice: false, lastReplySeq: 61, lastReplyAt: '', hasMoreReplies: false, replies: [req61]
      });
    }
    if (url.endsWith('/messages') && init && init.method === 'POST') {
      const p = JSON.parse(init.body);
      payloads.push(p);
      return jsonResp(200, msgEv(70 + payloads.length, 5, 'ch', 'operator', p.kind, p.body, { threadSeq: 60, replyToSeq: p.replyToSeq, broadcast: p.broadcast }));
    }
    return jsonResp(200, {});
  });

  await h.api.selectChannel('ch', true);
  assert.equal(h.api.getState().threadSelectedKind, 'COMMENT', 'Initial thread composer default kind is COMMENT');

  await h.api.clickPermissionAction(req61, true);
  assert.equal(h.api.getState().threadSelectedKind, 'DIRECTIVE');
  h.elementsById.get('threadMsgBody').value = 'Approved: go ahead';
  await h.api.submitThreadReply();

  // After sending approval, composer MUST reset back to COMMENT, broadcast=false, target=null!
  assert.equal(h.api.getState().threadSelectedKind, 'COMMENT', 'Composer kind reset to COMMENT after approval send');
  assert.equal(h.api.getState().composerTargetSeq, null);
  assert.equal(h.elementsById.get('threadBroadcastChk').checked, false);

  // Ordinary follow-up in the same open drawer goes out as COMMENT targeting root 60
  h.elementsById.get('threadMsgBody').value = 'Thanks for checking first!';
  await h.api.submitThreadReply();

  assert.deepEqual(payloads, [
    { kind: 'DIRECTIVE', body: 'Approved: go ahead', replyToSeq: 61, broadcast: false },
    { kind: 'COMMENT', body: 'Thanks for checking first!', replyToSeq: 60, broadcast: false }
  ]);
}

// 5.9 C-1b: Approve/Deny asks before replacing a half-written unsent comment in the thread reply box
{
  const root40 = msgEv(40, 1, 'ch', 'alice', 'PROPOSAL', 'Thread 40');
  const root60 = msgEv(60, 2, 'ch', 'bob', 'PROPOSAL', 'Thread 60');
  const req61 = msgEv(61, 3, 'ch', 'claude', 'PERMISSION_REQUEST', 'Run tests?', { threadSeq: 60 });

  const h = createHarness(async (url) => {
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, snapshotBody('ch', [root40, root60, req61]));
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/threads/40')) {
      return jsonResp(200, { channel: 'ch', threadSeq: 40, threadChannelSeq: 1, root: root40, replyCount: 0, participants: ['alice'], notifyOnOperatorReply: ['alice'], hasOperatorAdvice: false, lastReplySeq: 0, lastReplyAt: '', hasMoreReplies: false, replies: [] });
    }
    if (url.includes('/threads/60')) {
      return jsonResp(200, { channel: 'ch', threadSeq: 60, threadChannelSeq: 2, root: root60, replyCount: 1, participants: ['bob', 'claude'], notifyOnOperatorReply: ['bob', 'claude'], hasOperatorAdvice: false, lastReplySeq: 61, lastReplyAt: '', hasMoreReplies: false, replies: [req61] });
    }
    return jsonResp(200, {});
  });

  h.api.bindUiEvents();
  await h.api.selectChannel('ch', true);
  await h.api.openThreadDrawer(40);
  h.elementsById.get('threadMsgBody').value = 'Half-written comment for thread 40';
  h.elementsById.get('threadBroadcastChk').checked = true;

  // 1. Click Approve on req61 -> opens confirmActionDialog WITHOUT overwriting draft; Cancel preserves everything!
  const pCancel = h.api.clickPermissionAction(req61, true);
  assert.equal(h.elementsById.get('confirmActionDialog').open, true, 'Confirm dialog shown before overwriting draft');
  assert.equal(h.api.getState().openThreadSeq, 40, 'Thread 40 remains open while awaiting confirmation');
  assert.equal(h.elementsById.get('threadMsgBody').value, 'Half-written comment for thread 40');
  h.elementsById.get('confirmDialogCancelBtn').click();
  await pCancel;
  assert.equal(h.api.getState().openThreadSeq, 40);
  assert.equal(h.api.getState().threadSelectedKind, 'COMMENT');
  assert.equal(h.elementsById.get('threadMsgBody').value, 'Half-written comment for thread 40');

  // 2. Click Approve on req61 again -> Confirm OK replaces draft cleanly and resets broadcast=false
  const pConfirm = h.api.clickPermissionAction(req61, true);
  assert.equal(h.elementsById.get('confirmActionDialog').open, true);
  h.elementsById.get('confirmDialogOkBtn').click();
  await pConfirm;
  assert.equal(h.api.getState().openThreadSeq, 60);
  assert.equal(h.api.getState().composerTargetSeq, 61);
  assert.equal(h.api.getState().threadSelectedKind, 'DIRECTIVE');
  assert.equal(h.elementsById.get('threadBroadcastChk').checked, false);
  assert.equal(h.elementsById.get('threadMsgBody').value, 'Approved: ');
}

// 5.10 C-3: O(N) linear-time Markdown bounds on 64,000 '[' / '(' lines & 3,500-char unmatched delimiters + messageRenderCache hits with docs present
{
  const h = createHarness(async () => jsonResp(200, {}));
  h.api.bumpRenderContextIfChanged(['codex', 'claude'], ['PLAN.md', 'designs/tt-5-slack-web-workspace.md']);

  const t0 = performance.now();
  const outBrackets64k = h.api.renderMarkdown('['.repeat(64000), { mode: 'message', mentions: [] });
  const outParens64k = h.api.renderMarkdown('('.repeat(64000), { mode: 'message', mentions: [] });
  const outSub4k = h.api.renderMarkdown(
    'line1 ' + '['.repeat(3500) + '\n\n'
    + 'line2 ' + '('.repeat(3500) + '\n\n'
    + 'line3 ' + '*a '.repeat(1150) + '\n\n'
    + 'line4 ~~a ' + '~'.repeat(3500) + '\n\n'
    + 'line5 `' + 'x'.repeat(3500),
    { mode: 'document' }
  );
  const elapsedMs = performance.now() - t0;

  assert.equal(outBrackets64k.textContent.length, 64000);
  assert.equal(outParens64k.textContent.length, 64000);
  assert.ok(outSub4k.textContent.length >= 17000);
  assert.ok(elapsedMs < 2000, `Expected linear-time Markdown rendering (< 2000ms, down from 44,000ms), actual=${elapsedMs.toFixed(1)}ms`);

  // Verify messageRenderCache hits even when knownDocNames is non-empty!
  const evLong = msgEv(888, 1, 'ch', 'claude', 'CHAT', 'Check `PLAN.md` and ' + '['.repeat(3500), {}, []);
  h.api.renderCachedEventMarkdown(evLong);
  assert.equal(h.api.getState().messageRenderCacheSize, 1);
  const tCache0 = performance.now();
  for (let k = 0; k < 50; k++) {
    const cloned = h.api.renderCachedEventMarkdown(evLong);
    assert.equal(cloned.querySelectorAll('.doc-chip').length, 1);
  }
  const cacheElapsedMs = performance.now() - tCache0;
  assert.ok(cacheElapsedMs < 2000, `50 cached message re-renders with PLAN.md present must be fast (< 2000ms), actual=${cacheElapsedMs.toFixed(1)}ms`);
}

// 5.11 C-4: Locks poll reschedules when channel changes mid-flight (success & error) and selectChannel clears stale lockCards
{
  const locksADef = deferred();
  const locksAFailDef = deferred();
  let aLocksCall = 0;
  const h = createHarness(async (url) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) return jsonResp(200, snapshotBody('a', [msgEv(10, 1, 'a', 'gemini', 'CHAT', 'a10')]));
    if (url.includes('/api/channels/b?')) return jsonResp(200, snapshotBody('b', [msgEv(20, 1, 'b', 'gemini', 'CHAT', 'b20')]));
    if (url.includes('/api/channels/a/locks')) {
      aLocksCall++;
      if (aLocksCall === 1) {
        return jsonResp(200, {
          locks: [{ lockKey: 'build:win', ownerAgentId: 'codex', ownerNodeId: 'win', remainingSeconds: 120, purpose: 'mvn test', waiters: [] }],
          locksAvailable: true, serverTime: '2026-12-21T22:00:00Z', note: ''
        });
      }
      if (aLocksCall === 2) return locksADef.promise;
      return locksAFailDef.promise;
    }
    if (url.includes('/api/channels/b/locks')) {
      return jsonResp(200, { locks: [], locksAvailable: true, serverTime: '2026-12-21T22:00:00Z', note: '' });
    }
    return jsonResp(200, {});
  });

  await h.api.selectChannel('a', true);
  await h.api.runLocksPollTick();
  assert.equal(h.api.getState().lockCardsSize, 1, 'Lock card rendered on channel A');

  // Start mid-flight locks poll #2 on A, then switch to B before it resolves
  const pTick2 = h.api.runLocksPollTick();
  await h.api.selectChannel('b', true);
  assert.equal(h.api.getState().lockCardsSize, 0, 'Stale lock cards from A cleared synchronously on switch to B');

  locksADef.resolve(jsonResp(200, {
    locks: [{ lockKey: 'build:win', ownerAgentId: 'codex', ownerNodeId: 'win', remainingSeconds: 90, purpose: 'mvn test', waiters: [] }],
    locksAvailable: true, serverTime: '2026-12-21T22:00:30Z', note: ''
  }));
  await pTick2;
  assert.equal(h.api.getState().lockCardsSize, 0, 'Stale locks response from A did NOT repopulate B');
  assert.equal(h.api.getState().hasLocksPollTimer, true, 'Locks poll rescheduled after stale mid-switch return');

  // Same check when mid-flight locks poll rejects after channel switch
  await h.api.selectChannel('a', true);
  const pTick3 = h.api.runLocksPollTick();
  await h.api.selectChannel('b', true);
  locksAFailDef.reject(new Error('network blip'));
  await pTick3;
  assert.equal(h.api.getState().hasLocksPollTimer, true, 'Locks poll rescheduled after stale mid-switch error');
}

// 5.12 R-1: Same-channel "Reload channel" preserves unsaved document draft (even across failed reload & remote bump) AND open thread reply draft
{
  let failReloadOnce = false;
  let serverPlanVer = 1;
  const savedPuts = [];
  const sentReplies = [];
  const root60 = msgEv(60, 1, 'a', 'bob', 'PROPOSAL', 'Root 60');
  const req61 = msgEv(61, 2, 'a', 'claude', 'PERMISSION_REQUEST', 'Proceed?', { threadSeq: 60 });

  const h = createHarness(async (url, init) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) {
      if (failReloadOnce) return jsonResp(503, { error: 'restarting' });
      return jsonResp(200, {
        channel: { name: 'a', coordinatorId: 'gemini', lastEventSeq: 61, lastChannelSeq: 2 },
        members: [{ agentId: 'gemini', role: 'COORDINATOR' }, { agentId: 'claude', role: 'COLLABORATOR' }],
        documents: [{ name: 'PLAN.md', version: serverPlanVer, updatedBy: 'gemini' }],
        recentEvents: [root60, req61]
      });
    }
    if (url.includes('/api/channels/b?')) {
      return jsonResp(200, snapshotBody('b', [msgEv(90, 1, 'b', 'gemini', 'CHAT', 'b90')]));
    }
    if (url.includes('/api/channels/a/docs?name=PLAN.md')) {
      return jsonResp(200, { summary: { name: 'PLAN.md', version: serverPlanVer, updatedBy: 'gemini', acl: {} }, content: 'Server PLAN v' + serverPlanVer });
    }
    if (url.endsWith('/api/channels/a/docs') && (!init || !init.method || init.method === 'GET')) {
      return jsonResp(200, [{ name: 'PLAN.md', version: serverPlanVer, updatedBy: 'gemini' }]);
    }
    if (url.endsWith('/api/channels/a/docs') && init && init.method === 'PUT') {
      const p = JSON.parse(init.body);
      savedPuts.push(p);
      serverPlanVer = p.expectedVersion + 1;
      return jsonResp(200, { name: 'PLAN.md', version: serverPlanVer, updatedBy: 'operator', acl: {} });
    }
    if (url.includes('/threads/60')) {
      return jsonResp(200, {
        channel: 'a', threadSeq: 60, threadChannelSeq: 1, root: root60,
        replyCount: 1, participants: ['bob', 'claude'], notifyOnOperatorReply: ['bob', 'claude'],
        hasOperatorAdvice: false, lastReplySeq: 61, lastReplyAt: '', hasMoreReplies: false, replies: [req61]
      });
    }
    if (url.endsWith('/api/channels/a/messages') && init && init.method === 'POST') {
      const p = JSON.parse(init.body);
      sentReplies.push(p);
      return jsonResp(200, msgEv(80, 3, 'a', 'operator', p.kind, p.body, { threadSeq: 60, replyToSeq: p.replyToSeq, broadcast: p.broadcast }));
    }
    if (url.includes('/docs/revisions')) return jsonResp(200, { revisions: [] });
    return jsonResp(200, {});
  });

  h.api.bindUiEvents();
  await h.api.selectChannel('a', true);
  await flushMicrotasks(12);
  assert.equal(h.elementsById.get('docEditor').value, 'Server PLAN v1');

  // Operator edits PLAN.md AND starts an unsent reply in thread 60
  h.elementsById.get('docEditor').value = 'Operator unsaved WIP draft';
  h.elementsById.get('docSummary').value = 'WIP summary';
  // Advice is no longer offered: such a draft becomes a Suggestion, never something stronger.
  await h.api.openThreadDrawer(60, { defaultKind: 'ADVICE' });
  h.elementsById.get('threadMsgBody').value = 'Hold on, server is restarting';
  h.elementsById.get('threadBroadcastChk').checked = true;

  // 1. Click "Reload channel" while server is temporarily down (503) -> draft survives and save is blocked while down
  failReloadOnce = true;
  h.elementsById.get('reloadChannelBtn').click();
  await flushMicrotasks(12);
  assert.equal(h.api.getState().snapshotFailed, true);
  assert.equal(h.elementsById.get('docEditor').value, 'Operator unsaved WIP draft', 'Draft survives failed same-channel reload');
  assert.equal(h.api.getState().editorDirty, true);
  assert.equal(h.elementsById.get('threadMsgBody').value, 'Hold on, server is restarting', 'Thread draft survives failed reload');
  await h.api.saveDoc();
  assert.equal(savedPuts.length, 0, 'Save blocked while same-channel reload is in failed state');

  // 2. Server comes back (with PLAN.md bumped to v2 during restart!) and operator clicks "Reload" on snapshotFailBanner
  failReloadOnce = false;
  serverPlanVer = 2;
  h.elementsById.get('retrySnapshotBtn').click();
  await flushMicrotasks(16);
  assert.equal(h.api.getState().snapshotLoaded, true);
  assert.equal(h.elementsById.get('confirmActionDialog').open, false, 'Same-channel reload did not interrupt with discard modal');
  assert.equal(h.elementsById.get('docEditor').value, 'Operator unsaved WIP draft', 'Document draft preserved after same-channel reload');
  assert.equal(h.elementsById.get('docSummary').value, 'WIP summary');
  assert.equal(h.api.getState().editorDirty, true);
  assert.equal(h.api.getState().remoteDocVersion, 2, 'Conflict banner sees new server v2 while keeping base v1 draft');
  assert.equal(h.elementsById.get('docConflictBanner').style.display, 'block');

  // Thread drawer & draft also survived same-channel reload and can be submitted immediately
  assert.equal(h.api.getState().openThreadSeq, 60);
  assert.equal(h.api.getState().threadSelectedKind, 'SUGGESTION');
  assert.equal(h.elementsById.get('threadBroadcastChk').checked, true);
  assert.equal(h.elementsById.get('threadMsgBody').value, 'Hold on, server is restarting');
  await h.api.submitThreadReply();
  assert.deepEqual(sentReplies, [{ kind: 'SUGGESTION', body: 'Hold on, server is restarting', replyToSeq: 60, broadcast: true }]);

  // Rebase draft onto v2 via conflict banner button or save after rebasing -> succeeds cleanly!
  const rebaseBtn = h.elementsById.get('docConflictBanner').querySelectorAll('button')[1];
  rebaseBtn.click();
  await h.api.saveDoc();
  assert.deepEqual(savedPuts, [{ name: 'PLAN.md', content: 'Operator unsaved WIP draft', expectedVersion: 2, summary: 'WIP summary' }]);
  assert.equal(h.api.getState().editorDirty, false);

  // 3. Cross-channel switch (a -> b) with unsent thread reply asks before discarding
  h.elementsById.get('threadMsgBody').value = 'Unsent reply before switching to b';
  const pSwitchB = h.api.selectChannel('b', false);
  assert.equal(h.elementsById.get('confirmActionDialog').open, true, 'Cross-channel switch prompts before discarding unsent thread reply');
  h.elementsById.get('confirmDialogCancelBtn').click();
  await pSwitchB;
  assert.equal(h.api.getState().currentChannel, 'a');
  assert.equal(h.elementsById.get('threadMsgBody').value, 'Unsent reply before switching to b');
}

// 5.13 R2 (Codex): Both explicit discard buttons (discardDraftBtn & conflict Reload v2) replace unchanged dirty draft, preserve newer mid-GET edits, and retain draft on failed GET
{
  let mode = 'immediate';
  let delayedGetDef = null;
  let serverVer = 1;
  let serverBody = 'v1 initial text';

  const h = createHarness(async (url) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) {
      return jsonResp(200, {
        channel: { name: 'a', coordinatorId: 'gemini', lastEventSeq: 10, lastChannelSeq: 1 },
        members: [{ agentId: 'gemini', role: 'COORDINATOR' }],
        documents: [{ name: 'PLAN.md', version: serverVer, updatedBy: 'gemini' }],
        recentEvents: [msgEv(10, 1, 'a', 'gemini', 'CHAT', 'init')]
      });
    }
    if (url.includes('/api/channels/a/docs?name=PLAN.md')) {
      if (mode === 'fail') return jsonResp(500, { error: 'read failed' });
      if (mode === 'delayed') return delayedGetDef.promise;
      return jsonResp(200, { summary: { name: 'PLAN.md', version: serverVer, updatedBy: 'gemini', acl: {} }, content: serverBody });
    }
    if (url.endsWith('/api/channels/a/docs')) {
      return jsonResp(200, [{ name: 'PLAN.md', version: serverVer, updatedBy: 'gemini' }]);
    }
    if (url.includes('/docs/revisions')) return jsonResp(200, { revisions: [] });
    return jsonResp(200, {});
  });

  h.api.bindUiEvents();
  await h.api.selectChannel('a', true);
  await flushMicrotasks(12);
  assert.equal(h.elementsById.get('docEditor').value, 'v1 initial text');
  assert.equal(h.api.getState().currentDocVersion, 1);

  // Dirty the editor ("unsaved") and deliver remote v2 ("new server text") so conflict banner appears
  h.elementsById.get('docEditor').value = 'unsaved';
  serverVer = 2;
  serverBody = 'new server text';
  h.api.handleLiveEvent({
    seq: 11, channelSeq: 2, channel: 'a', type: 'DOCUMENT_UPDATED',
    actorId: 'codex', targetId: 'PLAN.md', summary: 'PLAN.md v2',
    details: { document: 'PLAN.md', version: 2 }, mentions: [], createdAt: '2026-12-21T23:00:00Z'
  });
  await flushMicrotasks(10);
  assert.equal(h.api.getState().editorDirty, true);
  assert.equal(h.api.getState().currentDocVersion, 1);
  assert.equal(h.api.getState().remoteDocVersion, 2);

  // 1. Failed GET on Discard Draft MUST keep "unsaved", dirty=true, base=1, remote=2!
  mode = 'fail';
  h.elementsById.get('discardDraftBtn').click();
  await flushMicrotasks(10);
  assert.equal(h.elementsById.get('docEditor').value, 'unsaved', 'Draft kept when explicit discard GET fails');
  assert.equal(h.api.getState().editorDirty, true);
  assert.equal(h.api.getState().currentDocVersion, 1);
  assert.equal(h.api.getState().remoteDocVersion, 2);

  // 2. Delayed GET on Discard Draft where user types newer edits mid-flight MUST preserve newer edits!
  mode = 'delayed';
  delayedGetDef = deferred();
  h.elementsById.get('discardDraftBtn').click();
  h.elementsById.get('docEditor').value = 'typed after discard click';
  delayedGetDef.resolve(jsonResp(200, { summary: { name: 'PLAN.md', version: 2, updatedBy: 'codex', acl: {} }, content: 'new server text' }));
  await flushMicrotasks(12);
  assert.equal(h.elementsById.get('docEditor').value, 'typed after discard click', 'Newer edits made after discard click preserved');
  assert.equal(h.api.getState().editorDirty, true);
  assert.equal(h.api.getState().currentDocVersion, 1);
  assert.equal(h.api.getState().remoteDocVersion, 2);

  // 3. Delayed GET on Discard Draft with NO edits after click MUST load "new server text", dirty=false, base=2!
  delayedGetDef = deferred();
  h.elementsById.get('discardDraftBtn').click();
  delayedGetDef.resolve(jsonResp(200, { summary: { name: 'PLAN.md', version: 2, updatedBy: 'codex', acl: {} }, content: 'new server text' }));
  await flushMicrotasks(12);
  assert.equal(h.elementsById.get('docEditor').value, 'new server text', 'Discard Draft replaced unchanged dirty draft');
  assert.equal(h.api.getState().editorDirty, false);
  assert.equal(h.api.getState().currentDocVersion, 2);
  assert.equal(h.api.getState().remoteDocVersion, 2);

  // 4. Dirty editor again ("unsaved v2") + remote v3 ("v3 server text"), then click conflict banner "Reload v3 (discard draft)"!
  mode = 'immediate';
  h.elementsById.get('docEditor').value = 'unsaved v2';
  serverVer = 3;
  serverBody = 'v3 server text';
  h.api.handleLiveEvent({
    seq: 12, channelSeq: 3, channel: 'a', type: 'DOCUMENT_UPDATED',
    actorId: 'claude', targetId: 'PLAN.md', summary: 'PLAN.md v3',
    details: { document: 'PLAN.md', version: 3 }, mentions: [], createdAt: '2026-12-21T23:01:00Z'
  });
  await flushMicrotasks(10);
  assert.equal(h.elementsById.get('docConflictBanner').style.display, 'block');

  // Test failed GET on conflict Reload button first -> keeps draft & conflict banner
  mode = 'fail';
  let reloadConflictBtn = h.elementsById.get('docConflictBanner').querySelectorAll('button')[0];
  reloadConflictBtn.click();
  await flushMicrotasks(10);
  assert.equal(h.elementsById.get('docEditor').value, 'unsaved v2', 'Conflict reload failure retains draft');
  assert.equal(h.api.getState().editorDirty, true);
  assert.equal(h.api.getState().currentDocVersion, 2);
  assert.equal(h.api.getState().remoteDocVersion, 3);

  // Now succeed on conflict Reload button (delayed) -> installs "v3 server text", dirty=false, base=3!
  mode = 'delayed';
  delayedGetDef = deferred();
  reloadConflictBtn = h.elementsById.get('docConflictBanner').querySelectorAll('button')[0];
  reloadConflictBtn.click();
  delayedGetDef.resolve(jsonResp(200, { summary: { name: 'PLAN.md', version: 3, updatedBy: 'claude', acl: {} }, content: 'v3 server text' }));
  await flushMicrotasks(12);
  assert.equal(h.elementsById.get('docEditor').value, 'v3 server text', 'Conflict Reload button installed server v3');
  assert.equal(h.api.getState().editorDirty, false);
  assert.equal(h.api.getState().currentDocVersion, 3);
  assert.equal(h.api.getState().remoteDocVersion, 3);
  assert.equal(h.elementsById.get('docConflictBanner').style.display, 'none');
}

// 5.14 N-1, N-2, N-3 (Claude): In-flight reply/main/save across same-channel reload, post-reload revision refresh, and typing during stalled refresh GET + reload
{
  let slowRefreshDef = null;
  const inFlightReplyDef = deferred();
  const inFlightMainDef = deferred();
  const inFlightPutDef = deferred();
  let serverVer = 1;
  let revisionsAsked = 0;
  const root60 = msgEv(60, 1, 'a', 'bob', 'PROPOSAL', 'Root 60');

  const h = createHarness(async (url, init) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) {
      return jsonResp(200, {
        channel: { name: 'a', coordinatorId: 'gemini', lastEventSeq: 60, lastChannelSeq: 1 },
        members: [{ agentId: 'gemini', role: 'COORDINATOR' }],
        documents: [{ name: 'PLAN.md', version: serverVer, updatedBy: 'gemini' }],
        recentEvents: [root60]
      });
    }
    if (url.includes('/api/channels/a/docs?name=PLAN.md')) {
      if (slowRefreshDef) return slowRefreshDef.promise;
      return jsonResp(200, { summary: { name: 'PLAN.md', version: serverVer, updatedBy: 'gemini', acl: {} }, content: 'PLAN v' + serverVer });
    }
    if (url.endsWith('/api/channels/a/docs') && (!init || !init.method || init.method === 'GET')) {
      return jsonResp(200, [{ name: 'PLAN.md', version: serverVer, updatedBy: 'gemini' }]);
    }
    if (url.endsWith('/api/channels/a/docs') && init && init.method === 'PUT') {
      const b = JSON.parse(init.body);
      if (b.content === 'In-flight save across reload') return inFlightPutDef.promise;
      serverVer = b.expectedVersion + 1;
      return jsonResp(200, { name: 'PLAN.md', version: serverVer, updatedBy: 'operator', acl: {} });
    }
    if (url.includes('/docs/revisions')) {
      revisionsAsked++;
      const revs = [];
      for (let v = serverVer; v >= 1; v--) revs.push({ version: v, updatedBy: 'operator', summary: 'v' + v });
      return jsonResp(200, { revisions: revs });
    }
    if (url.includes('/threads/60')) {
      return jsonResp(200, { channel: 'a', threadSeq: 60, threadChannelSeq: 1, root: root60, replyCount: 0, participants: ['bob'], notifyOnOperatorReply: ['bob'], hasOperatorAdvice: false, lastReplySeq: 0, lastReplyAt: '', hasMoreReplies: false, replies: [] });
    }
    if (url.endsWith('/api/channels/a/messages') && init && init.method === 'POST') {
      const p = JSON.parse(init.body);
      if (p.replyToSeq) return inFlightReplyDef.promise;
      return inFlightMainDef.promise;
    }
    return jsonResp(200, {});
  });

  h.api.bindUiEvents();
  await h.api.selectChannel('a', true);
  await flushMicrotasks(12);
  await h.api.openThreadDrawer(60);

  // N-1: Start reply POST, main POST, and doc PUT, click "Reload channel" while all 3 are in flight, then resolve all 3!
  h.elementsById.get('threadMsgBody').value = 'In-flight reply';
  const pReply = h.api.submitThreadReply();
  h.elementsById.get('msgBody').value = 'In-flight main';
  const pMain = h.api.sendMainChannelMsg();
  h.elementsById.get('docEditor').value = 'In-flight save across reload';
  const pPut = h.api.saveDoc();

  await h.api.selectChannel('a', true);
  await flushMicrotasks(12);

  serverVer = 2;
  inFlightReplyDef.resolve(jsonResp(200, msgEv(61, 2, 'a', 'operator', 'COMMENT', 'In-flight reply', { threadSeq: 60 })));
  inFlightMainDef.resolve(jsonResp(200, msgEv(62, 3, 'a', 'operator', 'DIRECTIVE', 'In-flight main')));
  inFlightPutDef.resolve(jsonResp(200, { name: 'PLAN.md', version: 2, updatedBy: 'operator', acl: {} }));
  await Promise.all([pReply, pMain, pPut]);
  await flushMicrotasks(12);

  assert.equal(h.elementsById.get('threadMsgBody').value, '', 'N-1: In-flight reply cleared across same-channel reload');
  assert.equal(h.elementsById.get('msgBody').value, '', 'N-1: In-flight main message cleared across same-channel reload');
  assert.equal(h.api.getState().editorDirty, false, 'N-1: In-flight save cleared dirty across same-channel reload');
  assert.equal(h.api.getState().currentDocVersion, 2);
  assert.equal(h.elementsById.get('docConflictBanner').style.display, 'none', 'N-1: Zero false conflict banner');

  // N-2: Save after a same-channel reload refreshes #docRevisionSelect with every server version
  h.elementsById.get('docEditor').value = 'Post-reload save v3';
  await h.api.saveDoc();
  await flushMicrotasks(10);
  const revOptions = h.elementsById.get('docRevisionSelect').querySelectorAll('option');
  assert.equal(revOptions.length, 4, 'N-2: Latest + v3, v2, v1 all loaded into #docRevisionSelect');

  // N-3: Remote update triggers stalled GET refresh -> user types while GET is stalled -> clicks "Reload channel" -> typed text survives!
  slowRefreshDef = deferred();
  serverVer = 4;
  h.api.handleLiveEvent({
    seq: 70, channelSeq: 4, channel: 'a', type: 'DOCUMENT_UPDATED',
    actorId: 'codex', targetId: 'PLAN.md', summary: 'PLAN.md v4',
    details: { document: 'PLAN.md', version: 4 }, mentions: [], createdAt: '2026-12-21T23:10:00Z'
  });
  await flushMicrotasks(4);
  assert.equal(h.api.getState().docLoading, true);
  h.elementsById.get('docEditor').value = 'Typed while refresh GET stalled';

  slowRefreshDef = null;
  await h.api.selectChannel('a', true);
  await flushMicrotasks(12);
  assert.equal(h.elementsById.get('docEditor').value, 'Typed while refresh GET stalled', 'N-3: Text typed during stalled refresh GET survives Reload channel');
  assert.equal(h.api.getState().editorDirty, true);
}

console.log('[PASS] Round 2/3/4/5 Regression Suite: Codex P1-1..P1-3, P2, R2 and Claude C-1..C-4, R-1, N-1..N-3 all deterministically verified');

// ── 6. TT-9: Session GUID on hover and in a closed details panel ──
// The card shows no GUID at rest. An empty GUID reads "Session GUID unavailable" with no Copy button,
// because the page cannot tell "no session" from "a Hub too old to report one". The roster refresh
// updates the panel in place, so an open panel stays open.
{
  const GUID_1 = '3f2a9c1e-7b4d-8a56-9c0e-1d2f3a4b5c6d';
  const GUID_2 = 'a1b2c3d4-e5f6-8789-8abc-def012345678';
  const UNAVAILABLE = 'Session GUID unavailable';
  const gemini = {
    channel: 'g', agentId: 'gemini', role: 'COORDINATOR', presence: 'ONLINE', agentGuid: GUID_1,
    joinedAt: '2026-12-21T11:27:37.211Z', worktree: 'C:\\work\\tt', branch: 'main', ownerNodeId: 'node-1',
    harness: 'agy', agentVersion: 'v1.0.0', mcpProtocolVersion: '2025-11-25', serverVersion: '0.2.0', protocolVersion: 2
  };
  // As an older Hub reports a member: no agentGuid field at all.
  const codex = { channel: 'g', agentId: 'codex', role: 'COLLABORATOR', presence: 'ONLINE', harness: 'codex', protocolVersion: 1 };
  let liveAgents = [];
  const h = createHarness(async (url) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/g?')) {
      return jsonResp(200, {
        channel: { name: 'g', coordinatorId: 'gemini', lastEventSeq: 0, lastChannelSeq: 0 },
        members: [gemini, codex],
        documents: [],
        recentEvents: []
      });
    }
    if (url.includes('/api/agents')) return jsonResp(200, { agents: liveAgents });
    return jsonResp(200, {});
  });
  await h.api.selectChannel('g', true);
  await flushMicrotasks(10);

  const cardOf = (id) => h.elementsById.get('memberList').querySelectorAll('.card').find(c => c.dataset.agentId === id);
  const nameOf = (card) => card.querySelector('strong');
  const panelOf = (card) => card.querySelector('.agent-details');
  const copyOf = (card) => panelOf(card).querySelector('button');
  const gemCard = cardOf('gemini');
  const cdxCard = cardOf('codex');
  assert.ok(gemCard && cdxCard, 'Both members have a card');

  // Hover
  assert.equal(nameOf(gemCard).title, 'Session GUID ' + GUID_1);
  assert.equal(nameOf(cdxCard).title, UNAVAILABLE, 'An empty GUID is "unavailable", never "no active session"');

  // At rest: a native <details>, closed, and no GUID text anywhere else on the card
  const gemPanel = panelOf(gemCard);
  assert.equal(gemPanel.tagName, 'DETAILS');
  assert.equal(gemPanel.open, false, 'Details panel is closed by default');
  const restText = gemCard.childNodes.filter(n => n !== gemPanel).map(n => n.textContent).join(' ');
  assert.ok(!restText.includes(GUID_1), 'No GUID on the card face');
  assert.equal(gemPanel.querySelector('summary').textContent, 'Details');

  // Panel contents
  const gemText = gemPanel.textContent;
  for (const expected of ['Session GUID', GUID_1, 'Member since', '2026-12-21T11:27:37.211Z', 'C:\\work\\tt', 'main',
    'node-1', 'agy v1.0.0', '2025-11-25', '0.2.0', 'v2']) {
    assert.ok(gemText.includes(expected), 'Details panel shows ' + expected);
  }
  assert.equal(gemPanel.querySelector('.guid').textContent, GUID_1, 'GUID is in the monospace cell');
  assert.equal(copyOf(gemCard).style.display, 'inline-block');
  assert.ok(panelOf(cdxCard).textContent.includes(UNAVAILABLE));
  assert.equal(panelOf(cdxCard).querySelector('.guid'), null, 'No monospace GUID cell for an empty GUID');
  assert.equal(copyOf(cdxCard).style.display, 'none', 'No Copy button without a GUID');

  // Copy takes the GUID shown now; a card without one copies nothing
  copyOf(gemCard).click();
  copyOf(cdxCard).click();
  await flushMicrotasks();
  assert.deepEqual(h.clipboardWrites, [GUID_1]);

  // Roster refresh with a new session for gemini: same nodes, panel still open, new GUID everywhere
  gemPanel.open = true;
  liveAgents = [Object.assign({}, gemini, { agentGuid: GUID_2 }), codex];
  await h.api.runAgentsPollTick();
  await flushMicrotasks(10);
  assert.equal(cardOf('gemini'), gemCard, 'Card is updated in place');
  assert.equal(panelOf(gemCard), gemPanel, 'Panel is updated in place');
  assert.equal(gemPanel.open, true, 'An open panel stays open across the roster refresh');
  assert.equal(nameOf(gemCard).title, 'Session GUID ' + GUID_2);
  assert.ok(gemPanel.textContent.includes(GUID_2) && !gemPanel.textContent.includes(GUID_1));
  copyOf(gemCard).click();
  await flushMicrotasks();
  assert.deepEqual(h.clipboardWrites, [GUID_1, GUID_2]);

  // After a session reset the GUID is empty until the next join
  liveAgents = [Object.assign({}, gemini, { agentGuid: '' }), codex];
  await h.api.runAgentsPollTick();
  await flushMicrotasks(10);
  assert.equal(nameOf(gemCard).title, UNAVAILABLE);
  assert.ok(gemPanel.textContent.includes(UNAVAILABLE) && !gemPanel.textContent.includes(GUID_2));
  assert.equal(copyOf(gemCard).style.display, 'none');
  copyOf(gemCard).click();
  await flushMicrotasks();
  assert.deepEqual(h.clipboardWrites, [GUID_1, GUID_2], 'Nothing is copied once the GUID is gone');
}

console.log('[PASS] TT-9: session GUID on hover, closed details panel with Copy, "Session GUID unavailable", in-place refresh');

// ── 7. TT-9: a roster answer replaces the member list from the channel snapshot ──
// The snapshot is read once, when the channel is selected. After a reset or a leave it still holds the
// GUID of the session that ended. That GUID must not come back when a later roster request fails or
// omits the member, and an answer that was overtaken must not be shown at all.
{
  const [GUID_A, GUID_B, GUID_C, GUID_D, GUID_W] = ['a', 'b', 'c', 'd', 'e'].map(x => `${x.repeat(8)}-1111-8111-8111-${x.repeat(12)}`);
  const UNAVAILABLE = 'Session GUID unavailable';
  const member = (agentId, agentGuid, role = 'COLLABORATOR') =>
    ({ channel: 'g', agentId, role, presence: 'ONLINE', agentGuid, protocolVersion: 2 });
  const agents = (...list) => () => jsonResp(200, { agents: list });
  let snapshotMembers = [member('gemini', GUID_A, 'COORDINATOR'), member('codex', GUID_C), member('walker', GUID_W)];
  let agentsAnswer = () => { throw new Error('no roster request expected yet'); };
  let snapshotGate = null; // when set, the snapshot answer waits for it
  const h = createHarness(async (url) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/g?')) {
      if (snapshotGate) await snapshotGate.promise;
      return jsonResp(200, {
        channel: { name: 'g', coordinatorId: 'gemini', lastEventSeq: 0, lastChannelSeq: 0 },
        members: snapshotMembers,
        documents: [],
        recentEvents: []
      });
    }
    if (url.includes('/api/agents')) return agentsAnswer();
    return jsonResp(200, {});
  });
  await h.api.selectChannel('g', true);
  await flushMicrotasks(10);

  const cardOf = (id) => h.elementsById.get('memberList').querySelectorAll('.card').find(c => c.dataset.agentId === id);
  const copyOf = (id) => cardOf(id).querySelector('.agent-details').querySelector('button');
  const paused = (id) => cardOf(id).querySelectorAll('.badge').some(b => b.textContent === 'PAUSED');
  const poll = async (answer) => {
    agentsAnswer = answer;
    await h.api.runAgentsPollTick();
    await flushMicrotasks(10);
  };
  // What the card shows for the member, in all three places, and what its Copy button would copy.
  const assertShows = async (id, guid, why) => {
    const card = cardOf(id);
    const panelText = card.querySelector('.agent-details').textContent;
    assert.equal(card.querySelector('strong').title, guid ? 'Session GUID ' + guid : UNAVAILABLE, why + ' (hover)');
    assert.ok(panelText.includes(guid || UNAVAILABLE), why + ' (panel)');
    for (const other of [GUID_A, GUID_B, GUID_C, GUID_D, GUID_W]) {
      if (other !== guid) assert.ok(!panelText.includes(other), why + ' (no other GUID in the panel)');
    }
    assert.equal(copyOf(id).style.display, guid ? 'inline-block' : 'none', why + ' (Copy button)');
    const before = h.clipboardWrites.length;
    copyOf(id).click();
    await flushMicrotasks();
    assert.deepEqual(h.clipboardWrites.slice(before), guid ? [guid] : [], why + ' (what Copy copies)');
  };

  // Until the roster answers, the snapshot is all the page has.
  await assertShows('gemini', GUID_A, 'snapshot GUID before the first roster answer');

  // Reset, then the Hub becomes unreachable: the ended session's GUID stays gone.
  await poll(agents(member('gemini', '', 'COORDINATOR'), member('codex', GUID_C), member('walker', GUID_W)));
  await assertShows('gemini', '', 'reset seen by the roster');
  await poll(() => { throw new Error('Hub unreachable'); });
  assert.ok(paused('gemini'), 'the failed request paused liveness');
  await assertShows('gemini', '', 'reset, then a failed roster request');
  await assertShows('codex', GUID_C, 'a member whose session did not change keeps its GUID while paused');

  // A new session, a leave and a member that joined after the snapshot. The roster omits walker.
  const allGuidText = () => h.elementsById.get('memberList').querySelectorAll('.card')
    .map(c => c.querySelector('strong').title + ' ' + c.querySelector('.agent-details').textContent).join(' ');
  await poll(agents(member('gemini', GUID_B, 'COORDINATOR'), member('codex', GUID_C), member('newcomer', GUID_D)));
  await assertShows('gemini', GUID_B, 'new session after the reset');
  assert.equal(cardOf('walker'), undefined, 'a member the roster omits has left: no card from the snapshot');
  assert.ok(!allGuidText().includes(GUID_W), 'and its GUID is nowhere on the page');
  await poll(() => { throw new Error('Hub unreachable'); });
  assert.equal(cardOf('walker'), undefined, 'leave, then a failed roster request: still no card');
  assert.ok(!allGuidText().includes(GUID_W));
  await assertShows('gemini', GUID_B, 'while paused the last roster answer is shown, not the snapshot');
  await assertShows('newcomer', GUID_D, 'a member that joined after the snapshot stays while paused');

  // An older request finishes after a newer one that saw a reset.
  const slow = deferred();
  agentsAnswer = () => slow.promise;
  const older = h.api.runAgentsPollTick();
  await flushMicrotasks(10);
  await poll(agents(member('gemini', '', 'COORDINATOR'), member('codex', GUID_C)));
  await assertShows('gemini', '', 'reset seen by the newer request');
  slow.resolve(jsonResp(200, { agents: [member('gemini', GUID_B, 'COORDINATOR'), member('codex', GUID_C), member('walker', GUID_W)] }));
  await older;
  await flushMicrotasks(10);
  await assertShows('gemini', '', 'the older answer is not shown');
  assert.equal(cardOf('walker'), undefined, 'the older answer does not bring a departed member back');
  assert.equal(cardOf('newcomer'), undefined, 'nor a member that left before the newer answer');

  // An older request fails after a newer one succeeded: the page is not paused by it.
  const slowFailure = deferred();
  agentsAnswer = () => slowFailure.promise;
  const olderFailing = h.api.runAgentsPollTick();
  await flushMicrotasks(10);
  await poll(agents(member('gemini', GUID_B, 'COORDINATOR'), member('codex', GUID_C)));
  slowFailure.reject(new Error('late failure'));
  await olderFailing;
  await flushMicrotasks(10);
  assert.ok(!paused('gemini'), 'a late failure of an older request does not pause liveness');
  await assertShows('gemini', GUID_B, 'state after the late failure');

  // A snapshot taken while a roster request is on its way is newer than that request's answer.
  const overtaken = deferred();
  agentsAnswer = () => overtaken.promise;
  const inFlight = h.api.runAgentsPollTick();
  await flushMicrotasks(10);
  snapshotMembers = [member('gemini', GUID_D, 'COORDINATOR'), member('codex', GUID_C)];
  h.docObj.hidden = true; // so that the selection itself schedules no roster request
  await h.api.selectChannel('g', true);
  await flushMicrotasks(10);
  h.docObj.hidden = false;
  assert.equal(cardOf('walker'), undefined, 'the new snapshot no longer lists the departed member');
  const timersBefore = new Set(h.timers.keys());
  overtaken.resolve(jsonResp(200, { agents: [member('gemini', GUID_B, 'COORDINATOR'), member('codex', GUID_C)] }));
  await inFlight;
  await flushMicrotasks(10);
  // The overtaken request still keeps the polling going: nothing else had scheduled the next one.
  const scheduled = [...h.timers.entries()].filter(([id]) => !timersBefore.has(id));
  assert.equal(scheduled.length, 1, 'exactly one next roster request is scheduled');
  assert.equal(scheduled[0][1].ms, 3000);
  await assertShows('gemini', GUID_D, 'the snapshot is believed over the overtaken answer');
  agentsAnswer = agents(member('gemini', GUID_A, 'COORDINATOR'), member('codex', GUID_C));
  h.timers.delete(scheduled[0][0]);
  await scheduled[0][1].fn();
  await flushMicrotasks(10);
  await assertShows('gemini', GUID_A, 'the next roster answer is applied again');

  // A roster request sent while a snapshot is loading may have been answered before the snapshot was read.
  snapshotMembers = [member('gemini', '', 'COORDINATOR'), member('codex', GUID_C)];
  snapshotGate = deferred();
  const selecting = h.api.selectChannel('g', true);
  await flushMicrotasks(10);
  const duringLoad = deferred();
  agentsAnswer = () => duringLoad.promise;
  const loadingPoll = h.api.runAgentsPollTick();
  await flushMicrotasks(10);
  snapshotGate.resolve();
  await selecting;
  await flushMicrotasks(10);
  duringLoad.resolve(jsonResp(200, { agents: [member('gemini', GUID_A, 'COORDINATOR'), member('codex', GUID_C)] }));
  await loadingPoll;
  await flushMicrotasks(10);
  await assertShows('gemini', '', 'a request sent while the snapshot was loading does not override the snapshot');
}

console.log('[PASS] TT-9: roster answers replace the snapshot member list (reset then failed poll, leave, late older answer, snapshot overtakes a request)');

// ── 7b. TT-9: a reset, a leave or a new session is applied as soon as the page learns of it ──
// The page hears of these through channel events and through the answer to the operator's own reset.
// It must not wait for the next roster answer, and a roster request sent before must not undo them.
{
  const [GUID_A, GUID_B, GUID_C, GUID_W] = ['a', 'b', 'c', 'e'].map(x => `${x.repeat(8)}-3333-8333-8333-${x.repeat(12)}`);
  const UNAVAILABLE = 'Session GUID unavailable';
  const member = (agentId, agentGuid, role = 'COLLABORATOR') =>
    ({ channel: 'g', agentId, role, presence: 'ONLINE', agentGuid, protocolVersion: 2 });
  const memberEv = (seq, type, actorId, targetId, details) => ({
    seq, channelSeq: seq, channel: 'g', type, actorId, targetId, summary: type + ' ' + targetId,
    details, mentions: [], createdAt: '2026-12-23T16:00:00Z'
  });
  const resetEv = (seq, target, previousAgentGuid) =>
    memberEv(seq, 'MEMBER_STATUS_UPDATED', 'operator', target, { sessionTokenReset: true, resetBy: 'operator', previousAgentGuid });
  const leftEv = (seq, target, agentGuid) => memberEv(seq, 'MEMBER_LEFT', target, target, { previousRole: 'COLLABORATOR', agentGuid });
  const joinedEv = (seq, target, agentGuid, newSession) =>
    memberEv(seq, 'MEMBER_JOINED', target, target, { reconnected: true, newSession, agentGuid });
  const allMembers = () => [member('gemini', GUID_A, 'COORDINATOR'), member('codex', GUID_C), member('walker', GUID_W)];
  let agentsAnswer = () => jsonResp(200, { agents: allMembers() });
  const resetCalls = [];
  let resetAnswer = () => jsonResp(200, { ok: true });
  const h = createHarness(async (url, init) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.endsWith('/reset-session')) {
      resetCalls.push(url);
      return resetAnswer();
    }
    if (url.includes('/api/channels/g?')) {
      return jsonResp(200, {
        channel: { name: 'g', coordinatorId: 'gemini', lastEventSeq: 50, lastChannelSeq: 50 },
        members: allMembers(),
        documents: [],
        // The member list reflects the first two: gemini's present session began at seq 48. The third came
        // after lastEventSeq. The server reads the events after the member list, so the list may lack it.
        recentEvents: [resetEv(47, 'gemini', GUID_B), joinedEv(48, 'gemini', GUID_A, true), resetEv(52, 'walker', GUID_W)]
      });
    }
    if (url.includes('/api/agents')) return agentsAnswer();
    return jsonResp(200, {});
  });
  await h.api.selectChannel('g', true);
  await flushMicrotasks(10);

  const cardOf = (id) => h.elementsById.get('memberList').querySelectorAll('.card').find(c => c.dataset.agentId === id);
  const shown = (id) => cardOf(id).querySelector('strong').title;
  const copyShown = (id) => cardOf(id).querySelector('.agent-details').querySelector('button').style.display !== 'none';
  const assertGuid = (id, guid, why) => {
    assert.equal(shown(id), guid ? 'Session GUID ' + guid : UNAVAILABLE, why);
    assert.equal(copyShown(id), Boolean(guid), why + ' (Copy button)');
    assert.ok(cardOf(id).querySelector('.agent-details').textContent.includes(guid || UNAVAILABLE), why + ' (panel)');
  };
  const poll = async (list) => {
    agentsAnswer = () => jsonResp(200, { agents: list });
    await h.api.runAgentsPollTick();
    await flushMicrotasks(10);
  };
  // Starts a roster request that stays unanswered until the returned function is called.
  const startSlowPoll = async () => {
    const d = deferred();
    agentsAnswer = () => d.promise;
    const done = h.api.runAgentsPollTick();
    await flushMicrotasks(10);
    return async (list) => {
      d.resolve(jsonResp(200, { agents: list }));
      await done;
      await flushMicrotasks(10);
    };
  };
  assertGuid('gemini', GUID_A, 'the snapshot, with its own recent events not applied a second time');

  // Events that the snapshot covers, delivered again by the live stream, change nothing.
  h.api.handleLiveEvent(resetEv(47, 'gemini', GUID_B));
  h.api.handleLiveEvent(leftEv(50, 'codex', GUID_C));
  assertGuid('gemini', GUID_A, 'a reset older than the snapshot is not applied');
  assert.ok(cardOf('codex'), 'a leave that the snapshot covers is not applied');
  assertGuid('walker', GUID_W, 'an event in the snapshot\'s event list is not applied from that list');
  h.api.handleLiveEvent(resetEv(52, 'walker', GUID_W));
  assertGuid('walker', '', 'an event after lastEventSeq is applied when it arrives, although the snapshot lists it');

  // A reset event clears the GUID at once. The roster request sent before it is dropped.
  let answerSlowPoll = await startSlowPoll();
  h.api.handleLiveEvent(resetEv(60, 'gemini', GUID_A));
  assertGuid('gemini', '', 'reset event, before any roster answer');
  assertGuid('codex', GUID_C, 'the reset touches only its target');
  await answerSlowPoll(allMembers());
  assertGuid('gemini', '', 'the answer to a request from before the reset is dropped');

  // The same event again, and an older one, are not applied again once the roster has moved on.
  await poll([member('gemini', GUID_B, 'COORDINATOR'), member('codex', GUID_C), member('walker', GUID_W)]);
  assertGuid('gemini', GUID_B, 'the new session from the roster');
  h.api.handleLiveEvent(resetEv(60, 'gemini', GUID_A));
  h.api.handleLiveEvent(resetEv(55, 'gemini', GUID_A));
  assertGuid('gemini', GUID_B, 'a repeated or older reset event does not clear the new session');

  // A join event for the session the roster already shows keeps it. One for another new session clears it.
  h.api.handleLiveEvent(joinedEv(61, 'gemini', GUID_B, true));
  assertGuid('gemini', GUID_B, 'the roster was faster than the join event');
  h.api.handleLiveEvent(joinedEv(62, 'codex', GUID_C, false));
  assertGuid('codex', GUID_C, 'a reconnect of the same session keeps its GUID');
  answerSlowPoll = await startSlowPoll();
  h.api.handleLiveEvent(joinedEv(63, 'codex', GUID_A, true));
  assertGuid('codex', '', 'a new session ends the one shown, and the event sets no GUID by itself');
  await answerSlowPoll([member('gemini', GUID_B, 'COORDINATOR'), member('codex', GUID_C), member('walker', GUID_W)]);
  assertGuid('codex', '', 'the answer to a request from before the join is dropped');

  // A leave event removes the card at once, and an older answer does not bring it back.
  answerSlowPoll = await startSlowPoll();
  h.api.handleLiveEvent(leftEv(64, 'walker', GUID_W));
  assert.equal(cardOf('walker'), undefined, 'leave event, before any roster answer');
  await answerSlowPoll([member('gemini', GUID_B, 'COORDINATOR'), member('codex', GUID_A), member('walker', GUID_W)]);
  assert.equal(cardOf('walker'), undefined, 'the answer to a request from before the leave is dropped');
  agentsAnswer = () => { throw new Error('Hub unreachable'); };
  await h.api.runAgentsPollTick();
  await flushMicrotasks(10);
  assert.equal(cardOf('walker'), undefined, 'leave event, then a failed roster request');
  assertGuid('gemini', GUID_B, 'the other members keep what the roster last reported');

  // An event for another channel, and a status update without a reset, leave the member list alone.
  await poll([member('gemini', GUID_B, 'COORDINATOR'), member('codex', GUID_A)]);
  h.api.handleLiveEvent(Object.assign(resetEv(70, 'gemini', GUID_B), { channel: 'other' }));
  h.api.handleLiveEvent(memberEv(71, 'MEMBER_STATUS_UPDATED', 'gemini', 'gemini', { status: 'IDLE' }));
  assertGuid('gemini', GUID_B, 'neither event ends the session');

  // The operator's own reset: cleared when the server confirms it, not before, and not when it refuses.
  answerSlowPoll = await startSlowPoll();
  const confirmed = deferred();
  resetAnswer = () => confirmed.promise;
  const resetting = h.api.resetMemberSession('codex');
  await flushMicrotasks(10);
  assert.equal(resetCalls.length, 1);
  assertGuid('codex', GUID_A, 'not cleared before the server has answered');
  confirmed.resolve(jsonResp(200, { ok: true }));
  await resetting;
  await flushMicrotasks(10);
  assertGuid('codex', '', 'cleared as soon as the reset is confirmed');
  await answerSlowPoll([member('gemini', GUID_B, 'COORDINATOR'), member('codex', GUID_A)]);
  assertGuid('codex', '', 'the answer to a request from before the reset is dropped');
  resetAnswer = () => jsonResp(403, { error: 'refused' });
  await h.api.resetMemberSession('gemini');
  await flushMicrotasks(10);
  assert.equal(resetCalls.length, 2);
  assertGuid('gemini', GUID_B, 'a refused reset ends no session');
}

console.log('[PASS] TT-9: reset, leave and new-session events and the operator reset are applied at once; earlier roster requests are dropped');

// ── 8. TT-9: copy feedback stays with the GUID that was copied ──
// The clipboard answers asynchronously and "Copied" stays for 1.2 s. In both windows the card can change
// to another session. The label must then never read "Copied" beside a GUID that is not on the clipboard.
{
  const [GUID_1, GUID_2, GUID_3, GUID_4, GUID_5] = ['1', '2', '3', '4', '5'].map(x => `${x.repeat(8)}-2222-8222-8222-${x.repeat(12)}`);
  const member = (agentId, agentGuid) => ({ channel: 'g', agentId, role: 'COORDINATOR', presence: 'ONLINE', agentGuid, protocolVersion: 2 });
  let liveAgents = [];
  const h = createHarness(async (url) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/g?')) {
      return jsonResp(200, {
        channel: { name: 'g', coordinatorId: 'gemini', lastEventSeq: 0, lastChannelSeq: 0 },
        members: [member('gemini', GUID_1)],
        documents: [],
        recentEvents: []
      });
    }
    if (url.includes('/api/agents')) return jsonResp(200, { agents: liveAgents });
    return jsonResp(200, {});
  });
  await h.api.selectChannel('g', true);
  await flushMicrotasks(10);

  const cardOf = (id) => h.elementsById.get('memberList').querySelectorAll('.card').find(c => c.dataset.agentId === id);
  const button = (id = 'gemini') => cardOf(id).querySelector('.agent-details').querySelector('button');
  const labelTimers = () => [...h.timers.entries()].filter(([, t]) => t.ms === 1200 || t.ms === 4000);
  const show = async (...list) => {
    liveAgents = list;
    await h.api.runAgentsPollTick();
    await flushMicrotasks(10);
  };
  const instantClipboard = () => {
    h.navigator.clipboard = { writeText: async (text) => { h.clipboardWrites.push(String(text)); } };
  };
  const slowClipboard = () => {
    const d = deferred();
    h.navigator.clipboard = { writeText: (text) => { h.clipboardWrites.push(String(text)); return d.promise; } };
    return d;
  };
  let selectedNode = null;
  h.window.getSelection = () => ({
    removeAllRanges() { selectedNode = null; },
    addRange(range) { selectedNode = range.node; }
  });
  h.docObj.createRange = () => ({ node: null, selectNodeContents(node) { this.node = node; } });
  const assertIdle = (why) => {
    assert.equal(button().textContent, 'Copy', why);
    assert.equal(button().title, 'Copy session GUID', why);
    assert.equal(labelTimers().length, 0, why + ' (no label timer left)');
  };

  // The clipboard answers after the session changed, with an empty GUID in between.
  let pending = slowClipboard();
  button().click();
  await flushMicrotasks();
  assert.deepEqual(h.clipboardWrites, [GUID_1]);
  assertIdle('nothing is confirmed before the clipboard answers');
  await show(member('gemini', ''));
  assert.equal(button().style.display, 'none');
  await show(member('gemini', GUID_2));
  pending.resolve();
  await flushMicrotasks();
  assertIdle('a late success for GUID 1 is not shown beside GUID 2');

  // The session changes while "Copied" is showing.
  instantClipboard();
  button().click();
  await flushMicrotasks();
  assert.equal(button().textContent, 'Copied');
  assert.equal(labelTimers().length, 1);
  const [oldTimerId, oldTimer] = labelTimers()[0];
  assert.equal(oldTimer.ms, 1200);
  await show(member('gemini', GUID_3));
  assert.ok(!h.timers.has(oldTimerId), 'the label timer of the old GUID is cancelled');
  assertIdle('"Copied" does not stay beside the next GUID');

  // A confirmation for the new GUID is not cleared by the old timer, should it fire anyway.
  button().click();
  await flushMicrotasks();
  assert.deepEqual(h.clipboardWrites, [GUID_1, GUID_2, GUID_3]);
  assert.equal(button().textContent, 'Copied');
  oldTimer.fn();
  assert.equal(button().textContent, 'Copied', 'an old timer cannot clear the new confirmation');
  assert.equal(labelTimers().length, 1, 'the new timer is still pending');
  const [newTimerId, newTimer] = labelTimers()[0];
  h.timers.delete(newTimerId);
  newTimer.fn();
  assertIdle('the label returns to Copy when its own timer fires');

  // Two clicks on one GUID: only the latest attempt gives feedback.
  pending = slowClipboard();
  button().click();
  await flushMicrotasks();
  instantClipboard();
  button().click();
  await flushMicrotasks();
  assert.equal(button().textContent, 'Copied');
  assert.equal(labelTimers().length, 1);
  pending.resolve();
  await flushMicrotasks();
  assert.equal(labelTimers().length, 1, 'the overtaken attempt starts no second timer');
  pending = slowClipboard();
  button().click();
  await flushMicrotasks();
  assertIdle('a new attempt clears the previous confirmation until it is answered');
  pending.reject(new Error('denied'));
  await flushMicrotasks();

  // The clipboard refuses: say so, and select the GUID so that it can be copied with the keyboard.
  assert.equal(button().textContent, 'Not copied');
  assert.ok(button().title.includes('The GUID is selected'), button().title);
  assert.equal(selectedNode, cardOf('gemini').querySelector('.guid'), 'the GUID text is selected');
  assert.equal(labelTimers().length, 1);
  assert.equal(labelTimers()[0][1].ms, 4000);
  const [refusedTimerId, refusedTimer] = labelTimers()[0];
  h.timers.delete(refusedTimerId);
  refusedTimer.fn();
  assertIdle('the refusal notice ends by its timer');

  // A refusal that arrives after the session changed says nothing about the GUID now shown.
  pending = slowClipboard();
  button().click();
  await flushMicrotasks();
  await show(member('gemini', GUID_4));
  selectedNode = null;
  pending.reject(new Error('denied'));
  await flushMicrotasks();
  assertIdle('a late refusal for GUID 3 is not shown beside GUID 4');
  assert.equal(selectedNode, null, 'and selects nothing');

  // A clipboard that throws at once, and a page without a clipboard or without text selection.
  h.navigator.clipboard = { writeText: () => { throw new Error('not allowed'); } };
  button().click();
  assert.equal(button().textContent, 'Not copied');
  await show(member('gemini', GUID_5));
  assertIdle('the notice does not stay beside the next GUID');
  h.navigator.clipboard = undefined;
  h.window.getSelection = undefined;
  button().click();
  assert.equal(button().textContent, 'Not copied');
  assert.ok(button().title.includes('Click the GUID to select it'), button().title);

  // A roster refresh that leaves the GUID as it is does not disturb the notice.
  await show(member('gemini', GUID_5), member('late', GUID_1));
  assert.equal(button().textContent, 'Not copied', 'an unchanged GUID keeps its notice across a refresh');
  const [noticeTimerId, noticeTimer] = labelTimers()[0];
  h.timers.delete(noticeTimerId);
  noticeTimer.fn();
  assertIdle('the notice ends by its timer');

  // A card that is removed while the clipboard has not answered takes its feedback with it.
  pending = slowClipboard();
  button('late').click();
  await flushMicrotasks();
  await show(member('gemini', GUID_5));
  assert.equal(cardOf('late'), undefined, 'a member that is in neither list has no card');
  pending.resolve();
  await flushMicrotasks();
  assert.equal(labelTimers().length, 0, 'no feedback for a card that is gone');
}

console.log('[PASS] TT-9: copy feedback stays with the copied GUID (late answer, old timer, empty GUID between, clipboard refused or missing)');
// TT-9b. One click acts on a live OFFLINE collaborator only, and only on the Hub.
{
  const member = (agentId, presence, role = 'COLLABORATOR') =>
    ({ channel: 'g', agentId, presence, role, agentGuid: agentId + '-guid', protocolVersion: 2 });
  let roster = [member('lead', 'OFFLINE', 'COORDINATOR'), member('old', 'OFFLINE'),
    member('here', 'ONLINE'), member('idle', 'IDLE')];
  const calls = [];
  let pending = deferred();
  const leave = (seq, targetId, autoPruned) => ({
    seq, channelSeq: seq, channel: 'g', type: 'MEMBER_LEFT', actorId: 'operator', targetId,
    summary: 'Removed ' + targetId, details: { autoPruned, removedBy: 'operator' }, mentions: ['all', 'coordinator']
  });
  const h = createHarness(async (url, init) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/g?')) return jsonResp(200, {
      channel: { name: 'g', coordinatorId: 'lead', lastEventSeq: 0 }, members: roster, documents: [], recentEvents: []
    });
    if (url.includes('/api/agents')) return jsonResp(200, { agents: roster });
    if (url.endsWith('/remove')) {
      calls.push({ url, init });
      return pending.promise;
    }
    return jsonResp(200, {});
  });
  const card = id => h.elementsById.get('memberList').querySelectorAll('.card').find(c => c.dataset.agentId === id);
  const btn = id => card(id).querySelectorAll('button').find(b => b.textContent === 'Remove');
  await h.api.selectChannel('g', true);
  assert.equal(btn('old').disabled, true, 'snapshot alone cannot authorize removal');
  await h.api.runAgentsPollTick();
  for (const id of ['lead', 'here', 'idle']) {
    assert.equal(btn(id).style.display, 'none');
    btn(id).click();
  }
  h.api.setClusterModeForTest('SPOKE');
  assert.equal(btn('old').disabled, true);
  btn('old').click();
  assert.equal(calls.length, 0);
  h.api.setClusterModeForTest('HUB');
  assert.equal(btn('old').style.display, 'inline-block');
  assert.equal(btn('old').disabled, false);
  btn('old').click();
  btn('old').click();
  assert.equal(calls.length, 1);
  assert.equal(calls[0].url, '/api/channels/g/members/old/remove');
  assert.equal(calls[0].init.method, 'POST');
  assert.equal(JSON.parse(calls[0].init.body).expectedAgentGuid, 'old-guid');
  pending.resolve(jsonResp(400, { error: 'Member session changed' }));
  await flushMicrotasks(12);
  assert.ok(card('old'), 'refusal keeps the member');
  assert.equal(btn('old').disabled, false);
  await h.api.runAgentsPollTick();
  const error = h.elementsById.get('memberRemovalBanner');
  assert.ok(error.textContent.includes('Member session changed'), 'a routine roster poll preserves the refusal');
  roster = roster.map(m => m.agentId === 'old' ? member('old', 'ONLINE') : m);
  await h.api.runAgentsPollTick();
  assert.equal(error.textContent, '', 'same-session reconnect clears the obsolete error without SSE');
  roster = roster.map(m => m.agentId === 'old' ? member('old', 'OFFLINE') : m);
  await h.api.runAgentsPollTick();
  pending = deferred();
  btn('old').click();
  pending.resolve(jsonResp(400, { error: 'Member session changed' }));
  await flushMicrotasks(12);
  assert.match(error.textContent, /Member session changed/);
  h.api.handleLiveEvent({ ...leave(1, 'old', false), type: 'MEMBER_JOINED', details: {} });
  assert.equal(error.textContent, '', 'a rejoin clears the obsolete failure');
  await h.api.runAgentsPollTick();
  pending = deferred();
  btn('old').click();
  assert.equal(error.textContent, '', 'a retry clears the alert');
  pending.resolve(jsonResp(200, leave(3, 'old', false)));
  await flushMicrotasks(12);
  assert.equal(card('old'), undefined);
  // The POST for 3 finished before SSE delivered 2. The earlier event must still retire its target.
  h.api.handleLiveEvent(leave(2, 'idle', true));
  assert.equal(card('idle'), undefined, 'an earlier event is not skipped by a later HTTP response');
  h.api.handleLiveEvent(leave(3, 'old', false));
  assert.ok(card('lead') && card('here'));
  const dividers = h.elementsById.get('timelineItems').querySelectorAll('.sys-divider');
  assert.equal(dividers.length, 2, 'both removals visible outside collapsed activity');
  h.api.setClusterStatusForTest({ mode: 'HUB', hasMajority: false, notice: 'Working alone.' });
  const warning = h.elementsById.get('quorumBanner');
  assert.equal(warning.textContent, 'Working alone.');
  assert.match(h.elementsById.get('clusterModePill').className, /warn/);
  h.api.setClusterStatusForTest({ mode: 'HUB', notice: 'Working alone.', backupError: 'Backup failed.' });
  assert.equal(warning.textContent, 'Backup failed. Working alone.');
  h.api.setClusterStatusForTest({ mode: 'HUB', hasMajority: true });
  assert.equal(warning.textContent, '');
  h.api.setClusterStatusForTest({ mode: 'SPOKE', backupError: 'Backup failed' });
  assert.equal(warning.textContent, 'Backup failed');
  h.api.setClusterStatusForTest({ mode: 'SPOKE', nodesSource: 'LOCAL', nodes: [{ online: false }] });
  assert.equal(h.elementsById.get('clusterNodesSummary').textContent, 'Nodes (0 online) · Local view');
  h.api.setClusterStatusForTest({ mode: 'SPOKE', nodesSource: 'HUB', nodes: [{ online: true }] });
  assert.equal(h.elementsById.get('clusterNodesSummary').textContent, 'Nodes (1 online) · Hub view');
}
console.log('[PASS] TT-9b: offline removal, Hub and role guards, retry and system notifications');

// TT-9d. Reserved names follow events, and a release needs confirmation and names the session shown.
{
  const reserve = (agentId, expiresAt = '2027-01-26T18:00:00Z') => ({
    channel: 'g', agentId, displayName: agentId, agentGuid: agentId + '-guid', removedAt: '2026-12-27T18:00:00Z',
    removedBy: 'operator', reason: 'offline timeout', expiresAt
  });
  let reserved = [reserve('old'), reserve('kept', '')];
  let reads = 0;
  let failReads = false;
  let release = () => jsonResp(200, {});
  const releases = [];
  const h = createHarness(async (url, init) => {
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.endsWith('/reserved-members')) {
      reads++;
      if (failReads) return jsonResp(500, { error: 'busy' });
      return jsonResp(200, { reservedMembers: url.includes('/g/') ? reserved : [] });
    }
    if (url.endsWith('/release')) {
      releases.push({ url, body: JSON.parse(init.body) });
      return release();
    }
    if (url.includes('/api/channels/')) return jsonResp(200, {
      channel: { name: url.split('/')[3].split('?')[0], coordinatorId: 'lead', lastEventSeq: 0 }, members: [], documents: [], recentEvents: []
    });
    if (url.includes('/api/agents')) return jsonResp(200, { agents: [] });
    return jsonResp(200, {});
  });
  const el = id => h.elementsById.get(id);
  const names = () => el('reservedList').querySelectorAll('strong').map(e => e.textContent);
  const btn = i => el('reservedList').querySelectorAll('button')[i];
  const event = (seq, type, targetId, details = {}) => ({
    seq, channelSeq: seq, channel: 'g', type, actorId: 'operator', targetId, summary: type, details, mentions: []
  });
  const poll = async () => { await h.api.runAgentsPollTick(); await flushMicrotasks(12); };
  h.api.bindUiEvents();
  await h.api.selectChannel('g', true);
  await poll();
  assert.deepEqual(names(), ['old', 'kept']);
  assert.equal(el('reservedPane').style.display, 'flex');
  assert.match(el('reservedList').textContent, /offline timeout/);
  assert.match(el('reservedList').textContent, /Reserved until released/);
  await poll();
  assert.equal(reads, 1, 'a routine roster poll does not read reservations again');

  h.api.setClusterModeForTest('SPOKE');
  assert.equal(btn(0).disabled, true);
  h.api.setClusterModeForTest('HUB');
  const answer = async id => { el(id).click(); await flushMicrotasks(40); };
  btn(0).click();
  assert.match(el('confirmDialogTitle').textContent, /old/);
  assert.equal(el('confirmDialogOkBtn').textContent, 'Release');
  await answer('confirmDialogCancelBtn');
  assert.equal(el('confirmActionDialog').open, false);
  assert.equal(releases.length, 0, 'nothing happens without confirmation');
  release = () => jsonResp(400, { error: 'The reservation has changed' });
  btn(0).click();
  await answer('confirmDialogOkBtn');
  assert.deepEqual(releases, [{ url: '/api/channels/g/members/old/release',
    body: { reason: 'Released by operator via web console', expectedAgentGuid: 'old-guid' } }]);
  assert.match(el('reservedErr').textContent, /has changed/);
  assert.equal(reads, 2, 'a refusal reads the list again');

  release = () => { reserved = [reserve('kept', '')]; return jsonResp(200, {}); };
  btn(0).click();
  await answer('confirmDialogOkBtn');
  assert.deepEqual(names(), ['kept']);
  assert.equal(el('reservedErr').textContent, '');

  // Any event that can change the list refreshes it. A failed read is repeated by the next poll.
  let seq = 0;
  for (const [type, details] of [['MEMBER_LEFT', {}], ['MEMBER_JOINED', {}],
    ['MEMBER_STATUS_UPDATED', { reservationExpired: true }], ['MEMBER_STATUS_UPDATED', { reservationReleased: true }]]) {
    const before = reads;
    h.api.handleLiveEvent(event(++seq, type, 'x', details));
    await poll();
    assert.equal(reads, before + 1, type);
  }
  const before = reads;
  h.api.handleLiveEvent(event(++seq, 'MEMBER_STATUS_UPDATED', 'x', { status: 'BUSY' }));
  await poll();
  assert.equal(reads, before);
  failReads = true;
  h.api.handleLiveEvent(event(++seq, 'MEMBER_LEFT', 'x'));
  await poll();
  assert.deepEqual(names(), ['kept'], 'a failed read keeps the last list');
  failReads = false;
  reserved = [];
  await poll();
  assert.equal(el('reservedPane').style.display, 'none');

  reserved = [reserve('old')];
  h.api.handleLiveEvent(event(++seq, 'MEMBER_LEFT', 'old'));
  await poll();
  assert.deepEqual(names(), ['old']);
  const sent = releases.length;
  btn(0).click();
  await h.api.selectChannel('h', true);
  assert.deepEqual(names(), [], 'another channel does not show these names');
  await answer('confirmDialogOkBtn');
  assert.equal(releases.length, sent, 'a confirmation does not carry over to another channel');
}
console.log('[PASS] TT-9d: reserved names, confirmed release, refresh after events and after failures');

// TT-10b console. Exercise the same script and controls used by the browser.
{
    const member={agentId:'ada',role:'COORDINATOR',presence:'ONLINE',os:'Linux',agentGuid:'session-one'};
    const item=(n,over={})=>({
        taskId:'00000000-0000-4000-8000-'+String(n).padStart(12,'0'),label:'T-'+n,number:n,
        name:'Build '+n,status:'READY',kind:'WORK',assignee:'ada',flags:[],revision:1,
        requirements:{},position:n,dependsOn:[],eligibility:{onlineMatches:['ada']},...over
    });
    const board=(tasks,extra={})=>({tasks,taskHistoryId:'A',taskRevision:1,tasksState:'ESTABLISHED',
        members:[member],coordinator:'ada',...extra});
    const channel=name=>jsonResp(200,{channel:{name},members:[member],recentEvents:[],documents:[]});
    let data=board([item(1),item(2),item(3)]), mutation, read, preview, docs;
    const requests=[];
    const h=createHarness(async(url,opts={})=>{
        if(url.includes('/tasks')){
            const body=opts.body?JSON.parse(opts.body):null;
            requests.push({url,body});
            if(url.endsWith('/preview'))return preview?preview(body):jsonResp(200,{...data,eligibility:{onlineMatches:[]}});
            if(body)return mutation(body);
            return read?read(url):jsonResp(200,data);
        }
        if(url.includes('/docs?'))return docs(url);
        if(url.endsWith('/threads'))return jsonResp(200,{threads:[]});
        if(url.includes('/api/channels/'))return channel(url.split('/')[3].split('?')[0]);
        return jsonResp(200,{});
    });
    const t=h.api.tasks, el=id=>h.elementsById.get(id);
    const runTimer=async ms=>{
        const found=Array.from(h.timers.entries()).find(([,timer])=>timer.ms===ms);
        assert.ok(found,'Expected timer '+ms);
        h.timers.delete(found[0]);
        await found[1].fn();
        await flushMicrotasks(10);
    };
    await h.api.selectChannel('alpha',true);
    t.bindTasks();
    t.taskMode(true);
    await flushMicrotasks(20);
    const rows=()=>el('taskGroups').querySelectorAll('.task-row');
    const button=(node,label)=>node.querySelectorAll('button').find(b=>b.textContent===label);
    assert.equal(rows().length,3);
    const stable=rows()[0];
    t.drawTasks();
    assert.equal(rows()[0],stable);
    assert.ok(el('memberList').textContent.includes('3 queued'));
    el('taskFind').value='T-2';t.drawTasks();
    assert.equal(rows().length,1);
    assert.equal(rows()[0].querySelector('.task-ordinal').textContent,'2.');
    assert.ok(button(rows()[0],'Move up').disabled);
    el('taskFind').value='';
    t.acceptTasks(board(Array.from({length:41},(_,i)=>item(i+1))));
    assert.equal(rows().length,40);
    assert.ok(button(rows()[1],'Move up').disabled);
    const expectStableFocus=(label,selector='button')=>{
        const target=()=>el('taskGroups').querySelectorAll(selector).find(b=>b.textContent.startsWith(label));
        target().focus();t.drawTasks();
        assert.equal(h.docObj.activeElement===target(),true,'Focus stays on '+label);
    };
    expectStableFocus('Next');
    button(el('taskGroups'),'Next').click();
    expectStableFocus('Previous');
    assert.equal(rows()[0].querySelector('.task-ordinal').textContent,'41.');
    t.acceptTasks(data);
    mutation=body=>{
        assert.deepEqual(body.wanted,[item(2).taskId,item(1).taskId,item(3).taskId]);
        data=board([item(2),item(1),item(3)],{taskRevision:2});
        return jsonResp(200,data);
    };
    await t.moveTask(item(2),-1);
    assert.equal(rows()[0].title,item(2).taskId);
    const other=board([item(1,{status:'FAILED'}),item(2,{status:'DONE',result:{verdict:'CHANGES_REQUESTED'}}),
        item(3,{status:'CANCELLED'}),item(4,{assignee:'gone',flags:['ASSIGNEE_LEFT']})],{taskRevision:3});
    t.acceptTasks(other);
    expectStableFocus('Closed','summary');
    for(const status of ['FAILED','CHANGES_REQUESTED','CANCELLED']){
        el('taskStatus').value=status;t.drawTasks();assert.equal(rows().length,1);
    }
    el('taskStatus').value='';t.drawTasks();
    assert.match(el('taskGroups').textContent,/gone · left the channel/);
    assert.match(el('taskGroups').textContent,/⚠ Assignee left/);
    assert.equal(t.taskWatching(),true);
    h.docObj.hidden=true;assert.equal(t.taskWatching(),false);h.docObj.hidden=false;
    assert.ok(h.api.renderMarkdown('See T-17 and T-8',{mode:'message'}).querySelectorAll('.task-ref').length===2);
    for(const [seq,more,links] of [[9001,{},1],[9002,{carriedOver:{key:'M:t:4',machine:'laptop'}},0]])
        assert.equal(h.api.renderCachedEventMarkdown(msgEv(seq,seq,'ch','codex','CARRIED_OVER','See T-17 and #12',more)).querySelectorAll('.task-ref').length,links);
    assert.equal(t.prominentTask({details:{action:'HOLDER_LEFT'}}),true);
    assert.equal(t.prominentTask({details:{action:'CLAIMED'}}),false);
    console.log('[PASS] TT-10b real positions, paging, filtered moves, queue order, attention, linked timeline, member counts');

    const held=(revision,agent='ada')=>item(7,{revision,status:'IN_PROGRESS',claim:{agent,agentGuid:'stable',attempt:1,lastProgressAt:new Date().toISOString()},
        description:'<img src=x onerror=alert(1)> **safe**',name:'<b>hostile</b>',progress:[{summary:'<svg/onload=x>',time:new Date().toISOString()}]});
    const snap=(rev,history='A',agent='ada')=>board([held(rev,agent)],{taskRevision:rev+10,taskHistoryId:history,selected:held(rev,agent)});
    data=snap(1);
    t.work.selected=held(1).taskId;t.acceptTasks(data);
    h.api.tasks.activateDrawerTab('task');t.drawTasks();
    assert.equal(el('taskDetails').querySelectorAll('img,svg').length,0);
    assert.ok(el('taskDetails').textContent.includes('<svg/onload=x>'));
    assert.equal(el('taskDetails').querySelectorAll('strong').length,1);
    el('docEditor').value='unsaved';el('threadMsgBody').value='thread draft';
    const source=button(rows()[0],'Transfer…');
    let focused=false;source.focus=()=>{focused=true;};
    t.openTaskDialog('TRANSFER',held(1),source);
    await runTimer(0);
    t.work.draft.fields.reason.value='reassign';
    const confirm=()=>{el('taskAck').checked=true;t.taskSaveState();};
    confirm();
    el('taskSave').focus();
    const beforePoll=el('taskGroups').childNodes[0];
    await t.refreshTasks();
    assert.ok(el('taskGroups').childNodes[0]===beforePoll,'No board detach during heartbeat');
    assert.equal(el('taskSave').disabled,false,'Focused submit stays focusable while a preview runs');
    assert.equal(el('taskSave').getAttribute('aria-disabled'),'true');
    assert.equal(t.saveTaskDialog(),undefined,'Guard blocks pending submission');
    await runTimer(0);
    assert.ok(h.docObj.activeElement===el('taskSave'));
    let calls=0;
    mutation=body=>{
        calls++;
        assert.equal(body.expectedRevision,calls);
        assert.equal(body.reason,'reassign');
        data=snap(calls+1);
        return jsonResp(409,{...data,task:held(calls+1),conflict:true});
    };
    for(let i=0;i<2;i++){
        confirm();await t.saveTaskDialog();await runTimer(0);
        assert.equal(el('taskAck').checked,false);
        assert.equal(el('taskSave').disabled,true);
        assert.equal(t.work.draft.fields.reason.value,'reassign');
        assert.ok(el('taskConflict').textContent);
        assert.ok(h.docObj.activeElement===el('taskConflict'),'Refusal focuses live explanation');
    }
    assert.equal(calls,2);
    confirm();
    data=snap(1,'B');t.acceptTasks(data);
    assert.equal(el('taskAck').checked,false);
    assert.match(el('taskConflict').textContent,/Hub changed/);
    assert.equal(t.acceptTasks(snap(99,'A')),false);
    t.acceptTasks(snap(2,'B','new-holder'));
    assert.ok(el('taskAckLine').hidden&&el('taskSave').disabled);
    t.closeTaskDialog();assert.ok(focused);
    assert.equal(el('docEditor').value,'unsaved');
    assert.equal(el('threadMsgBody').value,'thread draft');
    console.log('[PASS] TT-10b two 409s, history change, holder change, confirmation scope, focus, safe Markdown, intact drafts');

    const late=deferred();
    read=()=>late.promise;
    const old=t.refreshTasks();
    read=null;data=snap(4,'B');
    await t.refreshTasks();
    late.resolve(jsonResp(200,snap(3,'B')));await old;
    assert.equal(t.work.data.taskRevision,14);
    const host=el('taskDetails'), doc= {document:'<x>.md',version:2,sha256:'bb'};
    docs=url=>{assert.ok(url.includes('version=2'));return jsonResp(200,{content:'wrong revision',summary:{version:3,sha256:'aa'}});};
    t.taskDocument(host,doc);button(host,'<x>.md · v2 · bb').click();await flushMicrotasks(12);
    assert.ok(!host.textContent.includes('wrong revision') && host.textContent.includes('no longer available'));
    docs=()=>jsonResp(403,{error:'private'});
    button(host,'<x>.md · v2 · bb').click();await flushMicrotasks(10);
    assert.equal(host.querySelectorAll('x').length,0);
    t.acceptTasks({...data,spoke:true,readOnly:true,hubUrl:'javascript:bad()'});
    assert.equal(el('taskNotice').querySelectorAll('a').length,0);
    assert.ok(el('newTask').disabled);
    t.acceptTasks({...data,legacyHub:true,readOnly:true});
    assert.match(el('taskNotice').textContent,/predates tasks/);
    t.acceptTasks({...data,tasksState:'PENDING',readOnly:true,reported:2,quorum:2,conflicts:{n:{node:'peer'}}});
    assert.ok(button(el('taskNotice'),'Use this Hub’s tasks'));
    t.acceptTasks({...data,majorityWarning:'No majority',taskError:'Backup failed'});
    assert.match(el('taskNotice').textContent,/Backup failed/);
    assert.match(el('taskNotice').textContent,/No majority/);
    t.openTaskDialog('CREATE',null,el('newTask'));await runTimer(0);
    assert.ok(el('taskPreview').textContent.includes('Matches 0'));
    assert.equal(el('taskSave').disabled,false);
    h.api.setClusterModeForTest('SPOKE');assert.equal(el('taskSave').disabled,true);
    h.api.setClusterModeForTest('HUB');
    const first=deferred();preview=()=>first.promise;t.queuePreview(0);
    const previous=runTimer(0);
    preview=()=>jsonResp(200,{...data,contradiction:true,eligibility:{onlineMatches:[]},warnings:['Needs Linux']});
    t.queuePreview(0);await runTimer(0);
    first.resolve(jsonResp(200,{...data,eligibility:{onlineMatches:['old']}}));await previous;
    assert.ok(el('taskSave').disabled && el('taskPreview').textContent.includes('Needs Linux'));
    preview=null;t.queuePreview(0);await runTimer(0);
    t.work.draft.fields.name.value='Next';t.work.draft.fields.description.value='Start';
    const pending=deferred();mutation=()=>pending.promise;
    const saving=t.saveTaskDialog();
    data=board([],{taskHistoryId:'C'});
    await h.api.selectChannel('beta',true);
    pending.resolve(jsonResp(200,snap(6,'B')));await saving;await flushMicrotasks(20);
    assert.equal(t.work.data.taskHistoryId,'C');
    assert.equal(rows().length,0);
    assert.equal(el('taskDialog').open,false);
    assert.ok(html.includes('aria-live="assertive"') && html.includes('@media(max-width:720px)'));
    console.log('[PASS] TT-10b role and channel fences, stale preview and poll, local banners, exact versions, access loss');

    const heldBoard=(revision,extra={})=>{
        const task={...held(revision),subject:doc,...extra};
        return board([task],{taskHistoryId:'C',taskRevision:revision,selected:task,
            members:[{...member,lastSeenAt:'changed-'+revision,lastToolCallAt:new Date().toISOString()}]});
    };
    data=heldBoard(1);t.work.selected=held(1).taskId;
    t.acceptTasks(data);t.activateDrawerTab('task');t.drawTasks();
    docs=()=>jsonResp(200,{summary:doc,content:'versioned content'});
    const versionButton=button(host,'<x>.md · v2 · bb');
    versionButton.focus();versionButton.click();await flushMicrotasks(15);
    const steadyOpen=button(rows()[0],'Open');
    const noSelection={...data,selected:undefined,serverTime:Date.now()+12000};
    t.acceptTasks(noSelection);
    assert.ok(t.work.detail===data.selected && host.textContent.includes('versioned content'));
    assert.ok(steadyOpen===button(rows()[0],'Open'),'Relative time alone must preserve task controls');
    data=heldBoard(2,{progress:[{summary:'new progress',time:new Date().toISOString()}],flags:['NO_PROGRESS']});
    t.acceptTasks(data);
    assert.ok(host.textContent.includes('versioned content')&&host.textContent.includes('new progress'));
    assert.ok(h.docObj.activeElement===button(host,'<x>.md · v2 · bb'));
    button(host,'Edit').click();
    assert.equal(t.work.draft.original.revision,2);
    t.work.draft.fields.description.value='my edit';
    data=heldBoard(3);t.acceptTasks(data);
    assert.equal(t.work.draft.fields.description.value,'my edit');
    assert.ok(!el('taskAckLine').hidden&&el('taskSave').disabled);
    confirm();assert.equal(el('taskSave').disabled,false);
    data=heldBoard(4,{name:'latest name',description:'their edit'});t.acceptTasks(data);
    assert.equal(el('taskAck').checked,false);
    assert.equal(t.work.draft.fields.name.value,'latest name');
    assert.equal(t.work.draft.fields.description.value,'my edit');
    assert.match(el('taskConflict').textContent,/their edit/);
    let edited;
    mutation=body=>{edited=body;data=heldBoard(5,{description:body.description});return jsonResp(200,data);};
    confirm();await t.saveTaskDialog();
    assert.equal(edited.expectedRevision,4);
    assert.equal(edited.description,'my edit');
    button(host,'Cancel task').click();
    t.work.draft.fields.reason.value='keep reason';
    data=heldBoard(6);t.acceptTasks(data);
    assert.equal(t.work.draft.fields.reason.value,'keep reason');
    confirm();assert.ok(!el('taskSave').disabled);
    t.closeTaskDialog();
    h.window.matchMedia=()=>({matches:true});
    const opener=button(rows()[0],'Open');
    opener.focus();opener.click();
    assert.ok(h.docObj.activeElement===el('drawerHeaderTitle') && el('centerPane').inert);
    await flushMicrotasks(10);
    h.docObj.onTestKey({key:'Escape',preventDefault(){}});
    assert.ok(!el('centerPane').inert && h.docObj.activeElement===opener);
    h.window.matchMedia=()=>({matches:false});
    read=()=>jsonResp(400,{error:'Unknown task T-99'});
    await t.showTask('T-99');
    assert.ok(host.textContent.includes('T-99')&&!el('newTask').disabled);
    console.log('[PASS] TT-10b live drawer, stable focus, retained edits and reasons, local lookup errors');

    // A refusal can redraw or hide the button that opened the dialog. Escape must not lose the focus.
    read=null;
    const escape=()=>el('taskDialog').listeners.get('cancel')[0]({preventDefault(){}});
    const refuse=(revision,extra)=>{
        mutation=()=>{data=heldBoard(revision,extra);return jsonResp(409,{...data,task:data.tasks[0],conflict:true});};
    };
    const active=()=>h.docObj.activeElement;
    data=heldBoard(20);t.work.selected=held(20).taskId;t.work.lookupError='';t.acceptTasks(data);
    const edit=button(host,'Edit');
    edit.focus();edit.click();
    refuse(21,{name:'renamed'});
    await t.saveTaskDialog();
    assert.ok(active()===el('taskConflict'));
    assert.ok(!edit.shown(),'the refusal replaced the button');
    escape();
    assert.equal(t.work.draft,null);
    assert.ok(active()===button(host,'Edit'),'the same button in the details has the focus');

    // The answer of the refusal had no tasks, so they arrive after Escape.
    button(host,'Edit').click();
    mutation=()=>jsonResp(409,{error:'Hub busy'});
    const reading=deferred();read=()=>reading.promise;
    await t.saveTaskDialog();
    escape();
    const beforeRead=active();
    assert.ok(beforeRead===button(host,'Edit'));
    read=null;data=heldBoard(22,{name:'renamed again'});
    reading.resolve(jsonResp(200,data));await flushMicrotasks(20);
    assert.ok(!beforeRead.shown() && active()===button(host,'Edit'),'a later redraw keeps the focus');

    const transfer=button(rows()[0],'Transfer…');
    transfer.focus();transfer.click();await runTimer(0);
    t.work.draft.fields.reason.value='someone else';confirm();
    refuse(23,{status:'DONE',claim:null,result:{summary:'done'}});
    await t.saveTaskDialog();
    assert.match(el('taskConflict').textContent,/Close and reopen/);
    escape();
    assert.ok(active()===el('tasksMode'),'the task is in the closed section now');
    console.log('[PASS] TT-8c2 focus after a refusal, a later redraw and a closed task');
}

// The machines that vote. An offline one can be forgotten on the Hub.
{
  const voter = (id, over = {}) => ({
    storageInstanceId: id, nodeId: id + '-0a1b2c3d', clusterUrl: 'https://' + id + ':18089', online: true, hub: false,
    older: false, lastContactAt: '2026-12-01T10:00:00Z', ...over
  });
  let voters = [voter('desk', { hub: true }), voter('mac', { older: true }), voter('old/laptop', { online: false }),
    voter('new', { change: 'ADD' })];
  let mode = 'HUB';
  let forget = () => jsonResp(200, { pending: false });
  const sent = [];
  const h = createHarness(async (url, init) => {
    if (url.startsWith('/api/machines/')) {
      sent.push([init.method, url]);
      return forget();
    }
    if (url === '/api/channels' || url.startsWith('/api/channels?')) {
      return jsonResp(200, { channels: [], cluster: { mode, voters } });
    }
    return jsonResp(200, { agents: [], channels: [] });
  });
  const el = id => h.elementsById.get(id);
  const rows = () => el('machinesList').childNodes;
  const buttons = () => el('machinesList').querySelectorAll('button');
  const answer = async id => {
    el(id).click();
    await flushMicrotasks(20);
  };
  h.api.bindUiEvents();
  await h.api.loadChannels();
  await flushMicrotasks(10);
  assert.equal(el('machinesSummary').textContent, 'Machines (4)');
  assert.match(rows()[0].textContent, /^desk \[HUB\] · online$/);
  assert.match(rows()[1].textContent, /^mac · online, older version$/);
  assert.match(rows()[2].textContent, /^old\/laptop · offline, last contact .*2026.*Forget this machine$/);
  assert.match(rows()[3].textContent, /^new · online, joining$/);
  assert.equal(buttons().length, 1, 'only an offline machine can be forgotten');

  const button = buttons()[0];
  button.focus();
  await h.api.loadChannels();
  assert.ok(buttons()[0] === button && h.docObj.activeElement === button, 'a poll keeps the focus');
  button.click();
  await flushMicrotasks(5);
  assert.equal(el('confirmDialogTitle').textContent, 'Forget old/laptop?');
  await answer('confirmDialogCancelBtn');
  assert.deepEqual(sent, [], 'nothing happens without a confirmation');

  forget = () => jsonResp(409, { error: 'Update mac first.' });
  buttons()[0].click();
  await answer('confirmDialogOkBtn');
  assert.deepEqual(sent, [['POST', '/api/machines/old%2Flaptop/forget']]);
  assert.equal(el('machinesErr').textContent, 'Could not forget old/laptop — Update mac first.');
  assert.equal(buttons()[0].disabled, false);

  const pending = deferred();
  forget = () => pending.promise;
  buttons()[0].click();
  await answer('confirmDialogOkBtn');
  assert.equal(el('machinesErr').textContent, '');
  assert.equal(buttons()[0].disabled, true, 'one at a time');
  voters = [voters[0], voter('old/laptop', { online: false, change: 'REMOVE' })];
  pending.resolve(jsonResp(200, { pending: true }));
  await flushMicrotasks(30);
  assert.match(rows()[1].textContent, /being forgotten$/);
  assert.equal(buttons().length, 0);

  voters = [voters[0], voter('old/laptop', { online: false })];
  mode = 'SPOKE';
  await h.api.loadChannels();
  assert.equal(buttons()[0].disabled, true, 'the Hub decides');
  voters = [voters[0]];
  await h.api.loadChannels();
  assert.equal(el('machines').style.display, 'none');
}
console.log('[PASS] TT-8c2: machines, last contact, confirmed forgetting');

// The copies on this machine, and what became of their work.
{
  const sent = [];
  let copies = [
    { file: 'a.db', sizeBytes: 1048576, savedAt: '2026-12-28T10:00:00Z', carryOver: 'FAILED', carryOverReason: 'The copy is damaged' },
    { file: 'b.db', sizeBytes: 1048576, savedAt: '2026-12-28T09:00:00Z', carryOver: 'DONE' },
    { file: 'c.db', sizeBytes: 1048576, savedAt: '2026-12-28T08:00:00Z' },
    { file: 'd.db', sizeBytes: 1048576, savedAt: '2026-12-28T07:00:00Z', carryOver: 'TASKS_WAITING' }
  ];
  let retry = () => jsonResp(400, { error: 'It is gone.' });
  const h = createHarness(async (url, init) => {
    if (url === '/api/history-copies/retry') {
      sent.push([init.method, JSON.parse(init.body)]);
      return retry();
    }
    if (url === '/api/channels' || url.startsWith('/api/channels?')) {
      return jsonResp(200, { channels: [], cluster: { mode: 'SPOKE', historyCopies: copies } });
    }
    return jsonResp(200, { agents: [], channels: [] });
  });
  const list = () => h.elementsById.get('savedCopiesList');
  h.api.bindUiEvents();
  await h.api.loadChannels();
  await flushMicrotasks(10);
  assert.deepEqual(Array.from(list().childNodes).map(row => row.textContent), [
    'a.db \u00B7 not carried over: The copy is damaged Try again', 'b.db \u00B7 carried over', 'c.db',
    'd.db \u00B7 carried over except for tasks, which wait for the Hub']);
  const button = list().querySelectorAll('button')[0];
  button.focus();
  await h.api.loadChannels();
  assert.ok(list().querySelectorAll('button')[0] === button, 'a poll keeps the button');
  button.click();
  await flushMicrotasks(20);
  assert.deepEqual(sent, [['POST', { file: 'a.db' }]]);
  assert.equal(h.elementsById.get('savedCopiesErr').textContent, 'Could not start again \u2014 It is gone.');
  retry = () => {
    copies = [{ ...copies[0], carryOver: 'WAITING', carryOverReason: undefined }, ...copies.slice(1)];
    return jsonResp(200, { file: 'a.db', carryOver: 'WAITING' });
  };
  list().querySelectorAll('button')[0].click();
  await flushMicrotasks(20);
  assert.equal(list().childNodes[0].textContent, 'a.db \u00B7 waiting to be carried over');
  assert.equal(list().querySelectorAll('button').length, 0);
  assert.equal(h.elementsById.get('savedCopiesErr').textContent, '');
}
console.log('[PASS] TT-8d: saved copies, their state and another try');

// Another Hub's history replaces what the page shows.
{
  let resets = 0;
  let shared;
  let events = [msgEv(10, 1, 'ch', 'gemini', 'CHAT', 'both'), msgEv(11, 2, 'ch', 'gemini', 'CHAT', 'only here')];
  let docText = 'old text';
  let copies = [];
  const asked = [];
  const posted = [];
  const doc = () => ({ name: 'PLAN.md', version: 3, updatedBy: 'gemini', updatedAt: '2026-12-21T21:00:00Z' });
  const h = createHarness(async (url, init) => {
    if (url.endsWith('/messages') && init && init.method === 'POST') {
      posted.push(JSON.parse(init.body));
      return jsonResp(200, msgEv(90 + posted.length, 40 + posted.length, 'ch', 'operator', 'SUGGESTION', 'sent'));
    }
    if (url.startsWith('/api/channels?') || url === '/api/channels') {
      asked.push(url);
      return jsonResp(200, {
        channels: [{ name: 'ch', lastEventSeq: events.at(-1).seq, lastChannelSeq: events.at(-1).channelSeq },
          { name: 'other', lastEventSeq: 12, lastChannelSeq: 6 }],
        cluster: { mode: 'HUB', historyCopies: copies },
        historyResets: resets,
        ...(shared === undefined ? {} : { resetAfterSeq: shared, resetChannelSeqs: { ch: 1, other: 4 } })
      });
    }
    if (url.includes('?recentEventLimit=60')) return jsonResp(200, { ...snapshotBody('ch', events), documents: [doc()] });
    if (url.includes('/events?afterSeq=')) {
      return jsonResp(200, { events: [], lastSeq: 11, hasMore: false, historyResets: resets });
    }
    if (url.includes('/docs?name=')) return jsonResp(200, { summary: doc(), content: docText });
    if (url.endsWith('/docs')) return jsonResp(200, { documents: [doc()] });
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/threads/')) return jsonResp(200, { root: events[0], replies: [], hasMore: false });
    return jsonResp(200, { agents: [], locks: [], revisions: [] });
  });
  h.storage.set('tigerteam.readCursor.other', JSON.stringify({ lastReadSeq: 12, lastReadChannelSeq: 6 }));
  await h.api.loadChannels();
  await flushMicrotasks(20);
  h.api.handleSseOpen();
  h.api.handleHistoryState({ historyResets: 0 });
  await flushMicrotasks(20);
  assert.equal(h.elementsById.get('savedCopies').style.display, 'none');
  await h.api.openThreadDrawer(11);
  h.elementsById.get('threadMsgBody').value = 'unsent reply';
  h.elementsById.get('msgBody').value = 'unsent message';
  assert.equal(h.api.getState().currentDocVersion, 3);

  resets = 1;
  shared = 10;
  events = [events[0], msgEv(11, 2, 'ch', 'codex', 'CHAT', 'from the other Hub')];
  docText = 'their text';
  copies = [{ file: 'before-one.db', sizeBytes: 1048576, savedAt: '2026-12-28T10:00:00Z' }];
  const before = asked.length;
  h.api.handleHistoryState({ historyResets: 1 });
  await flushMicrotasks(60);
  assert.ok(asked.length > before);
  let state = h.api.getState();
  assert.equal(state.eventsBySeq.get(11).details.body, 'from the other Hub', 'the same number is another message now');
  assert.equal(state.openThreadSeq, null, 'the thread of a replaced message closes');
  assert.equal(h.elementsById.get('msgBody').value, 'unsent message\n\nunsent reply', 'the text is kept');
  assert.match(h.elementsById.get('mainComposerErr').textContent, /unsent reply.*as a Suggestion/);
  assert.equal(h.elementsById.get('msgKind').value, 'SUGGESTION', 'a Directive draft and a moved Comment together are a Suggestion');
  assert.equal(h.elementsById.get('docEditor').value, 'their text', 'the same version number has another text');
  const other = JSON.parse(h.storage.get('tigerteam.readCursor.other'));
  assert.deepEqual(other, { lastReadSeq: 10, lastReadChannelSeq: 4 }, 'new events below the old position are unread');
  assert.equal(h.storage.get('tigerteam.historyResets'), '1');
  assert.equal(h.elementsById.get('savedCopiesList').textContent, 'before-one.db');

  // A draft on a document stays, and saving it needs a decision.
  h.elementsById.get('docEditor').value = 'my draft';
  await h.api.openThreadDrawer(10);
  resets = 2;
  shared = 10;
  await h.api.reconcileCatchUp(state.currentSelectionGen, state.currentSseGen);
  await flushMicrotasks(60);
  state = h.api.getState();
  assert.equal(asked.at(-1), '/api/channels?knownResets=1');
  assert.equal(state.openThreadSeq, 10, 'a thread that both histories share stays open');
  assert.equal(h.elementsById.get('docEditor').value, 'my draft');
  assert.match(h.elementsById.get('docConflictBanner').textContent, /another Hub/);
  assert.equal(state.catchUpIncomplete, false);

  // A moved reply keeps its kind in an empty box, a Directive stays one only beside a Directive,
  // and the next message is sent with that kind (#6468).
  // A subject alone is a draft too (#6483).
  for (const [draft, subject, mainKind, replyKind, expected] of [['', '', 'DIRECTIVE', 'SUGGESTION', 'SUGGESTION'],
    ['', '', 'SUGGESTION', 'DIRECTIVE', 'DIRECTIVE'], ['', '', 'DIRECTIVE', 'DECISION', 'SUGGESTION'],
    ['mine', '', 'SUGGESTION', 'DIRECTIVE', 'SUGGESTION'], ['mine', '', 'DIRECTIVE', 'DIRECTIVE', 'DIRECTIVE'],
    ['', 'An idea', 'SUGGESTION', 'DIRECTIVE', 'SUGGESTION'], ['', '   ', 'SUGGESTION', 'DIRECTIVE', 'DIRECTIVE']]) {
    const text = draft ? draft + '\n\nmoved ' + replyKind : 'moved ' + replyKind;
    h.elementsById.get('msgBody').value = draft;
    h.elementsById.get('msgSubject').value = subject;
    h.api.setMainKindSelection(mainKind);
    await h.api.openThreadDrawer(11, { defaultKind: replyKind });
    h.elementsById.get('threadMsgBody').value = 'moved ' + replyKind;
    resets++;
    shared = 10;
    h.api.handleHistoryState({ historyResets: resets });
    await flushMicrotasks(60);
    assert.equal(h.api.getState().openThreadSeq, null);
    assert.equal(h.elementsById.get('msgBody').value, text);
    assert.equal(h.elementsById.get('msgKind').value, expected,
      replyKind + ' into a ' + mainKind + ' box with "' + draft + '" and subject "' + subject + '"');
    await h.api.sendMainChannelMsg();
    assert.deepEqual({ kind: posted.at(-1).kind, body: posted.at(-1).body }, { kind: expected, body: text });
  }
  assert.equal(posted.length, 7, 'nothing is sent without the operator');
  console.log('[PASS] A replaced history reloads the page state, keeps drafts and lowers read positions');
}

// Approvals: the record at the Hub decides, and the operator sees all of it first.
{
  const approval = (id, over = {}) => ({ approvalId: id, requesterId: 'claude', type: 'ACTION', tool: 'Bash', tier: 'OPERATOR',
    state: 'PENDING', expiresAt: '2026-12-29T12:10:00Z', harness: 'claude-code', cwd: '/w', fingerprint: 'f'.repeat(64), reason: '',
    action: '{"cwd":"/w","harness":"claude-code","input":{"command":"ls <img src=x>\u202e"},"tool":"Bash"}', ...over });
  const event = (seq, id, kind, state, extra = {}, more = {}) => msgEv(seq, seq, 'a', kind === 'PERMISSION_REQUEST' ? 'claude' : 'operator', kind,
    'text', { approval: { approvalId: id, requesterId: 'claude', type: 'ACTION', tier: 'OPERATOR', tool: 'Bash', state, ...more }, ...extra });
  let open = [approval('ap_1')], record = approval('ap_1'), canDecide = true, note = '';
  let policy = { channel: 'a', mode: 'COORDINATOR_ANY', effectiveMode: 'OPERATOR_ONLY', suspended: true, revision: 'r1', exact: [{ fingerprint: 'e'.repeat(64), tool: 'Edit' }] };
  let answer = () => jsonResp(200, {});
  const sent = [];
  const h = createHarness(async (url, init) => {
    if (init && (init.method === 'POST' || init.method === 'PUT')) {
      sent.push([init.method, url, JSON.parse(init.body)]);
      return answer();
    }
    if (/\/approvals(\?state=PENDING)?$/.test(url)) return jsonResp(200, { approvals: open.slice(-200).reverse(), open, approvalsAvailable: !note, note, serverTime: '2026-12-29T12:00:00Z' });
    if (url.includes('/approvals/')) return record.then ? record : jsonResp(200, record);
    if (url.endsWith('/approval-policy')) return jsonResp(200, { policy, canDecide });
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
    if (url.includes('/api/channels/a?')) return jsonResp(200, { ...snapshotBody('a', [event(5, 'ap_1', 'PERMISSION_REQUEST', 'PENDING'),
      msgEv(6, 6, 'a', 'gemini', 'PERMISSION_REQUEST', 'May I push?')]), members: [{ agentId: 'claude', role: 'COLLABORATOR' }, { agentId: 'gemini', role: 'COORDINATOR' }] });
    if (url.includes('/api/channels/b?')) return jsonResp(200, snapshotBody('b', []));
    return jsonResp(200, { agents: [], channels: [] });
  });
  const el = id => h.elementsById.get(id);
  const labels = id => el(id).querySelectorAll('button').map(b => b.textContent);
  h.api.bindUiEvents();
  await h.api.selectChannel('a', true);
  await h.api.refreshApprovals();
  assert.equal(el('tabBtnApprovals').textContent, 'Approvals (1)');
  assert.match(el('approvalList').textContent, /^claudeReview…Tool call: Bash · waits for the operator · (10|9) min left$/);
  const timeline = labels('timelineItems');
  assert.ok(timeline.includes('Review…') && timeline.includes('Reply: approve') && timeline.includes('Reply: deny'));
  assert.ok(!timeline.includes('Approve') && !timeline.includes('Deny'));
  const badges = el('memberList').querySelectorAll('span').filter(s => s.textContent === 'Awaiting approval').map(s => s.style.display);
  assert.deepEqual(badges, ['inline-block', 'none']);

  // The page counts all open requests, not only the 200 newest records.
  open = [approval('ap_1'), ...Array.from({ length: 230 }, (_, i) => approval('ap_x' + i, { requesterId: 'other' }))];
  await h.api.refreshApprovals();
  assert.equal(el('tabBtnApprovals').textContent, 'Approvals (231)');
  assert.ok(labels('timelineItems').includes('Review…'), 'the oldest request is still open');
  open = [approval('ap_1')];
  await h.api.refreshApprovals();

  // Nothing can be allowed before the complete record is here.
  const loading = deferred();
  record = loading.promise;
  const reviewing = h.api.reviewApproval('ap_1');
  assert.ok(el('approvalAllowBtn').disabled && el('approvalDenyBtn').disabled);
  await h.api.decideApproval('ALLOW');
  assert.deepEqual(sent, []);
  loading.resolve(jsonResp(200, approval('ap_1')));
  await reviewing;
  const shown = el('approvalAction').textContent;
  assert.ok(shown.includes('ls <img src=x>') && shown.includes('\\u202e') && !shown.includes('\u202e'), shown);
  assert.ok(el('approvalFingerprint').textContent.includes('f'.repeat(64)));
  assert.equal(el('approvalAllowBtn').disabled, false);
  answer = () => jsonResp(400, { error: 'The request is already DENIED' });
  await h.api.decideApproval('ALLOW');
  assert.equal(el('approvalErr').textContent, 'The request is already DENIED');
  assert.equal(el('approvalDialog').open, true);
  answer = () => jsonResp(200, {});
  open = [];
  await h.api.decideApproval('ALLOW');
  assert.deepEqual(sent.at(-1), ['POST', '/api/channels/a/approvals/ap_1/resolve',
    { decision: 'ALLOW', reason: '', expectedFingerprint: 'f'.repeat(64), addToCoordinatorList: false }]);
  assert.equal(el('approvalDialog').open, false);
  h.api.handleLiveEvent(event(7, 'ap_1', 'DECISION', 'ALLOWED', { threadSeq: 5, broadcast: true }));
  assert.match(el('timelineItems').textContent, /PERMISSION REQUESTALLOWED/);
  assert.equal(el('timelineItems').childNodes.length, 2, 'the decision shows on the card of its request');

  // A number that JavaScript would round appears only as it is in the record.
  record = approval('ap_1', { state: 'EXPIRED', action: '{"cwd":"/w","harness":"x","input":{"n":12345678901234567890},"tool":"t"}' });
  await h.api.reviewApproval('ap_1');
  assert.equal(el('approvalAction').textContent, record.action);
  assert.ok(el('approvalAllowBtn').disabled, 'a closed request cannot be decided');

  // The server's own notices are no advice.
  h.api.handleLiveEvent(event(8, 'ap_1', 'COMMENT', 'EXPIRED', { threadSeq: 6 }, { by: 'system' }));
  assert.equal(h.api.getState().threadsByRootSeq.get(6).hasOperatorAdvice, false);

  assert.equal(el('policySaveBtn').textContent, 'Confirm');
  assert.match(el('policySuspended').textContent, /only the operator allows/);
  assert.equal(el('policyMode').value, 'COORDINATOR_ANY');
  el('policySaveBtn').click();
  await flushMicrotasks(20);
  assert.deepEqual(sent.at(-1), ['PUT', '/api/channels/a/approval-policy', { mode: 'COORDINATOR_ANY', remove: [], revision: 'r1' }]);
  const before = sent.length;
  el('policyExact').querySelectorAll('button')[0].click();
  await flushMicrotasks(10);
  assert.equal(sent.length, before, 'removing from a suspended policy asks first');
  el('confirmDialogCancelBtn').click();
  await flushMicrotasks(10);
  assert.equal(sent.length, before);
  // The change names the policy that was on the screen, also if another one arrives during the question.
  el('policyExact').querySelectorAll('button')[0].click();
  await flushMicrotasks(10);
  policy = { ...policy, revision: 'r2' };
  await h.api.refreshApprovals();
  el('confirmDialogOkBtn').click();
  await flushMicrotasks(20);
  assert.deepEqual(sent.at(-1)[2], { mode: 'COORDINATOR_ANY', remove: ['e'.repeat(64)], revision: 'r1' });

  // On a Spoke without the token, and under an old Hub, the page can only show.
  canDecide = false;
  record = approval('ap_1');
  await h.api.refreshApprovals();
  assert.match(el('approvalsNote').textContent, /TIGERTEAM_OPERATOR_TOKEN/);
  await h.api.reviewApproval('ap_1');
  assert.ok(el('approvalAllowBtn').disabled && el('policySaveBtn').disabled);
  canDecide = true;
  note = 'The active Hub is too old';
  await h.api.refreshApprovals();
  assert.equal(el('approvalsNote').textContent, note);
  assert.ok(el('policySaveBtn').disabled);
  await h.api.selectChannel('b', true);
  assert.equal(el('approvalDialog').open, false, 'another channel closes the dialog');
}
console.log('[PASS] TT-7a approvals: full record before a decision, exact fingerprint, hidden characters, policy, read-only nodes');

// Timeline: short cards for requests, the order of the messages, and the label of a review.
{
  const action = { cwd: '/w', harness: 'claude-code', input: { command: 'git push\norigin main\u202e', description: 'x' }, tool: 'Bash' };
  const body = (text, why) => '`claude` asks to run one tool call.\n\n- Harness: `claude-code`\n- Tool: `Bash`\n- Directory: `/w`\n\n````text\n' + text
    + '\n````' + (why ? "\n\nThe requester's own reason:\n\n```text\n" + why + '\n```' : '') + '\n\nDecides: operator. ID: `ap_1`';
  const event = (seq, id, state, more = {}, extra = {}) => msgEv(seq, seq, 'a', extra.threadSeq ? 'operator' : 'claude', extra.threadSeq ? 'DECISION' : 'PERMISSION_REQUEST',
    'The operator decided.', { subject: 'Tool call: Bash', approval: { approvalId: id, requesterId: 'claude', type: 'ACTION', tier: 'OPERATOR', tool: 'Bash', state,
      expiresAt: '2099-01-01T00:00:00Z', ...more }, ...extra });
  const request = (seq, id, text = JSON.stringify(action), why = 'Release', more = {}) => event(seq, id, 'PENDING', more, { body: body(text, why) });
  const decision = (seq, id, root, state, reason = '', extra = {}) => event(seq, id, state, { resolvedBy: 'operator', resolvedVia: 'web', ...(reason && { reason }) },
    { threadSeq: root, broadcast: true, ...extra });
  const open = id => ({ approvalId: id, requesterId: 'claude', type: 'ACTION', tool: 'Bash', tier: 'OPERATOR', requestSeq: 1, expiresAt: '2099-01-01T00:00:00Z' });
  let listed = [], pages = {}, records = [];
  const start = async (events, order) => {
    const h = createHarness(async url => {
      if (/\/approvals(\?state=PENDING)?$/.test(url)) return jsonResp(200, { approvals: records.filter(r => r.state === 'PENDING' || !url.includes('?')), open: listed, approvalsAvailable: true, serverTime: new Date().toISOString() });
      if (url.endsWith('/approval-policy')) return jsonResp(200, { policy: null, canDecide: true });
      if (url.endsWith('/threads')) return jsonResp(200, { threads: [] });
      const before = /beforeSeq=(\d+)/.exec(url);
      if (before) return jsonResp(200, { events: pages[before[1]] || [], hasMore: false });
      if (url.includes('/api/channels/a?')) return jsonResp(200, snapshotBody('a', events));
      return jsonResp(200, { agents: [], channels: [] });
    });
    if (order) h.storage.set('tigerteam.timelineOrder', order);
    h.api.bindUiEvents();
    await h.api.selectChannel('a', true);
    await h.api.refreshApprovals();
    const el = id => h.elementsById.get(id), rows = () => el('timelineItems').childNodes;
    const outcome = row => row.querySelectorAll('.outcome').map(b => b.textContent + '|' + b.title).join();
    return { ...h, el, rows, outcome, part: (row, sel) => row.querySelectorAll(sel).map(x => x.textContent).join() };
  };

  // Who, what and the outcome. Nothing of the long text, and what cannot be seen shows as a code.
  listed = [open('ap_1')];
  let t = await start([request(10, 'ap_1')]);
  let card = t.rows()[0];
  assert.equal(t.part(card, '.actor-name'), 'claude');
  assert.equal(t.outcome(card), 'PENDING|Pending');
  assert.equal(t.part(card, '.perm-what'), 'Bash git push ⏎ origin main\\u202e (+1 more)');
  assert.equal(t.part(card, '.perm-note'), 'Reason: Release');
  assert.match(card.textContent, /Review…Waits for the operator · \d+ min left/);
  for (const gone of ['Harness', 'Directory', 'Decides', 'ap_1', 'Tool call']) assert.ok(!card.textContent.includes(gone), gone);
  await t.api.openThreadDrawer(10);
  for (const kept of ['Harness', 'Directory', 'Decides', 'git push', 'Tool call: Bash · waits'])
    assert.ok(t.el('threadRootContainer').textContent.includes(kept), 'the thread keeps ' + kept);

  // A decision shows on the request, even before the next list of the Hub, and counts as no new message.
  t.el('eventFeed').scrollHeight = 5000;
  t.api.handleLiveEvent(decision(11, 'ap_1', 10, 'DENIED', 'use the test server'));
  assert.equal(t.rows().length, 1);
  assert.equal(t.outcome(t.rows()[0]), 'DENIED|Denied by operator');
  assert.equal(t.part(t.rows()[0], '.perm-note'), 'Denied by operator: use the test server');
  assert.notEqual(t.el('jumpNewMessagesBtn').style.display, 'inline-block');
  // A filter without the request keeps the decision, which then says who asked for what.
  t.el('kindFilterBar').querySelectorAll = () => [];
  t.el('kindFilterBar').listeners.get('click')[0]({ target: { closest: () => ({ dataset: { filter: 'DECISIONS' } }) } });
  assert.equal(t.rows().length, 1);
  assert.match(t.part(t.rows()[0], '.perm-what'), /^claude: Bash git push/);
  assert.equal(t.outcome(t.rows()[0]), 'DENIED|Denied by operator');
  // And what it hides is no new message.
  t.el('eventFeed').scrollTop = 0;
  t.api.handleLiveEvent(msgEv(12, 12, 'a', 'codex', 'CHAT', 'hidden'));
  assert.notEqual(t.el('jumpNewMessagesBtn').style.display, 'inline-block');
  t.api.handleLiveEvent(msgEv(13, 13, 'a', 'codex', 'DECISION', 'shown'));
  assert.equal(t.el('jumpNewMessagesBtn').textContent, '↓ 1 new message');

  // A signed decision leaves its mark on the card of the request. The end of an unused permission is not signed.
  const signature = { operatorVerified: true, operatorLevel: 'APPROVE', operatorAuthMethod: 'passkey', operatorDevice: 'Laptop' };
  const marks = row => row.querySelectorAll('.badge').map(b => b.textContent).filter(text => /CREATOR|^OPERATOR/.test(text)).join();
  t = await start([request(12, 'ap_1'), decision(13, 'ap_1', 12, 'ALLOWED', '', signature), request(14, 'ap_2'), decision(15, 'ap_2', 14, 'DENIED')]);
  assert.deepEqual(t.rows().map(marks), ['✓ CREATOR · TOUCH', '']);
  t.api.handleLiveEvent(event(16, 'ap_1', 'ALLOWED', { resolvedBy: 'operator' }, { threadSeq: 12 }));
  assert.equal(marks(t.rows()[0]), '✓ CREATOR · TOUCH', 'also after the permission has been used');
  t.api.handleLiveEvent(event(17, 'ap_1', 'EXPIRED', { resolvedBy: 'operator', resolvedVia: 'system' }, { threadSeq: 12 }));
  assert.equal(marks(t.rows()[0]), '');

  // PENDING, ALLOWED, EXPIRED: the highest seq counts, also if it is loaded first. Without its request a decision has a card.
  listed = [];
  pages = { 22: [request(20, 'ap_2'), decision(21, 'ap_2', 20, 'ALLOWED')] };
  t = await start([event(22, 'ap_2', 'EXPIRED', { reason: 'it was not used in time', resolvedBy: 'operator', resolvedVia: 'system' }, { threadSeq: 20 }),
    decision(23, 'ap_9', 5, 'ALLOWED')]);
  assert.equal(t.rows().length, 1);
  assert.equal(t.part(t.rows()[0], '.perm-what'), 'claude: Bash ');
  await t.api.loadEarlierHistory();
  assert.equal(t.rows().length, 2, 'the older decision is on the card of its request');
  assert.equal(t.outcome(t.rows()[0]), 'EXPIRED|Expired');
  assert.equal(t.part(t.rows()[0], '.perm-note'), 'Expired: it was not used in time');

  // A request that the Hub no longer lists, one that arrives after the list, and a decision with a bad signature.
  t = await start([request(30, 'ap_3')]);
  assert.equal(t.outcome(t.rows()[0]), 'NO LONGER OPEN|No longer open');
  t.api.handleLiveEvent(request(31, 'ap_4', '{"cwd":"/w","harness":"h","input":{"n":12345678901234567890},"tool":"t"}', ''));
  assert.equal(t.outcome(t.rows()[1]), 'PENDING|Pending');
  assert.ok(t.part(t.rows()[1], '.perm-what').includes('12345678901234567890'), 'no rounded number');
  t.api.handleLiveEvent(decision(32, 'ap_4', 31, 'ALLOWED', '', { operatorVerification: 'unknown_key' }));
  assert.equal(t.rows().length, 3);
  assert.ok(t.rows()[2].textContent.includes('NOT VERIFIED'));
  // A question, and an action that the server has cut.
  t.api.handleLiveEvent(request(33, 'ap_5', 'May I ```delete``` it?', '', { type: 'QUESTION', tool: '' }));
  assert.equal(t.part(t.rows()[3], '.perm-what'), 'Question May I ```delete``` it?');
  t.api.handleLiveEvent(request(34, 'ap_6', '{"cwd":"/w","harness":"h","input":{"command":"echo aaa', ''));
  assert.equal(t.part(t.rows()[4], '.perm-what'), 'Bash echo aaa …');
  const cut = '{"cwd":"/w","harness":"h","input":{"content":"xxx';
  t.api.handleLiveEvent(request(35, 'ap_7', cut, ''));
  assert.equal(t.part(t.rows()[5], '.perm-what'), 'Bash {"content":"xxx');
  // The list of the Hub has the whole call, and the page keeps its text when the request is closed.
  listed = [open('ap_7')];
  records = [{ ...open('ap_7'), state: 'PENDING', action: cut + '","file_path":"/w/a.txt"},"tool":"Bash"}' }];
  await t.api.refreshApprovals();
  listed = records = [];
  t.api.handleLiveEvent(decision(36, 'ap_7', 35, 'ALLOWED'));
  await t.api.refreshApprovals();
  assert.equal(t.part(t.rows()[5], '.perm-what'), 'Bash /w/a.txt (+1 more)');

  // The first list has closed requests too, so the outcome is right without its event. A newer event counts more.
  records = [{ ...open('ap_8'), state: 'EXPIRED', resolvedBy: 'operator', resolvedVia: 'system', resolutionReason: 'nobody decided in time', action: JSON.stringify(action) },
    { ...open('ap_9'), state: 'ALLOWED', resolvedBy: 'operator', resolvedVia: 'web', resolutionReason: '', action: JSON.stringify(action) }];
  t = await start([request(37, 'ap_8'), request(38, 'ap_9')]);
  assert.deepEqual(t.rows().map(t.outcome), ['EXPIRED|Expired', 'ALLOWED|Allowed by operator']);
  assert.equal(t.part(t.rows()[0], '.perm-note'), 'Expired: nobody decided in time');
  t.api.handleLiveEvent(event(39, 'ap_9', 'EXPIRED', { resolvedBy: 'operator', resolvedVia: 'system', reason: 'it was not used in time' }, { threadSeq: 38 }));
  await t.api.refreshApprovals();
  assert.deepEqual(t.rows().map(t.outcome), ['EXPIRED|Expired', 'EXPIRED|Expired']);
  records = [];

  // The order of the messages. The browser keeps the choice, and the history loads at the old end.
  const say = (seq, kind = 'CHAT', extra = {}) => msgEv(seq, seq, 'a', 'codex', kind, 'm' + seq, extra);
  const lock = seq => say(seq, 'LOCK');
  const seqs = h => h.rows().map(r => h.part(r, '.seq-tag') || r.textContent.replace(/^[▾▸] \d+ activity updates /, ''));
  const layout = h => {
    const items = h.el('timelineItems'), feed = h.el('eventFeed');
    Object.defineProperty(feed, 'scrollHeight', { get: () => items.childNodes.length * 100 });
    items.layout = row => { const top = items.childNodes.indexOf(row) * 100 - feed.scrollTop; return { top, bottom: top + 100 }; };
    return feed;
  };
  pages = { 40: [30, 31, 32].map(n => say(n)).concat(lock(38), lock(39)) };
  const events = [lock(40), lock(41), ...[42, 43, 44, 45, 46, 47, 48, 49].map(n => say(n))];
  t = await start(events);
  assert.equal(t.el('sortOrderBtn').textContent, 'Oldest → Newest ▾');
  assert.equal(t.el('eventFeed').childNodes.at(-1).id, 'timelineItems');
  assert.deepEqual([seqs(t)[0], seqs(t).at(-1)], ['(#40 – #41)', '#49']);
  t.el('sortOrderBtn').click();
  assert.equal(t.storage.get('tigerteam.timelineOrder'), 'newest');
  t = await start(events, 'newest');
  assert.equal(t.el('sortOrderBtn').textContent, 'Newest → Oldest ▴');
  assert.equal(t.el('eventFeed').childNodes.at(-1).id, 'historyTopBar');
  assert.deepEqual([seqs(t)[0], seqs(t).at(-1)], ['#49', '(#40 – #41)']);
  let feed = layout(t);
  const at = text => (seqs(t).indexOf(text) * 100) - feed.scrollTop;
  t.api.handleLiveEvent(say(50));
  assert.deepEqual([feed.scrollTop, seqs(t)[0], t.el('jumpNewMessagesBtn').style.display], [0, '#50', 'none'], 'at the newest end it follows');
  feed.scrollTop = 330;
  const place = at('#47');
  t.api.handleLiveEvent(say(51));
  assert.equal(at('#47'), place, 'what is being read stays in place');
  assert.equal(t.el('jumpNewMessagesBtn').textContent, '↑ 1 new message');
  feed.scrollTop = 900;
  const group = at('(#40 – #41)');
  await t.api.loadEarlierHistory();
  assert.deepEqual(seqs(t).slice(-4), ['(#38 – #41)', '#32', '#31', '#30']);
  assert.equal(at('(#38 – #41)'), group, 'a group that has grown stays in place');
  t.el('jumpNewMessagesBtn').click();
  assert.deepEqual([feed.scrollTop, t.el('jumpNewMessagesBtn').style.display], [0, 'none']);
  // The same the other way round, where a decision disappears into the request that has just been loaded.
  pages = { 60: [say(58), request(59, 'ap_7')] };
  t = await start([decision(60, 'ap_7', 59, 'ALLOWED'), ...[61, 62, 63, 64, 65, 66, 67, 68].map(n => say(n))]);
  feed = layout(t);
  feed.scrollTop = 20;
  const next = at('#61');
  await t.api.loadEarlierHistory();
  assert.deepEqual(seqs(t).slice(0, 3), ['#58', '#59', '#61']);
  assert.equal(at('#61'), next);
  t.api.handleLiveEvent(say(69));
  assert.equal(at('#61'), next);
  assert.equal(t.el('jumpNewMessagesBtn').textContent, '↓ 1 new message');
  // A group that grows above the only visible row, which is its own.
  pages = { 40: [say(30), lock(38), lock(39)] };
  t = await start(events);
  feed = layout(t);
  feed.getBoundingClientRect = () => ({ top: 0, bottom: 50 });
  feed.scrollTop = 20;
  await t.api.loadEarlierHistory();
  assert.deepEqual([seqs(t)[1], at('(#38 – #41)')], ['(#38 – #41)', -20]);
  // Mostly replies, so older messages load at once. The newest one stays in view.
  pages = { 101: [97, 98, 99, 100].map(n => say(n)) };
  t = await start(Array.from({ length: 60 }, (_, i) => say(101 + i, 'COMMENT', i % 10 ? { threadSeq: 101 } : {})));
  feed = layout(t);
  await t.api.selectChannel('a', true);
  await flushMicrotasks();
  assert.equal(t.rows().length, 10);
  assert.equal(feed.scrollTop, feed.scrollHeight);

  // The label of a review: its own field, the subject, then the first line. Real ones are marked with their seq.
  const verdicts = [
    ['APPROVED', { subject: 'T-140 APPROVED', body: 'It was CHANGES_REQUESTED before, and v1 was rejected.' }],
    ['APPROVED', { body: '\n\n**T-140 APPROVED** for v1. It no longer causes premature BLOCKED.\nCHANGES_REQUESTED' }],
    ['APPROVED', { verdict: 'approved', subject: 'CHANGES_REQUESTED' }],
    ['CHANGES_REQUESTED', { verdict: 'REJECTED', subject: 'APPROVED' }],
    ['CHANGES_REQUESTED', { subject: 'v5 — changes requested for signed reset reconciliation' }],
    ['CHANGES_REQUESTED', { subject: 'T-22 CHANGES_REQUESTED', body: 'TT-12b remains approved.' }],
    ['APPROVED', { subject: 'No findings, APPROVED' }],
    ['REVIEW_VERDICT', { subject: 'T-15: TT-12b APPROVED, TT-12c CHANGES_REQUESTED (T-2 v2)' }], // 3605
    ['REVIEW_VERDICT', { subject: 'T-2 v6: two sentences are missing, then TT-12c is approved from my side' }], // 4093
    ['APPROVED', { subject: "I didn't find anything, APPROVED" }],
    ['APPROVED', { subject: 'APPROVED · T-140: tell me if it fails' }],
    ['APPROVED', { subject: 'APPROVED. If it fails, tell me' }],
    ['CHANGES_REQUESTED', { subject: 'CHANGES_REQUESTED, two small fixes before I can approve, then it is done' }],
    ['REVIEW_VERDICT', { subject: 'T-140 v1', body: 'Would be approved if the crash were fixed' }],
    ['REVIEW_VERDICT', { subject: 'Not (yet) approved', body: 'APPROVED' }],
    ...['Approved if CI passes', 'If the regression is fixed, approved', 'APPROVED once CI is green', 'Approved (if CI passes)', 'APPROVED for v1 — if CI passes',
      'If CI passes: approved', 'Approved, pending CI', 'v1 can be approved', 'Almost approved', 'Not approved yet', 'T-140 is no longer approved', 'T-140 isn’t approved yet.', "T-140 wasn't rejected.", 'Approved?', 'Is v3 approved by now?',
      'Linux build PASS', 'UNAPPROVED', 'not '.repeat(50000) + ', approved'].map(subject => ['REVIEW_VERDICT', { subject }]),
  ];
  t = await start(verdicts.map(([, d], i) => msgEv(100 + i, 100 + i, 'a', 'codex', 'REVIEW_VERDICT', d.body || 'x', d)));
  assert.deepEqual(t.rows().map(r => r.querySelectorAll('.badge').at(-1).textContent), verdicts.map(([want]) => want));
}
console.log('[PASS] Timeline: short cards for requests, both orders with the reading position, labels of reviews');

// Brushed-gold icon CSP contract (§4.7): Markdown & raw HTML in messages, threads & docs never create <img> elements, even for same-origin /icon-64.png.
{
  const root1 = msgEv(1, 1, 'a', 'claude', 'CHAT', 'Same-origin ![icon](/icon-64.png) and remote ![ext](https://evil.example/x.png) and ![d](data:image/png;base64,AAAA) plus raw <img src="/icon-64.png" onerror="alert(1)">');
  const reply2 = msgEv(2, 2, 'a', 'codex', 'COMMENT', 'Thread reply ![reply](/favicon.ico) <img src="/icon-32.png">', { threadSeq: 1 });
  const h = createHarness(async (url) => {
    if (url.includes('/threads/1')) {
      return jsonResp(200, {
        channel: 'a', threadSeq: 1, threadChannelSeq: 1, root: root1, replyCount: 1,
        participants: ['claude', 'codex'], notifyOnOperatorReply: ['claude', 'codex'],
        hasOperatorAdvice: false, lastReplySeq: 2, lastReplyAt: '', hasMoreReplies: false, replies: [reply2]
      });
    }
    if (url.endsWith('/threads')) return jsonResp(200, { threads: [{ rootSeq: 1, replyCount: 1 }] });
    if (url.includes('/api/channels/a?')) {
      return jsonResp(200, {
        channel: { name: 'a', coordinatorId: 'gemini', lastEventSeq: 2, lastChannelSeq: 2 },
        members: [{ agentId: 'gemini', role: 'COORDINATOR' }, { agentId: 'claude', role: 'COLLABORATOR' }, { agentId: 'codex', role: 'COLLABORATOR' }],
        documents: [{ name: 'PLAN.md', version: 1, updatedBy: 'gemini' }],
        recentEvents: [root1, reply2]
      });
    }
    if (url.includes('/docs?name=PLAN.md')) {
      return jsonResp(200, {
        summary: { name: 'PLAN.md', version: 1, updatedBy: 'gemini', acl: {} },
        content: '# Plan\n![badge](/icon-64.png)\n<img src="/apple-touch-icon.png">'
      });
    }
    if (url.includes('/docs/revisions')) return jsonResp(200, { revisions: [] });
    return jsonResp(200, { agents: [], channels: [] });
  });
  h.api.bindUiEvents();
  await h.api.selectChannel('a', true);
  await flushMicrotasks(12);
  await h.api.openThreadDrawer(1);
  await flushMicrotasks(8);
  assert.equal(h.elementsById.get('timelineItems').querySelectorAll('img').length, 0, 'Timeline never creates <img> for agent messages');
  assert.equal(h.elementsById.get('threadRootContainer').querySelectorAll('img').length, 0, 'Thread root never creates <img> for agent messages');
  assert.equal(h.elementsById.get('threadRepliesContainer').querySelectorAll('img').length, 0, 'Thread replies never creates <img> for agent messages');
  assert.equal(h.elementsById.get('docPreviewBox').querySelectorAll('img').length, 0, 'Doc preview never creates <img> for document Markdown');
  assert.ok(h.elementsById.get('timelineItems').textContent.includes('[Image: icon]'), 'Markdown image syntax renders safe text placeholder');
  assert.ok(h.elementsById.get('timelineItems').textContent.includes('<img src="/icon-64.png"'), 'Raw HTML <img> is escaped as literal text');
}
console.log('[PASS] TT-12 §4.7 icon contract: message, thread & doc Markdown never creates <img> elements');
console.log('ALL CONSOLE VERIFICATION SUITES PASSED!');
