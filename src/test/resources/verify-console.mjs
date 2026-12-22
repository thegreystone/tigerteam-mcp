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
  focus() {}
  scrollIntoView() {}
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
  const docObj = {
    hidden: false,
    getElementById(id) {
      if (!elementsById.has(id)) {
        const el = new FakeNode(1, 'DIV');
        el.id = id;
        elementsById.set(id, el);
      }
      return elementsById.get(id);
    },
    createElement(tag) { return new FakeNode(1, tag); },
    createTextNode(txt) { const t = new FakeNode(3, '#text'); t._textContent = String(txt ?? ''); return t; },
    querySelectorAll() { return []; },
    addEventListener() {}
  };

  const sandbox = {
    __TT_TEST_HOOK__: true,
    __TT_SKIP_AUTO_BOOT__: true,
    window: { location: { origin: 'http://127.0.0.1:8089' } },
    document: docObj,
    navigator: { clipboard: { writeText: async () => {} } },
    localStorage: {
      getItem: (k) => storage.has(k) ? storage.get(k) : null,
      setItem: (k, v) => storage.set(k, String(v))
    },
    URL,
    fetch: (...args) => fetchHandler(...args),
    setTimeout: () => 1,
    clearTimeout: () => {},
    setInterval: () => 1,
    clearInterval: () => {},
    console
  };
  sandbox.globalThis = sandbox;
  vm.runInNewContext(scriptSource, sandbox, { filename: 'tigerteam-console.js' });
  return { api: sandbox.__TT_CONSOLE_EXPORT__, elementsById, storage, docObj };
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
  assert.equal(h.api.getState().threadSelectedKind, 'ADVICE');
  assert.equal(h.elementsById.get('threadBroadcastChk').checked, true);
  assert.equal(h.elementsById.get('threadMsgBody').value, 'Hold on, server is restarting');
  await h.api.submitThreadReply();
  assert.deepEqual(sentReplies, [{ kind: 'ADVICE', body: 'Hold on, server is restarting', replyToSeq: 60, broadcast: true }]);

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
console.log('ALL CONSOLE VERIFICATION SUITES PASSED!');
