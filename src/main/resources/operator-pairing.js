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
/*
 * The console's view for pairing a phone: QR code, comparison of the six digits, result. The state
 * is in OperatorPairingService on the Hub, and this view asks for it every second.
 * A plain script without imports. The caller adds the signatures and the requests:
 *
 *   startPairing()                   -> { pairId, qrText, svg }
 *   getStatus(pairId)                -> OperatorPairingService.Status
 *   confirmPairing(pairId, device)   resolves when the device is stored
 *   cancelPairing(pairId)
 *
 * All return promises. An error can have the HTTP status in "status", and its message is shown.
 */
(() => {
  'use strict';

  const SVG = 'http://www.w3.org/2000/svg';
  const POLL_MS = 1000;
  const CLIPBOARD_MS = 120_000;
  const GONE = 410;
  const COPIED = 'Copied. The code works only once and for a short time.';
  const CODE_EXPIRED = 'The copied pairing code has expired and can no longer be used.';
  const OTHER_DEVICE = 'Another device tried to use this code. Cancel and start a new pairing.';
  const CANCELLED = {
    WRONG_SECRET: 'A device tried this pairing with a wrong code three times. The pairing was cancelled.',
    WRONG_REVEAL: 'The device sent a wrong answer. The pairing was cancelled.'
  };

  /** "372 425", or null if it is not a code. A number would have lost its leading zeros. */
  function formatCode(code) {
    return typeof code === 'string' && /^[0-9]{6}$/.test(code) ? code.slice(0, 3) + ' ' + code.slice(3) : null;
  }

  function formatTime(seconds) {
    return Math.floor(seconds / 60) + ':' + String(seconds % 60).padStart(2, '0');
  }

  /** The device chooses its name, so it must not be able to change the text around it. */
  function plainName(name) {
    const text = typeof name !== 'string' ? '' : name.replace(/[\u200E\u200F\u061C\u202A-\u202E\u2066-\u2069]/gu, '')
      .replace(/[\p{White_Space}\p{Cc}]+/gu, ' ').trim();
    return text || 'Unnamed device';
  }

  const hasOnly = (element, allowed) => [...element.attributes].every(a => allowed.includes(a.name));

  /**
   * Accepts only what QrCode.svg() creates, and builds new elements from the checked numbers.
   * Nothing of the parsed document gets into the page. Returns null for anything else.
   */
  function qrElement(document, DOMParser, text) {
    if (typeof text !== 'string') return null;
    const svg = new DOMParser().parseFromString(text, 'image/svg+xml').documentElement;
    if (svg?.namespaceURI !== SVG || svg.localName !== 'svg' || !hasOnly(svg, ['xmlns', 'viewBox', 'shape-rendering']))
      return null;
    const size = /^0 0 ([1-9][0-9]{0,3}) \1$/.exec(svg.getAttribute('viewBox') ?? '')?.[1];
    const [rect, path, ...more] = svg.childNodes;
    if (!size || more.length || rect?.namespaceURI !== SVG || rect.localName !== 'rect' || rect.childNodes.length
      || path?.namespaceURI !== SVG || path.localName !== 'path' || path.childNodes.length
      || !hasOnly(rect, ['width', 'height', 'fill']) || !hasOnly(path, ['fill', 'd'])
      || rect.getAttribute('width') !== size || rect.getAttribute('height') !== size) return null;
    const modules = path.getAttribute('d') ?? '';
    if (!/^M[0-9Mhvz -]+z$/.test(modules)) return null;

    const element = (name, attributes) => {
      const e = document.createElementNS(SVG, name);
      for (const [key, value] of Object.entries(attributes)) e.setAttribute(key, value);
      return e;
    };
    const result = element('svg', { viewBox: `0 0 ${size} ${size}`, 'shape-rendering': 'crispEdges',
      role: 'img', 'aria-label': 'QR code for pairing' });
    result.append(element('rect', { width: size, height: size, fill: '#ffffff' }),
      element('path', { fill: '#000000', d: modules }));
    return result;
  }

  /**
   * Puts the view into root. start() begins a pairing, and close() ends it when the view goes away.
   *
   * browser has document, DOMParser, navigator, performance and the timers. That is window,
   * except in tests.
   */
  function create(root, actions, browser = globalThis) {
    const { document } = browser;
    /** The pairing on the screen. An answer for any other one comes too late. */
    let current = null;
    let copied = null;
    let ticker = null;

    const el = (tag, text, className) => {
      const e = document.createElement(tag);
      if (text) e.textContent = text;
      if (className) e.className = className;
      return e;
    };
    const button = (label, action, className) => {
      const b = el('button', label, className);
      b.type = 'button';
      b.addEventListener('click', action);
      return b;
    };
    const live = (role, className) => {
      const e = el('div', '', className);
      e.setAttribute('role', role);
      e.style.display = 'none';
      return e;
    };
    const say = (element, text) => {
      if (element.textContent !== text) element.textContent = text;
      // The classes of the console hide these elements, so "hidden" would not be enough.
      element.style.display = text ? 'block' : 'none';
    };

    // These stay in the page, so that a screen reader notices new text and a new view does not remove it.
    const warning = live('alert', 'banner');
    const view = el('div');
    const problem = live('alert', 'inline-err');
    const clipboardNote = live('status', 'muted');
    warning.style.color = 'var(--danger)';
    warning.style.fontWeight = '600';
    root.replaceChildren(warning, view, problem, clipboardNote);

    // The step where the operator must look at the other screen, so a habit must not answer it.
    root.addEventListener('keydown', event => {
      if (current?.shown !== 'COMPARING' || event.key !== 'Enter' && event.code !== 'NumpadEnter') return;
      event.preventDefault();
      event.stopPropagation();
    }, true);

    /** Shows a new view. The heading gets the focus, so it is never on a button that decides. */
    function show(pairing, name, heading, content, buttons) {
      pairing.shown = name;
      pairing.time = null;
      const title = el('p');
      title.tabIndex = -1;
      title.style.outline = 'none';
      title.append(...heading);
      const row = el('div', '', 'row');
      row.append(...buttons);
      pairing.buttons = buttons;
      view.replaceChildren(title, ...content, row);
      title.focus();
    }

    function showTime(pairing) {
      if (!pairing.time || pairing.deadline === undefined) return;
      const seconds = Math.max(0, Math.ceil((pairing.deadline - browser.performance.now()) / 1000));
      pairing.time.textContent = 'Time left: ' + formatTime(seconds);
    }

    const newCode = () => button('New code', start, 'primary');

    /** Nothing more happens with this pairing, except that a confirmation can still succeed. */
    function finish(pairing, name, ...text) {
      stop(pairing);
      say(warning, '');
      say(problem, '');
      show(pairing, name, [text[0]], text.slice(1).map(t => el('p', t)), name === 'PAIRED' ? [] : [newCode()]);
    }

    function stop(pairing) {
      pairing.open = false;
      pairing.started = null;
      browser.clearInterval(ticker);
      cleanClipboard();
    }

    function gone(pairing) {
      const text = ['This pairing ended or the Hub changed. Start a new code.'];
      // The Hub can have stored the device before it changed.
      if (pairing.confirmed) text.push('Look at the list of devices first: this device can already be paired.');
      finish(pairing, 'GONE', ...text);
    }

    // ── Clipboard ──

    async function copy(pairing) {
      const text = pairing.started?.qrText;
      if (!text) return;
      try {
        await browser.navigator.clipboard.writeText(text);
      } catch {
        if (pairing === current && pairing.open) say(clipboardNote, 'The clipboard is not available.');
        return;
      }
      browser.clearTimeout(copied?.timer);
      copied = { text, timer: browser.setTimeout(cleanClipboard, CLIPBOARD_MS) };
      if (pairing === current && pairing.open) say(clipboardNote, COPIED);
      else cleanClipboard();
    }

    /**
     * Reads the clipboard only with a permission that the browser already gave. Without one, some
     * browsers would ask the operator, long after the click on the button.
     */
    async function cleanClipboard() {
      if (!copied) return;
      const { text, timer } = copied;
      copied = null;
      browser.clearTimeout(timer);
      let note = CODE_EXPIRED;
      try {
        const { permissions, clipboard } = browser.navigator;
        if ((await permissions.query({ name: 'clipboard-read' })).state === 'granted') {
          if (await clipboard.readText() === text) await clipboard.writeText('');
          note = '';
        }
      } catch {
        // Not every browser knows this permission, and a page in the background may not read.
      }
      if (!copied) say(clipboardNote, note);
    }

    // ── Pairing ──

    async function start() {
      if (current?.shown === 'STARTING') return;
      if (current?.open) stop(current);
      const pairing = current = { open: true };
      say(warning, '');
      say(problem, '');
      say(clipboardNote, '');
      show(pairing, 'STARTING', ['Confirm with your passkey to create a pairing code.'], [], []);
      let started;
      try {
        started = await actions.startPairing();
      } catch (e) {
        if (pairing === current) {
          finish(pairing, 'FAILED', 'The pairing did not start.');
          say(problem, message(e));
        }
        return;
      }
      pairing.id = started.pairId;
      if (pairing !== current) {
        abandon(pairing);
        return;
      }
      pairing.started = started;
      showWaiting(pairing);
      ticker = browser.setInterval(() => tick(pairing), POLL_MS);
      tick(pairing);
    }

    function tick(pairing) {
      showTime(pairing);
      if (!pairing.polling) poll(pairing);
    }

    async function poll(pairing) {
      pairing.polling = true;
      try {
        const status = await actions.getStatus(pairing.id);
        if (pairing === current && pairing.open) update(pairing, status);
      } catch (e) {
        if (pairing !== current || !pairing.open) return;
        if (e?.status === GONE) gone(pairing);
        else pollProblem(pairing, 'The state of the pairing is unknown. Trying again. ' + message(e));
      } finally {
        pairing.polling = false;
      }
    }

    /** Only the next good answer removes this one. Other problems stay until the next action. */
    function pollProblem(pairing, text) {
      pairing.pollFailed = true;
      say(problem, text);
    }

    function update(pairing, status) {
      const known = ['WAITING', 'CLAIMED', 'COMPARING', 'PAIRED', 'CANCELLED', 'EXPIRED'].includes(status?.state);
      const code = formatCode(status?.code);
      if (!known || status.pairId !== pairing.id || status.state === 'COMPARING' && !(code && status.device)) {
        // Without the code there is nothing to compare, so no view may offer to confirm.
        if (pairing.shown === 'COMPARING') showClaimed(pairing, pairing.name);
        pollProblem(pairing, 'The server sent an answer that this page does not understand.');
        return;
      }
      if (pairing.pollFailed) {
        pairing.pollFailed = false;
        say(problem, '');
      }
      pairing.deadline = browser.performance.now() + status.remainingSeconds * 1000;
      pairing.name = plainName(status.deviceName);
      switch (status.state) {
        case 'CLAIMED':
          if (pairing.shown !== 'CLAIMED') showClaimed(pairing, pairing.name);
          break;
        case 'COMPARING':
          // What is signed must be what was on the screen, so another device or code is a new view.
          if (pairing.shown !== 'COMPARING' || pairing.code !== code
            || JSON.stringify(pairing.device) !== JSON.stringify(status.device))
            showComparing(pairing, code, status.device);
          break;
        case 'PAIRED':
          finish(pairing, 'PAIRED', 'Paired');
          return;
        case 'CANCELLED':
          finish(pairing, 'CANCELLED', CANCELLED[status.reason] ?? 'The pairing was cancelled.');
          return;
        case 'EXPIRED':
          finish(pairing, 'EXPIRED', 'The pairing code has expired.');
          return;
      }
      say(warning, status.otherDevice === true ? OTHER_DEVICE : '');
      showTime(pairing);
    }

    function showWaiting(pairing) {
      const qr = qrElement(document, browser.DOMParser, pairing.started.svg);
      const frame = el('div');
      if (qr) {
        // White in dark mode too: the margin belongs to the code, and a phone needs it.
        Object.assign(frame.style, { background: '#ffffff', colorScheme: 'light', padding: '8px', width: '280px',
          maxWidth: '100%', boxSizing: 'border-box', margin: '0 auto' });
        frame.style.setProperty('forced-color-adjust', 'none');
        qr.style.display = 'block';
        frame.append(qr);
      } else {
        frame.textContent = 'The QR code cannot be shown. Copy the pairing code instead.';
      }
      const time = el('p', '', 'muted');
      show(pairing, 'WAITING', ['Scan this code in the TigerTeam app.'], [frame, time],
        [button('Copy pairing code', () => copy(pairing)), cancelButton(pairing, 'Cancel')]);
      pairing.time = time;
    }

    function showClaimed(pairing, name) {
      pairing.started = null;
      const time = el('p', '', 'muted');
      show(pairing, 'CLAIMED', [el('bdi', name), ' scanned the code — verifying keys…'], [time],
        [cancelButton(pairing, 'Cancel')]);
      pairing.time = time;
    }

    function showComparing(pairing, code, device) {
      pairing.started = null;
      Object.assign(pairing, { code, device });
      const name = el('bdi', pairing.name);
      const digits = el('strong', code);
      name.style.fontWeight = '600';
      Object.assign(digits.style, { fontSize: '1.6em', whiteSpace: 'nowrap', fontVariantNumeric: 'tabular-nums' });
      const time = el('p', '', 'muted');
      show(pairing, 'COMPARING', [name, ' wants to be paired. Does it show ', digits, '?'], [time],
        [button('They match', () => confirm(pairing, device)), cancelButton(pairing, 'They differ')]);
      pairing.time = time;
    }

    /** Runs one action of a button. Until it ends, no button of this view does anything. */
    async function act(pairing, action, failed) {
      if (pairing !== current || !pairing.open || pairing.busy) return false;
      pairing.busy = true;
      const { buttons } = pairing;
      for (const b of buttons) b.disabled = true;
      say(problem, '');
      try {
        await action();
        return true;
      } catch (e) {
        if (pairing !== current || !pairing.open) return false;
        if (e?.status === GONE) gone(pairing);
        else {
          pairing.pollFailed = false;
          say(problem, failed + message(e));
        }
        return false;
      } finally {
        pairing.busy = false;
        for (const b of buttons) b.disabled = false;
      }
    }

    async function confirm(pairing, device) {
      const done = await act(pairing, () => {
        pairing.confirmed = true;
        return actions.confirmPairing(pairing.id, device);
      }, 'The device is not confirmed yet. ');
      // Also if a request for the state said in the meantime that the pairing is over.
      if (done && pairing === current && pairing.shown !== 'PAIRED') finish(pairing, 'PAIRED', 'Paired');
    }

    function cancelButton(pairing, label) {
      return button(label, async () => {
        const done = await act(pairing, () => actions.cancelPairing(pairing.id), 'The pairing was not cancelled. ');
        if (done && pairing === current && pairing.open)
          finish(pairing, 'CANCELLED', label === 'They differ'
            ? 'The codes differ, so the device was not paired.' : 'The pairing was cancelled.');
      });
    }

    async function abandon(pairing) {
      try {
        await actions.cancelPairing(pairing.id);
      } catch {
        // It then ends by itself after a few minutes, and nobody can confirm it here any more.
      }
    }

    /** Cancels an open pairing and empties the view. start() can be called again later. */
    function close() {
      const pairing = current;
      current = null;
      if (pairing?.open) {
        stop(pairing);
        if (pairing.id) abandon(pairing);
      }
      for (const e of [warning, problem, clipboardNote]) say(e, '');
      view.replaceChildren();
    }

    return { start, close };
  }

  function message(error) {
    return typeof error?.message === 'string' ? error.message : '';
  }

  globalThis.TigerTeamPairing = { create, qrElement, formatCode, formatTime, plainName };
})();
