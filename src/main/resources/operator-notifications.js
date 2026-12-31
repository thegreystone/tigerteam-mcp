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
 * Decides which events notify the operator, and lets all tabs of a browser notify only once.
 * A plain script without imports, so that the console can include it as it is. The filter has the
 * same test cases as the one in the iOS app: operator-notification-filter-vectors.json.
 */
(() => {
  'use strict';

  const OPERATOR = 'operator';
  const APPROVAL_TEXT = 'An approval is waiting';
  const PREVIEW_LENGTH = 120;
  const MAX_SINGLE = 3;

  const same = (value, name) => typeof value === 'string' && value.toLowerCase() === name;
  const names = list => Array.isArray(list) && list.some(value => same(value, OPERATOR));
  const positive = value => Number.isSafeInteger(value) && value > 0;

  /** Unknown values become the defaults: off, with approvals, without replies. */
  function settings(raw) {
    const given = raw && typeof raw === 'object' ? raw : {};
    return {
      messages: ['addressed', 'all'].includes(given.messages) ? given.messages : 'off',
      approvals: given.approvals !== false,
      repliesToMe: given.repliesToMe === true,
      enabledAt: typeof given.enabledAt === 'string' ? given.enabledAt : ''
    };
  }

  /** The messages whose senders the filter needs for a reply, or null for any other event. */
  function thread(event) {
    const details = event?.details;
    if (event?.type !== 'MESSAGE_POSTED' || !positive(details?.threadSeq)) return null;
    return { root: details.threadSeq, parent: positive(details.replyToSeq) ? details.replyToSeq : details.threadSeq };
  }

  /**
   * The first rule that applies decides. senders has the actorId of the two messages of thread(),
   * or null where it is unknown. position is the last seq that was handled in this channel.
   */
  function filter(event, rawSettings, position, senders) {
    const chosen = settings(rawSettings);
    const details = event?.details ?? {};
    const answer = (rule, notify) => ({ rule, notify });
    if (chosen.messages === 'off') return answer(1, false);
    if (event?.type !== 'MESSAGE_POSTED' || event.housekeeping === true || event.actorId === OPERATOR
      || details.kind === 'TASK') return answer(2, false);
    // A time that cannot be read compares as false, and so the event counts as old.
    if (!(Date.parse(event.createdAt) >= Date.parse(chosen.enabledAt)) || !positive(event.seq)
      || event.seq <= position) return answer(3, false);
    if (details.kind === 'PERMISSION_REQUEST') return answer(4, chosen.approvals);
    if (chosen.messages === 'all') return answer(5, true);
    if (names(event.mentions) && !names(details.autoMentions)) return answer(6, true);
    return answer(7, chosen.repliesToMe && thread(event) !== null
      && (senders?.root === OPERATOR || senders?.parent === OPERATOR));
  }

  /** One line without control characters and without marks that change the direction of the text. */
  function plain(value) {
    return typeof value !== 'string' ? '' : value.replace(/[\u202A-\u202E\u2066-\u2069]/gu, '')
      .replace(/[\p{White_Space}\p{Cc}]+/gu, ' ').trim();
  }

  /** Never has a command, a subject or a summary. The length counts Unicode code points. */
  function content(event) {
    const details = event.details ?? {};
    if (details.kind === 'PERMISSION_REQUEST') return { sender: '', channel: '', text: APPROVAL_TEXT };
    return {
      sender: plain(event.actorId),
      channel: plain(event.channel),
      text: details.approval ? '' : [...plain(details.body)].slice(0, PREVIEW_LENGTH).join('')
    };
  }

  const historyKey = (history, channel) =>
    JSON.stringify([history.storageInstanceId, history.historyResets, channel]);

  /** What to show for the hits of one page or one interruption. */
  function present(hits) {
    if (hits.length > MAX_SINGLE) {
      const last = hits.at(-1);
      return [{ sender: '', channel: '', text: hits.length + ' new messages', event: null,
        tag: 'tigerteam.summary.' + historyKey(last.history, last.event.channel) + last.event.seq }];
    }
    // The browser replaces a notification with the same tag silently. After a reset another event
    // can have the same seq, so the tag names the history too.
    return hits.map(hit => ({ ...content(hit.event), event: hit.event,
      tag: 'tigerteam.' + historyKey(hit.history, hit.event.channel) + hit.event.seq }));
  }

  /**
   * The position of all tabs, or null if this browser cannot share one. The console then offers no
   * notifications. Access to localStorage can throw by itself.
   */
  function positions(browser = globalThis) {
    let storage, locks;
    try {
      storage = browser.localStorage;
      locks = browser.navigator.locks;
      if (typeof locks.request !== 'function') return null;
      const probe = 'tigerteam.notify.probe';
      storage.setItem(probe, '1');
      const works = storage.getItem(probe) === '1';
      storage.removeItem(probe);
      if (!works) return null;
    } catch (_e) {
      return null;
    }

    const read = key => {
      const saved = storage.getItem(key);
      return saved !== null && /^\d{1,15}$/.test(saved) ? Number(saved) : null;
    };
    const known = (history, channel) => typeof history?.storageInstanceId === 'string'
      && history.storageInstanceId !== '' && Number.isSafeInteger(history.historyResets)
      && history.historyResets >= 0 && typeof channel === 'string' && channel !== '';
    const locked = (history, channel, work) => {
      const key = 'tigerteam.notify.position.' + historyKey(history, channel);
      return locks.request(key, () => work(key));
    };

    return {
      /**
       * Has to run before handle, with the last seq that the server has in this channel. It
       * changes nothing if a tab knows this history of the channel already.
       */
      async start(history, channel, lastSeq) {
        if (!known(history, channel) || !Number.isSafeInteger(lastSeq) || lastSeq < 0) return false;
        try {
          return await locked(history, channel, key => {
            if (read(key) === null) storage.setItem(key, String(lastSeq));
            return true;
          });
        } catch (_e) {
          return false;
        }
      },

      /**
       * Returns the hits among these events of one channel. The new position is saved before the
       * caller can show anything. If that fails there are no hits, because other tabs would repeat
       * them. senders(event) gives the second argument of the filter's reply rule. It is called
       * before the lock is taken, as it may have to ask the server.
       */
      async handle(history, channel, events, rawSettings, senders = () => null) {
        if (!known(history, channel)) return [];
        const mine = events.filter(event => event?.channel === channel && positive(event.seq))
          .sort((a, b) => a.seq - b.seq);
        if (mine.length === 0) return [];
        const from = await Promise.all(mine.map(async event => {
          try {
            return thread(event) === null ? null : await senders(event);
          } catch (_e) {
            return null;
          }
        }));
        try {
          return await locked(history, channel, key => {
            let position = read(key);
            if (position === null) return [];
            const hits = [];
            mine.forEach((event, i) => {
              if (filter(event, rawSettings, position, from[i]).notify) hits.push({ history, event });
              position = Math.max(position, event.seq);
            });
            storage.setItem(key, String(position));
            return hits;
          });
        } catch (_e) {
          return [];
        }
      }
    };
  }

  globalThis.TigerTeamNotifications = Object.freeze({ settings, thread, filter, content, present, positions });
})();
