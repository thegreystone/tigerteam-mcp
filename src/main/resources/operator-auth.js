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
 * Signs the requests of the console with the operator's passkey, or with a session that one touch
 * of the passkey opens. OperatorProofs checks the result on the server (TT-12c §2.2).
 * A plain script without imports.
 *
 * The private key of a session stays inside create(): never in IndexedDB or another storage, where
 * a program of the same user could read it from the files of the browser. So a session ends with
 * the page, after 30 minutes without activity, and after 8 hours.
 */
(() => {
  'use strict';

  const RP_ID = 'localhost';
  const KEY_TYPES = new Map([[-7, 'webauthn_es256'], [-257, 'webauthn_rs256']]);
  const CLAIMS_LABEL = 'tigerteam-operator-claims-v1';
  const SESSION_CERT_LABEL = 'tigerteam-session-cert-v1';
  const PASSKEY_REQUEST_LABEL = 'tigerteam-passkey-request-v1';
  const MAX_CLAIMS_BYTES = 16 * 1024;
  const SESSION_MS = 8 * 60 * 60 * 1000;
  const IDLE_MS = 30 * 60 * 1000;
  /** A session this close to its end is not used any more, because the request takes time too. */
  const MARGIN_MS = 60 * 1000;
  /** The server accepts a request for 5 minutes, and that includes the time of the touch. */
  const TOUCH_TIMEOUT_MS = 2 * 60 * 1000;

  const SIGN = ['read', 'postMessage', 'writeDocument', 'createChannel', 'forceReleaseLock', 'task.create',
    'task.update', 'task.transfer', 'task.reorder', 'task.useHub', 'pairCancel', 'retryCarryOver'];
  const APPROVE = ['setApprovalPolicy', 'setCoordinator', 'removeMember', 'resetSession', 'releaseName',
    'forgetMachine', 'enrollRoot', 'pairStart', 'pairDevice', 'revokeDevice', 'setOperatorName', 'resetOperator'];
  /** Long texts are sent next to the claims, and the claims have their hash. */
  const HASHES = { body: 'bodySha256', content: 'contentSha256', initialPlan: 'initialPlanSha256',
    description: 'descriptionSha256' };

  /** The code is one of the server, or touch_failed, session_needed or closed. */
  class AuthError extends Error {
    constructor(code, message, cause) {
      super(message, { cause });
      this.name = 'AuthError';
      this.code = code;
    }
  }

  // ── Bytes ──

  const utf8 = text => new TextEncoder().encode(text);
  const bytesOf = value => typeof value === 'string' ? utf8(value) : new Uint8Array(value);
  const hex = bytes => Array.from(bytes, b => b.toString(16).padStart(2, '0')).join('');

  function join(...parts) {
    const all = new Uint8Array(parts.reduce((sum, part) => sum + part.length, 0));
    let at = 0;
    for (const part of parts) {
      all.set(part, at);
      at += part.length;
    }
    return all;
  }

  /** The length of each part as 4 bytes, big endian, and then the part. */
  function enc(...parts) {
    return join(...parts.map(bytesOf).flatMap(bytes => {
      const length = new Uint8Array(4);
      new DataView(length.buffer).setUint32(0, bytes.length);
      return [length, bytes];
    }));
  }

  function b64u(value) {
    let text = '';
    for (const b of bytesOf(value)) text += String.fromCharCode(b);
    return btoa(text).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '');
  }

  function b64uDecode(text) {
    return Uint8Array.from(atob(text.replaceAll('-', '+').replaceAll('_', '/')), c => c.charCodeAt(0));
  }

  const sha256 = async value => new Uint8Array(await crypto.subtle.digest('SHA-256', bytesOf(value)));
  const sha256Hex = async value => hex(await sha256(value));

  const claimsInput = claims => enc(CLAIMS_LABEL, claims);
  const sessionCertInput = cert => enc(SESSION_CERT_LABEL, cert);
  /** Its hash is the challenge of the proof, and as hex the transcript that the operator approves. */
  const passkeyRequestInput = r => enc(PASSKEY_REQUEST_LABEL, r.clusterId, r.requestId, r.deviceId, r.deviceName,
    r.key.keyId, r.key.publicKeySpki, r.key.credentialId);
  const webauthnChallenge = async input => b64u(await sha256(input));

  /**
   * Like String.isWellFormed(), which older browsers and Node 18 do not have. With the flag u, a
   * pair of surrogates is one character, so only half a pair matches.
   */
  const wellFormed = text => !/[\ud800-\udfff]/u.test(text);

  /**
   * JSON of an object, which is refused if JSON would silently change a value: the server compares
   * what was signed with what it stores.
   */
  function exactJson(object) {
    return JSON.stringify(object, (name, value) => {
      const good = value === null || typeof value === 'boolean' || typeof value === 'object'
        || typeof value === 'number' && Number.isSafeInteger(value)
        || typeof value === 'string' && wellFormed(value);
      if (!good) throw new TypeError(`"${name}" has a value that cannot be signed.`);
      return value;
    });
  }

  /**
   * The same ECDSA signature in DER with the shortest numbers. Some authenticators add zeros, and
   * the server accepts only one form.
   */
  function strictDer(signature) {
    const der = new Uint8Array(signature);
    const bad = () => new AuthError('bad_signature', 'The passkey returned a signature that cannot be read.');
    let at = 0;
    const header = tag => {
      if (der[at++] !== tag) throw bad();
      let length = der[at++];
      if (length === 0x81) length = der[at++];
      if (!(length <= der.length - at)) throw bad();
      return length;
    };
    const number = () => {
      const end = header(0x02) + at;
      while (at < end - 1 && der[at] === 0) at++;
      const digits = der.slice(at, end);
      if (digits.length < 1 || digits.length > 32) throw bad();
      at = end;
      return digits[0] & 0x80 ? join([0], digits) : digits;
    };
    if (header(0x30) !== der.length - at) throw bad();
    const [r, s] = [number(), number()];
    if (at !== der.length) throw bad();
    return join([0x30, r.length + s.length + 4, 0x02, r.length], r, [0x02, s.length], s);
  }

  // ── Passkey ──

  /** A browser refuses a second question while the first one is open, so they wait for each other. */
  let lastTouch = Promise.resolve();
  function touch(ask) {
    const result = lastTouch.then(async () => {
      try {
        return await ask();
      } catch (e) {
        if (e instanceof AuthError || e instanceof TypeError) throw e;
        throw new AuthError('touch_failed', 'The passkey was not confirmed.', e);
      }
    });
    // Without the result: it can have the key of a session, which must not outlive the session.
    lastTouch = result.then(() => {}, () => {});
    return result;
  }

  const descriptor = credentialId => ({ type: 'public-key', id: b64uDecode(credentialId) });

  /**
   * Creates a passkey, but does not register it. Returns the key as the server stores it.
   *
   * name: the operator's name, or empty. known: the credential IDs that are registered already.
   */
  function createPasskey({ name = '', known = [] } = {}) {
    return touch(async () => {
      const { rawId, response } = await navigator.credentials.create({ publicKey: {
        rp: { id: RP_ID, name: 'TigerTeam MCP' },
        user: { id: crypto.getRandomValues(new Uint8Array(32)), name: name || 'operator',
          displayName: name || 'TigerTeam Operator' },
        pubKeyCredParams: [...KEY_TYPES.keys()].map(alg => ({ type: 'public-key', alg })),
        authenticatorSelection: { userVerification: 'required', residentKey: 'preferred' },
        attestation: 'none',
        excludeCredentials: known.map(descriptor),
        challenge: crypto.getRandomValues(new Uint8Array(32)),
        timeout: TOUCH_TIMEOUT_MS
      } });
      const keyType = KEY_TYPES.get(response.getPublicKeyAlgorithm());
      const spki = response.getPublicKey();
      if (!keyType || !spki) throw new AuthError('bad_key', 'This kind of passkey is not supported.');
      return { keyId: await sha256Hex(spki), keyType, level: 'APPROVE', publicKeySpki: b64u(spki),
        credentialId: b64u(rawId), rpId: RP_ID };
    });
  }

  /** What a person compares on two screens. */
  const fingerprint = key => key.keyId.slice(0, 16);

  /** Call it only inside touch(). */
  async function assertion(key, input) {
    const { response } = await navigator.credentials.get({ publicKey: {
      rpId: RP_ID,
      challenge: await sha256(input),
      allowCredentials: [descriptor(key.credentialId)],
      userVerification: 'required',
      timeout: TOUCH_TIMEOUT_MS
    } });
    const sig = key.keyType === 'webauthn_es256' ? strictDer(response.signature) : response.signature;
    return { v: 1, type: 'webauthn', authenticatorData: b64u(response.authenticatorData),
      clientDataJSON: b64u(response.clientDataJSON), sig: b64u(sig) };
  }

  const signWithPasskey = (key, input) => touch(() => assertion(key, input));

  // ── Claims ──

  /** An unknown action is an error, so that a new one cannot get the lower level by accident. */
  function levelOf(action, fields = {}) {
    if (action === 'resolveApproval' && fields.decision === 'DENY') return 'SIGN';
    if (action === 'resolveApproval' && fields.decision === 'ALLOW') return 'APPROVE';
    if (SIGN.includes(action)) return 'SIGN';
    if (APPROVE.includes(action)) return 'APPROVE';
    throw new TypeError('Unknown action or decision: ' + action);
  }

  /**
   * Signs for one passkey of this browser.
   *
   * clusterId, key: from createPasskey() or the list of devices. nameId: the current name of the
   * operator, or "".
   */
  function create({ clusterId, key, nameId = '' }) {
    /** { certificate for the proof, private key, certificate ID, end, last activity } */
    let session = null;
    let opening = null;
    let timer = null;
    let closed = false;

    // ── Session ──

    function endSession() {
      session = null;
      clearTimeout(timer);
    }

    const sessionEnd = s => Math.min(s.expiresAtMs - MARGIN_MS, s.activeMs + IDLE_MS);

    /** The timer can be late, for example after sleep. So every use looks at the time too. */
    function liveSession() {
      if (session && Date.now() >= sessionEnd(session)) endSession();
      return session;
    }

    function watchSession() {
      clearTimeout(timer);
      if (liveSession()) timer = setTimeout(watchSession, sessionEnd(session) - Date.now());
    }

    /** The operator did something. Does not bring back a session that has ended. */
    function active() {
      if (liveSession()) session.activeMs = Date.now();
    }

    /** One touch, and then SIGN actions need none until the session ends. */
    function openSession() {
      if (liveSession()) return Promise.resolve();
      opening ??= mint().finally(() => { opening = null; });
      return opening;
    }

    async function mint() {
      const pair = await crypto.subtle.generateKey({ name: 'ECDSA', namedCurve: 'P-256' }, false, ['sign', 'verify']);
      const spki = new Uint8Array(await crypto.subtle.exportKey('spki', pair.publicKey));
      const sessionKeyId = await sha256Hex(spki);
      const next = await touch(async () => {
        checkOpen();
        const issuedAtMs = Date.now();
        const expiresAtMs = issuedAtMs + SESSION_MS;
        const cert = utf8(exactJson({ v: 1, clusterId, parentKeyId: key.keyId, sessionKeyId,
          sessionPublicKeySpki: b64u(spki), level: 'SIGN', issuedAtMs, expiresAtMs }));
        const sessionCertProof = await assertion(key, sessionCertInput(cert));
        return { proof: { sessionCert: b64u(cert), sessionCertProofType: 'webauthn', sessionCertProof },
          privateKey: pair.privateKey, sessionKeyId, expiresAtMs, activeMs: Date.now() };
      });
      checkOpen();
      session = next;
      watchSession();
    }

    function checkOpen() {
      if (closed) throw new AuthError('closed', 'This passkey is not in use any more.');
    }

    // ── Requests ──

    function claimsOf(action, channel, fields) {
      const common = { v: 1, clusterId, keyId: key.keyId };
      if (action === 'read')
        Object.assign(common, { ts: Date.now(), nonce: b64u(crypto.getRandomValues(new Uint8Array(16))), action });
      else
        Object.assign(common, { requestId: crypto.randomUUID(), ts: Date.now(), nameId, action, channel });
      for (const name of Object.keys(fields))
        if (name in common || name === 'channel') throw new TypeError(`"${name}" is not a field of the action.`);
      const bytes = utf8(exactJson({ ...common, ...fields }));
      if (bytes.length > MAX_CLAIMS_BYTES) throw new AuthError('too_large', 'The request is too large to be signed.');
      return bytes;
    }

    /**
     * Returns { claims, proof, payload } for the body of a request. To repeat a request after a
     * lost answer, send the same object again: it has the same requestId, so nothing happens twice.
     *
     * fields: the fields of the action, without the hashes of texts in payload.
     * touch: false if this may not ask for a touch, for example for a request in the background.
     */
    async function sign(action, { channel = '', fields = {}, payload, touch: mayTouch = true } = {}) {
      checkOpen();
      const level = levelOf(action, fields);
      const all = { ...fields };
      for (const [name, text] of Object.entries(payload ?? {})) {
        const hash = HASHES[name];
        if (!hash || hash in fields || typeof text !== 'string' || !wellFormed(text))
          throw new TypeError(`The text "${name}" cannot be signed.`);
        all[hash] = await sha256Hex(text);
      }
      claimsOf(action, channel, all); // A mistake must show before the touch.
      const envelope = (claims, proof) => ({ claims: b64u(claims), proof, ...payload && { payload } });

      if (level === 'APPROVE') {
        if (!mayTouch) throw new AuthError('session_needed', 'This action needs the passkey.');
        return touch(async () => {
          checkOpen();
          const claims = claimsOf(action, channel, all);
          return envelope(claims, await assertion(key, claimsInput(claims)));
        });
      }
      if (!liveSession()) {
        if (!mayTouch) throw new AuthError('session_needed', 'The session has ended. Confirm with your passkey.');
        await openSession();
        checkOpen();
      }
      const used = session;
      if (!used) throw new AuthError('session_needed', 'The session has ended. Confirm with your passkey.');
      // A page that only asks for news is not activity of the operator.
      if (action !== 'read') active();
      const claims = claimsOf(action, channel, all);
      const sig = await crypto.subtle.sign({ name: 'ECDSA', hash: 'SHA-256' }, used.privateKey, claimsInput(claims));
      return envelope(claims, { v: 1, type: 'session', ...used.proof, sigFormat: 'p1363', sig: b64u(sig) });
    }

    /**
     * Signs, and gives the result to send(). Signs a second time only if the server refused the
     * first one before doing anything:
     *   session_expired           with a new session
     *   409 with another nameId   with that name, except for setOperatorName: the operator decided
     *                             without knowing the new name
     *
     * An error of send() needs "code", and for a 409 "status" and "nameId", from the answer.
     */
    async function signAction(action, options, send) {
      const usedName = nameId;
      const request = await sign(action, options);
      const usedSession = session;
      try {
        return await send(request);
      } catch (e) {
        // Another request can have opened a new session in the meantime. That one is good.
        if (['session_expired', 'revoked_key'].includes(e?.code) && session === usedSession) endSession();
        if (e?.code === 'session_expired') {
          // Signs again below.
        } else if (e?.code !== 'revoked_key' && action !== 'setOperatorName' && e?.status === 409
          && typeof e.nameId === 'string' && /^([0-9a-f]{64})?$/.test(e.nameId) && e.nameId !== usedName) nameId = e.nameId;
        else throw e;
      }
      return send(await sign(action, options));
    }

    return {
      sign, signAction, openSession, active,
      /** For the page: when the session ends, or null without a session. */
      sessionEndsAtMs: () => liveSession() ? sessionEnd(session) : null,
      setNameId(next) { nameId = next; },
      endSession,
      /** For another passkey, or if this one was revoked. */
      close() {
        closed = true;
        endSession();
      }
    };
  }

  globalThis.TigerTeamOperatorAuth = { create, createPasskey, signWithPasskey, fingerprint, levelOf, enc, b64u,
    b64uDecode, sha256Hex, claimsInput, sessionCertInput, passkeyRequestInput, webauthnChallenge, strictDer, AuthError };
})();
