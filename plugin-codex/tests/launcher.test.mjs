// Copyright (C) 2026-2027 Marcus Hirt. SPDX-License-Identifier: BSD-3-Clause
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs/promises';
import path from 'node:path';
import { PassThrough, Readable } from 'node:stream';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import {
  RELEASE_VERSION, RELEASE_ARTIFACT_PREFIX, detectHostArchitecture, ensureBinary, main, parseArgs, platformAsset,
  readConfig, resolveConfiguration, resolvePaths, saveConfig,
} from '../scripts/tigerteam-mcp.mjs';

const repoRoot = fileURLToPath(new URL('../../', import.meta.url));
const testRoot = path.resolve(repoRoot, 'target/codex-plugin-tests');
const platforms = [
  ['linux', 'x64', 'linux-x86_64'],
  ['linux', 'arm64', 'linux-aarch64'],
  ['darwin', 'arm64', 'macos-aarch64'],
  ['win32', 'x64', 'windows-x86_64.exe'],
];

async function temporary(t) {
  await fs.mkdir(testRoot, { recursive: true });
  const directory = await fs.mkdtemp(path.join(testRoot, 'case-'));
  t.after(async () => {
    const resolved = await fs.realpath(directory);
    const root = await fs.realpath(testRoot);
    assert.equal(path.dirname(resolved), root, 'Only remove this test-created directory');
    assert.ok(path.basename(resolved).startsWith('case-'));
    await fs.rm(resolved, { recursive: true, force: true });
  });
  return directory;
}

function output() {
  let text = '';
  return { write(value) { text += value; }, get text() { return text; } };
}

function transport(route, requests = [], { delayMs = 0 } = {}) {
  return (url, options, callback) => {
    const request = new EventEmitter();
    request.setTimeout = () => request;
    request.destroy = error => { queueMicrotask(() => request.emit('error', error)); return request; };
    request.end = () => {
      const deliver = () => {
        try {
          if (options.signal?.aborted) return request.destroy(options.signal.reason);
          requests.push(url.href);
          const reply = route(url);
          const body = Buffer.isBuffer(reply.body) ? reply.body : Buffer.from(reply.body || '');
          const response = Readable.from(body.length ? [body] : []);
          response.statusCode = reply.status || 200;
          response.headers = reply.headers || {};
          callback(response);
        } catch (error) { request.destroy(error); }
      };
      if (delayMs > 0) setTimeout(deliver, delayMs);
      else queueMicrotask(deliver);
    };
    return request;
  };
}

function releaseTransport(asset, body, { digest, omitDigest = false, redirect, downloadBody = body, delayMs = 0 } = {}) {
  const requests = [];
  const assetEntry = { name: asset, size: body.length };
  if (!omitDigest) {
    assetEntry.digest = digest === undefined ? `sha256:${createHash('sha256').update(body).digest('hex')}` : digest;
  }
  const requestImpl = transport(url => {
    if (url.hostname === 'api.github.com') {
      assert.equal(url.pathname, `/repos/thegreystone/tigerteam-mcp/releases/tags/v${RELEASE_VERSION}`);
      return { body: JSON.stringify({ assets: [assetEntry] }) };
    }
    if (url.hostname === 'github.com') {
      assert.equal(url.pathname, `/thegreystone/tigerteam-mcp/releases/download/v${RELEASE_VERSION}/${asset}`);
      if (redirect) return { status: 302, headers: { location: redirect } };
      return { body: downloadBody };
    }
    assert.equal(url.hostname, 'release-assets.githubusercontent.com');
    return { body: downloadBody };
  }, requests, { delayMs });
  return { requestImpl, requests };
}

test('selects the exact native release for every supported OS and architecture', () => {
  for (const [platform, arch, suffix] of platforms) {
    assert.equal(platformAsset(platform, arch), `${RELEASE_ARTIFACT_PREFIX}-${RELEASE_VERSION}-${suffix}`);
  }
  for (const [platform, arch] of [['darwin', 'x64'], ['win32', 'arm64'], ['linux', 'ia32'], ['freebsd', 'x64']]) {
    assert.throws(() => platformAsset(platform, arch), error =>
      error.message.includes(`${platform}/${arch}`) && error.message.includes('TIGERTEAM_MCP_BINARY'));
  }
});

test('detects native host architecture including Rosetta and Windows emulation', () => {
  assert.equal(detectHostArchitecture({ platform: 'linux', machine: 'x86_64', processArch: 'ia32', env: {} }), 'x64');
  assert.equal(detectHostArchitecture({ platform: 'linux', machine: 'aarch64', processArch: 'x64', env: {} }), 'arm64');
  assert.equal(detectHostArchitecture({
    platform: 'darwin', machine: 'x86_64', processArch: 'x64', env: {},
    execFileSyncImpl: (_cmd, args) => (args[1] === 'sysctl.proc_translated' ? '1\n' : '0\n'),
  }), 'arm64');
  assert.equal(detectHostArchitecture({
    platform: 'win32', machine: 'x86', processArch: 'ia32', env: { PROCESSOR_ARCHITEW6432: 'AMD64' },
  }), 'x64');
});

test('downloads, SHA-256 verifies and reuses cached binary without re-downloading', async t => {
  const directory = await temporary(t);
  const asset = platformAsset('linux', 'x64');
  const payload = Buffer.from('tigerteam-native-binary-payload');
  const { requestImpl, requests } = releaseTransport(asset, payload, {
    redirect: 'https://release-assets.githubusercontent.com/signed-asset',
  });
  const first = await ensureBinary({ cacheDir: directory, platform: 'linux', arch: 'x64', requestImpl });
  assert.deepEqual(await fs.readFile(first), payload);
  assert.equal(requests.length, 3);

  const second = await ensureBinary({
    cacheDir: directory, platform: 'linux', arch: 'x64',
    requestImpl() { assert.fail('Cached verified binary should not trigger network traffic'); },
  });
  assert.equal(second, first);
});

test('rejects tampered downloads, oversized streams and non-GitHub redirect targets', async t => {
  const directory = await temporary(t);
  const asset = platformAsset('darwin', 'arm64');
  const badDigest = releaseTransport(asset, Buffer.from('expected'), { downloadBody: Buffer.from('tampered') });
  await assert.rejects(
    ensureBinary({ cacheDir: directory, platform: 'darwin', arch: 'arm64', requestImpl: badDigest.requestImpl }),
    /SHA-256 verification failed/,
  );

  const oversized = releaseTransport(asset, Buffer.from('expected'), { downloadBody: Buffer.from('oversized!') });
  await assert.rejects(
    ensureBinary({ cacheDir: directory, platform: 'darwin', arch: 'arm64', requestImpl: oversized.requestImpl }),
    /exceeds its published size/,
  );

  const evilRedirect = releaseTransport(asset, Buffer.from('ok'), { redirect: 'https://evil.example/payload' });
  await assert.rejects(
    ensureBinary({ cacheDir: directory, platform: 'darwin', arch: 'arm64', requestImpl: evilRedirect.requestImpl }),
    /Refusing a download outside official GitHub HTTPS hosts/,
  );

  for (const badMeta of [
    releaseTransport(asset, Buffer.from('ok'), { omitDigest: true }),
    releaseTransport(asset, Buffer.from('ok'), { digest: null }),
    releaseTransport(asset, Buffer.from('ok'), { digest: 'md5:0123456789abcdef0123456789abcdef' }),
  ]) {
    await assert.rejects(
      ensureBinary({ cacheDir: directory, platform: 'darwin', arch: 'arm64', requestImpl: badMeta.requestImpl }),
      /did not report a supported SHA-256 digest/,
    );
    assert.equal(badMeta.requests.length, 1, 'Must reject missing/invalid digest before downloading binary');
  }
});

test('re-downloads and verifies when a legacy cache entry lacks releaseDigest or --force is set', async t => {
  const directory = await temporary(t);
  const asset = platformAsset('linux', 'arm64');
  const versionDir = path.join(directory, RELEASE_VERSION);
  await fs.mkdir(versionDir, { recursive: true });
  const binaryPath = path.join(versionDir, asset);
  const unverifiedPayload = Buffer.from('old-unverified-cached-payload');
  const unverifiedSha = createHash('sha256').update(unverifiedPayload).digest('hex');
  await fs.writeFile(binaryPath, unverifiedPayload, { mode: 0o700 });
  await fs.writeFile(`${binaryPath}.json`, JSON.stringify({
    version: RELEASE_VERSION, asset, size: unverifiedPayload.length, sha256: unverifiedSha, releaseDigest: null,
  }));

  const verifiedPayload = Buffer.from('signed-verified-release-payload');
  const verifiedSha = createHash('sha256').update(verifiedPayload).digest('hex');
  const refresh = releaseTransport(asset, verifiedPayload);
  const resolved = await ensureBinary({ cacheDir: directory, platform: 'linux', arch: 'arm64', requestImpl: refresh.requestImpl });
  assert.equal(resolved, binaryPath);
  assert.deepEqual(await fs.readFile(binaryPath), verifiedPayload);
  const savedManifest = JSON.parse(await fs.readFile(`${binaryPath}.json`, 'utf8'));
  assert.equal(savedManifest.releaseDigest, verifiedSha);
  assert.equal(refresh.requests.length, 2);

  const forcedPayload = Buffer.from('re-signed-release-payload-v2');
  const forced = releaseTransport(asset, forcedPayload);
  await ensureBinary({ cacheDir: directory, platform: 'linux', arch: 'arm64', force: true, requestImpl: forced.requestImpl });
  assert.deepEqual(await fs.readFile(binaryPath), forcedPayload);
  assert.equal(forced.requests.length, 2);

  // Failed forced refresh (HTTP 503) must preserve the verified cache so an offline start still succeeds.
  const failing503 = transport(() => ({ status: 503, body: 'Service Unavailable' }));
  await assert.rejects(
    ensureBinary({ cacheDir: directory, platform: 'linux', arch: 'arm64', force: true, requestImpl: failing503 }),
    /HTTP 503/,
  );
  const offlineResolved = await ensureBinary({
    cacheDir: directory, platform: 'linux', arch: 'arm64',
    requestImpl() { assert.fail('Preserved cache after failed --force refresh must not trigger network traffic'); },
  });
  assert.equal(offlineResolved, binaryPath);
  assert.deepEqual(await fs.readFile(binaryPath), forcedPayload);
});

test('immediately recovers a stale lock from a dead PID (single and 4-way concurrent starters)', async t => {
  const directory = await temporary(t);
  const asset = platformAsset('win32', 'x64');
  const versionDir = path.join(directory, RELEASE_VERSION);
  await fs.mkdir(versionDir, { recursive: true });
  const binaryPath = path.join(versionDir, asset);
  let deadPid = 999_999;
  while (true) {
    try { process.kill(deadPid, 0); deadPid += 1000; }
    catch (error) { if (error.code === 'ESRCH') break; deadPid += 1000; }
  }
  const trackedPartial = path.join(versionDir, `${asset}.${deadPid}.tracked.partial`);
  const strayPartial = path.join(versionDir, `${asset}.${deadPid}.stray.partial`);
  await fs.writeFile(trackedPartial, 'interrupted-bytes-1');
  await fs.writeFile(strayPartial, 'interrupted-bytes-2');
  await fs.writeFile(`${binaryPath}.lock`, JSON.stringify({
    pid: deadPid, createdAt: Date.now(), partial: path.basename(trackedPartial),
  }));

  const payload = Buffer.from('fresh-windows-signed-exe');
  const { requestImpl } = releaseTransport(asset, payload);
  const started = Date.now();
  const resolved = await ensureBinary({ cacheDir: directory, platform: 'win32', arch: 'x64', requestImpl });
  assert.ok(Date.now() - started < 2000, 'Dead-PID lock recovery must not wait for the 330s timeout');
  assert.equal(resolved, binaryPath);
  assert.deepEqual(await fs.readFile(binaryPath), payload);
  await assert.rejects(fs.access(trackedPartial), { code: 'ENOENT' });
  await assert.rejects(fs.access(strayPartial), { code: 'ENOENT' });
  await assert.rejects(fs.access(`${binaryPath}.lock`), { code: 'ENOENT' });

  // Concurrent 4-starter recovery against a fresh dead-PID lock with 30 ms mock response latency.
  for (let round = 0; round < 3; round++) {
    const concurrentDir = await temporary(t);
    const concurrentVersionDir = path.join(concurrentDir, RELEASE_VERSION);
    await fs.mkdir(concurrentVersionDir, { recursive: true });
    const concurrentBin = path.join(concurrentVersionDir, asset);
    const deadPartial = path.join(concurrentVersionDir, `${asset}.${deadPid}.partial`);
    await fs.writeFile(deadPartial, 'interrupted');
    await fs.writeFile(`${concurrentBin}.lock`, JSON.stringify({
      pid: deadPid, createdAt: Date.now(), partial: path.basename(deadPartial),
    }));
    const slow = releaseTransport(asset, payload, { delayMs: 30 });
    const outcomes = await Promise.allSettled(
      Array.from({ length: 4 }, () => ensureBinary({
        cacheDir: concurrentDir, platform: 'win32', arch: 'x64', requestImpl: slow.requestImpl,
      })),
    );
    assert.deepEqual(
      outcomes.map(item => item.status),
      ['fulfilled', 'fulfilled', 'fulfilled', 'fulfilled'],
      `Round ${round} had failures: ${JSON.stringify(outcomes.filter(i => i.status === 'rejected').map(i => i.reason?.message))}`,
    );
    for (const outcome of outcomes) assert.equal(outcome.value, concurrentBin);
    assert.equal(slow.requests.length, 2, '4 concurrent starters must perform exactly 1 metadata + 1 binary download');
  }

  // Real OS multi-process contention: 6 separate Node processes starting simultaneously on a fresh dead-PID lock.
  const multiProcDir = await temporary(t);
  const multiVersionDir = path.join(multiProcDir, RELEASE_VERSION);
  await fs.mkdir(multiVersionDir, { recursive: true });
  const multiBin = path.join(multiVersionDir, asset);
  const multiPartial = path.join(multiVersionDir, `${asset}.${deadPid}.multiprocess.partial`);
  await fs.writeFile(multiPartial, 'interrupted-multiprocess');
  await fs.writeFile(`${multiBin}.lock`, JSON.stringify({
    pid: deadPid, createdAt: Date.now(), partial: path.basename(multiPartial),
  }));
  const launcherUrl = new URL('../scripts/tigerteam-mcp.mjs', import.meta.url).href;
  const workerScript = `
    import { createHash } from 'node:crypto';
    import { EventEmitter } from 'node:events';
    import { Readable } from 'node:stream';
    import { RELEASE_VERSION, ensureBinary, platformAsset } from ${JSON.stringify(launcherUrl)};
    const asset = platformAsset('win32', 'x64');
    const body = Buffer.from('multiprocess-signed-exe');
    const digest = 'sha256:' + createHash('sha256').update(body).digest('hex');
    const requestImpl = (url, options, callback) => {
      const req = new EventEmitter();
      req.setTimeout = () => req;
      req.destroy = err => { queueMicrotask(() => req.emit('error', err)); return req; };
      req.end = () => setTimeout(() => {
        const resBody = url.hostname === 'api.github.com'
          ? Buffer.from(JSON.stringify({ assets: [{ name: asset, size: body.length, digest }] }))
          : body;
        const res = Readable.from([resBody]);
        res.statusCode = 200;
        res.headers = {};
        callback(res);
      }, 30);
      return req;
    };
    await ensureBinary({ cacheDir: process.env.TT_TEST_CACHE, platform: 'win32', arch: 'x64', requestImpl });
  `;
  const procOutcomes = await Promise.all(Array.from({ length: 6 }, () => new Promise(resolve => {
    const proc = spawn(process.execPath, ['--input-type=module', '-e', workerScript], {
      env: { ...process.env, TT_TEST_CACHE: multiProcDir },
      stdio: ['ignore', 'pipe', 'pipe'],
      windowsHide: true,
    });
    let err = '';
    proc.stderr.on('data', chunk => { err += chunk; });
    proc.on('exit', code => resolve({ code, err }));
  })));
  assert.deepEqual(
    procOutcomes.map(item => item.code),
    [0, 0, 0, 0, 0, 0],
    `Multi-process failures: ${JSON.stringify(procOutcomes.filter(i => i.code !== 0))}`,
  );
  await assert.rejects(fs.access(multiPartial), { code: 'ENOENT' });
  await assert.rejects(fs.access(`${multiBin}.lock`), { code: 'ENOENT' });
});

test('saves optional configuration, redacts authToken in --show-config and never echoes rejected CLI values', async t => {
  const directory = await temporary(t);
  const configPath = path.join(directory, 'config.json');
  const env = { TIGERTEAM_MCP_CODEX_CONFIG: configPath };
  const stdout = output(), stderr = output();

  for (const [badArgs, marker] of [
    [['--configure', '--auth-token', 'SYNTHETIC_MARKER_SEP_881'], 'SYNTHETIC_MARKER_SEP_881'],
    [['--configure', '--auth-token=SYNTHETIC_MARKER_INLINE_882'], 'SYNTHETIC_MARKER_INLINE_882'],
    [['--configure', '--hub-url=https://SYNTHETIC_MARKER_KNOWN_883'], 'SYNTHETIC_MARKER_KNOWN_883'],
    [['-tSYNTHETIC_MARKER_SHORT_884'], 'SYNTHETIC_MARKER_SHORT_884'],
    [['SYNTHETIC_MARKER_POS_885'], 'SYNTHETIC_MARKER_POS_885'],
  ]) {
    const out = output(), err = output();
    assert.equal(await main(badArgs, { env, homeDir: directory, stdout: out, stderr: err }), 1);
    assert.equal(out.text, '');
    assert.notEqual(err.text, '');
    assert.equal(out.text.includes(marker), false, `stdout leaked ${marker}`);
    assert.equal(err.text.includes(marker), false, `stderr leaked ${marker}`);
  }

  assert.equal(await main([
    '--configure', '--data-dir', '~/tt-data', '--hub-url', 'https://192.168.1.20:18089', '--binary', process.execPath,
  ], { env, homeDir: directory, stdout, stderr }), 0);
  assert.equal(stdout.text, '', 'Configure must keep stdout clean');

  await saveConfig(configPath, { ...(await readConfig(configPath)), authToken: 'super-secret-lan-token' });
  assert.equal(await main(['--show-config'], {
    env: { ...env, OPENAI_API_KEY: 'never-leak-env' }, homeDir: directory, stdout, stderr,
  }), 0);
  const shown = JSON.parse(stdout.text);
  assert.equal(shown.version, RELEASE_VERSION);
  assert.equal(shown.dataDir, path.join(directory, 'tt-data'));
  assert.equal(shown.hubUrl, 'https://192.168.1.20:18089');
  assert.equal(shown.authTokenConfigured, true);
  assert.equal(shown.authToken, undefined);
  assert.equal(stdout.text.includes('super-secret-lan-token'), false);
  assert.equal(stdout.text.includes('never-leak-env'), false);
});

test('launch forwards JSON-RPC over stdio, lets the server exit cleanly on stdin EOF without killing it, and falls back to kill only if hung', async t => {
  const directory = await temporary(t);
  const stdin = new PassThrough();
  const stdout = output(), stderr = output();
  const env = {
    TIGERTEAM_MCP_CODEX_CONFIG: path.join(directory, 'absent.json'),
    TIGERTEAM_MCP_BINARY: process.execPath,
    TIGERTEAM_AUTH_TOKEN: 'lan-mesh-secret',
    PATH: 'preserved-system-path',
  };
  let spawned, received = '', killed;
  let ready;
  const wasSpawned = new Promise(resolve => { ready = resolve; });
  const result = main([], { env, homeDir: directory, stdin, stdout, stderr, spawnImpl(command, args, options) {
    spawned = { command, args, options };
    const child = new EventEmitter();
    child.exitCode = null;
    child.signalCode = null;
    child.stdin = new PassThrough();
    child.stdin.on('data', bytes => { received += bytes; });
    child.stdin.on('end', () => {
      child.exitCode = 0;
      queueMicrotask(() => child.emit('exit', 0, null));
    });
    child.kill = signal => {
      killed = signal;
      child.exitCode = 0;
      queueMicrotask(() => child.emit('exit', 0, null));
      return true;
    };
    ready();
    return child;
  } });
  await wasSpawned;
  const request = '{"jsonrpc":"2.0","id":1,"method":"initialize"}\n';
  stdin.write(request);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(received, request);
  assert.equal(spawned.command, process.execPath);
  assert.deepEqual(spawned.args, []);
  assert.equal(spawned.options.shell, false);
  assert.equal(spawned.options.windowsHide, true);
  assert.deepEqual(spawned.options.stdio, ['pipe', 'inherit', 'inherit']);
  assert.equal(spawned.options.env.TIGERTEAM_DATA_DIR, path.join(directory, '.tigerteam-mcp'));
  assert.equal(spawned.options.env.TIGERTEAM_AUTH_TOKEN, 'lan-mesh-secret');
  assert.equal(spawned.options.env.PATH, 'preserved-system-path');
  stdin.end('{"jsonrpc":"2.0","id":2,"method":"ping"}\n');
  assert.equal(await result, 0);
  assert.equal(received, `${request}{"jsonrpc":"2.0","id":2,"method":"ping"}\n`, 'Final request before EOF must flush to child');
  assert.equal(killed, undefined, 'Orderly child exit on stdin EOF must not invoke child.kill()');
  assert.equal(stdout.text, '');

  // Verify a hung child that ignores stdin EOF is terminated after shutdownGraceMs.
  const hungStdin = new PassThrough();
  let hungKilled;
  let hungReady;
  const hungSpawned = new Promise(resolve => { hungReady = resolve; });
  const hungResult = main([], {
    env, homeDir: directory, stdin: hungStdin, stdout: output(), stderr: output(), shutdownGraceMs: 25,
    spawnImpl() {
      const child = new EventEmitter();
      child.exitCode = null;
      child.signalCode = null;
      child.stdin = new PassThrough();
      child.stdin.resume();
      child.kill = signal => {
        hungKilled = signal;
        child.exitCode = 0;
        queueMicrotask(() => child.emit('exit', 0, null));
        return true;
      };
      hungReady();
      return child;
    },
  });
  await hungSpawned;
  hungStdin.end();
  assert.equal(await hungResult, 0);
  assert.equal(hungKilled, 'SIGTERM');

  // Pre-spawn EOF WITH a buffered JSON-RPC request must still spawn the child, deliver the request, and exit 0.
  const earlyStdin = new PassThrough();
  let earlySpawns = 0, earlyReceived = '', earlyKilled;
  const earlyPromise = main([], {
    env, homeDir: directory, stdin: earlyStdin, stdout: output(), stderr: output(),
    spawnImpl() {
      earlySpawns++;
      const child = new EventEmitter();
      child.exitCode = null;
      child.signalCode = null;
      child.stdin = new PassThrough();
      child.stdin.on('data', bytes => { earlyReceived += bytes; });
      child.stdin.on('end', () => {
        child.exitCode = 0;
        queueMicrotask(() => child.emit('exit', 0, null));
      });
      child.kill = signal => { earlyKilled = signal; return true; };
      return child;
    },
  });
  earlyStdin.end('{"jsonrpc":"2.0","id":99,"method":"ping"}\n');
  assert.equal(await earlyPromise, 0);
  assert.equal(earlySpawns, 1, 'Pre-spawn request followed by EOF must still spawn the server');
  assert.equal(earlyReceived, '{"jsonrpc":"2.0","id":99,"method":"ping"}\n');
  assert.equal(earlyKilled, undefined);

  // Pre-spawn EOF WITH a buffered request when startup fails (missing binary) must report failure (exit 1), not exit 0.
  const failStdin = new PassThrough();
  const failErr = output();
  const failPromise = main([], {
    env: { ...env, TIGERTEAM_MCP_BINARY: path.join(directory, 'nonexistent-tigerteam-binary') },
    homeDir: directory, stdin: failStdin, stdout: output(), stderr: failErr,
  });
  failStdin.end('{"jsonrpc":"2.0","id":100,"method":"ping"}\n');
  assert.equal(await failPromise, 1);
  assert.match(failErr.text, /Cannot execute TIGERTEAM_MCP_BINARY/);

  // A child that spawns and exits non-zero (1) on startup or on stdin EOF must propagate its exit code (1), not 0.
  for (const [afterSpawn, exitImmediate] of [[false, true], [false, false], [true, true], [true, false]]) {
    const crashStdin = new PassThrough();
    let crashSpawns = 0;
    let crashReady;
    const crashSpawned = new Promise(resolve => { crashReady = resolve; });
    const crashPromise = main([], {
      env, homeDir: directory, stdin: crashStdin, stdout: output(), stderr: output(),
      spawnImpl() {
        crashSpawns++;
        const child = new EventEmitter();
        child.exitCode = null;
        child.signalCode = null;
        child.stdin = new PassThrough();
        child.stdin.resume();
        const failChild = () => {
          if (child.exitCode !== null) return;
          child.exitCode = 1;
          queueMicrotask(() => child.emit('exit', 1, null));
        };
        if (exitImmediate) queueMicrotask(failChild);
        else child.stdin.on('end', failChild);
        child.kill = () => true;
        crashReady();
        return child;
      },
    });
    if (afterSpawn) await crashSpawned;
    crashStdin.end('{"jsonrpc":"2.0","id":101,"method":"ping"}\n');
    assert.equal(await crashPromise, 1, `Child exit 1 (afterSpawn=${afterSpawn}, immediate=${exitImmediate}) must propagate`);
    assert.equal(crashSpawns, 1);
  }

  // Pre-spawn EOF with ZERO bytes sent cancels startup cleanly without spawning the child.
  const emptyStdin = new PassThrough();
  let emptySpawns = 0;
  const emptyPromise = main([], {
    env, homeDir: directory, stdin: emptyStdin, stdout: output(), stderr: output(),
    spawnImpl() { emptySpawns++; throw new Error('Should not spawn on empty disconnect'); },
  });
  emptyStdin.end();
  assert.equal(await emptyPromise, 0);
  assert.equal(emptySpawns, 0);
});
