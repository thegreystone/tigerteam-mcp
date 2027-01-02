#!/usr/bin/env node
// Copyright (C) 2026-2027 Marcus Hirt. SPDX-License-Identifier: BSD-3-Clause
// Keep stdout exclusively for MCP, except for the explicit --help/--show-config commands.
import { createHash, randomBytes } from 'node:crypto';
import { execFileSync, spawn } from 'node:child_process';
import { createReadStream, createWriteStream, constants as fsConstants } from 'node:fs';
import * as fs from 'node:fs/promises';
import https from 'node:https';
import os from 'node:os';
import path from 'node:path';
import { PassThrough, Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { fileURLToPath } from 'node:url';

export const RELEASE_VERSION = '0.8.0';
export const RELEASE_ARTIFACT_PREFIX = 'tigerteam-mcp-server';
const REPOSITORY = 'thegreystone/tigerteam-mcp';
const MAX_DOWNLOAD_BYTES = 1024 * 1024 * 1024;
const INSTALL_TIMEOUT_MS = 5 * 60 * 1000;
const CONFIG_ENV = {
  dataDir: 'TIGERTEAM_DATA_DIR',
  binaryPath: 'TIGERTEAM_MCP_BINARY',
  hubUrl: 'TIGERTEAM_HUB_URL',
  authToken: 'TIGERTEAM_AUTH_TOKEN',
};
const CLI_FIELDS = { '--data-dir': 'dataDir', '--binary': 'binaryPath', '--hub-url': 'hubUrl' };
const ALLOWED_HOSTS = new Set([
  'api.github.com', 'github.com', 'release-assets.githubusercontent.com', 'objects.githubusercontent.com',
]);

export function detectHostArchitecture({
  platform = process.platform, machine = os.machine, processArch = process.arch,
  env = process.env, execFileSyncImpl = execFileSync,
} = {}) {
  let architecture;
  try { architecture = typeof machine === 'function' ? machine() : machine; }
  catch { /* Older Node/OS combinations may not expose the native machine. */ }
  const normalize = value => ({
    x86_64: 'x64', amd64: 'x64', x64: 'x64', aarch64: 'arm64', arm64: 'arm64',
    i386: 'ia32', i686: 'ia32', x86: 'ia32', ia32: 'ia32',
  }[String(value).toLowerCase()] || String(value).toLowerCase());
  architecture = normalize(architecture || processArch);
  if (platform === 'win32') {
    const native = normalize(env.PROCESSOR_ARCHITEW6432 || env.PROCESSOR_ARCHITECTURE || '');
    if (native === 'arm64' || (native === 'x64' && architecture !== 'arm64')) architecture = native;
  }
  if (platform === 'darwin' && architecture === 'x64') {
    for (const key of ['sysctl.proc_translated', 'hw.optional.arm64']) {
      try {
        const value = execFileSyncImpl('/usr/sbin/sysctl', ['-in', key], {
          encoding: 'utf8', timeout: 1000, stdio: ['ignore', 'pipe', 'ignore'], windowsHide: true,
        });
        if (String(value).trim() === '1') { architecture = 'arm64'; break; }
      } catch { /* An Intel Mac need not expose these keys. */ }
    }
  }
  return architecture;
}

export function platformAsset(platform = process.platform, arch = detectHostArchitecture({ platform })) {
  const suffix = {
    'linux-x64': 'linux-x86_64', 'linux-arm64': 'linux-aarch64',
    'darwin-arm64': 'macos-aarch64', 'win32-x64': 'windows-x86_64.exe',
  }[`${platform}-${arch}`];
  if (!suffix) {
    throw new Error(`No TigerTeam MCP native release for ${platform}/${arch}. Supported: Linux x64/arm64, macOS arm64, Windows x64. Set TIGERTEAM_MCP_BINARY to a compatible executable you built or installed yourself.`);
  }
  return `${RELEASE_ARTIFACT_PREFIX}-${RELEASE_VERSION}-${suffix}`;
}

function absolutePath(value, homeDir) {
  if (value === '~') return path.resolve(homeDir);
  if (/^~[/\\]/.test(value)) return path.resolve(homeDir, value.slice(2));
  if (value.startsWith('~')) throw new Error(`Unsupported home abbreviation: ${value}. Use ~/, or an absolute path.`);
  return path.resolve(value);
}

export function resolvePaths({ env = process.env, platform = process.platform, homeDir = os.homedir() } = {}) {
  let configBase;
  let cacheBase;
  if (platform === 'win32') {
    configBase = env.LOCALAPPDATA || path.join(homeDir, 'AppData', 'Local');
    cacheBase = path.join(configBase, 'tigerteam-mcp', 'cache');
    configBase = path.join(configBase, 'tigerteam-mcp', 'codex');
  } else if (platform === 'darwin') {
    configBase = path.join(homeDir, 'Library', 'Application Support', 'tigerteam-mcp', 'codex');
    cacheBase = path.join(homeDir, 'Library', 'Caches', 'tigerteam-mcp');
  } else {
    configBase = path.join(env.XDG_CONFIG_HOME || path.join(homeDir, '.config'), 'tigerteam-mcp', 'codex');
    cacheBase = path.join(env.XDG_CACHE_HOME || path.join(homeDir, '.cache'), 'tigerteam-mcp');
  }
  return {
    configPath: absolutePath(env.TIGERTEAM_MCP_CODEX_CONFIG || path.join(configBase, 'config.json'), homeDir),
    cacheDir: absolutePath(env.TIGERTEAM_MCP_CODEX_CACHE || cacheBase, homeDir),
  };
}

function validateConfig(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('TigerTeam MCP configuration must be a JSON object.');
  }
  const config = {};
  for (const [key, item] of Object.entries(value)) {
    if (!Object.hasOwn(CONFIG_ENV, key)) {
      throw new Error(`Unknown TigerTeam MCP configuration key: ${key}. Allowed keys: dataDir, binaryPath, hubUrl, authToken.`);
    }
    if (typeof item !== 'string' || item.includes('\0')) {
      throw new Error(`TigerTeam MCP configuration ${key} must be a string without NUL characters.`);
    }
    config[key] = item;
  }
  if (config.dataDir !== undefined && !config.dataDir.trim()) throw new Error('TigerTeam MCP data directory must not be empty.');
  if (config.binaryPath !== undefined && !config.binaryPath.trim()) throw new Error('TigerTeam MCP binaryPath must not be empty.');
  if (config.hubUrl !== undefined && !config.hubUrl.trim()) throw new Error('TigerTeam MCP hubUrl must not be empty.');
  return config;
}

export async function readConfig(configPath) {
  try {
    return validateConfig(JSON.parse(await fs.readFile(configPath, 'utf8')));
  } catch (error) {
    if (error.code === 'ENOENT') return {};
    throw new Error(`Cannot read TigerTeam MCP configuration at ${configPath}: ${error.message}`, { cause: error });
  }
}

export async function resolveConfiguration({ env = process.env, platform = process.platform, homeDir = os.homedir(), configPath } = {}) {
  const locations = resolvePaths({ env, platform, homeDir });
  if (configPath) locations.configPath = absolutePath(configPath, homeDir);
  const config = await readConfig(locations.configPath);
  for (const [key, name] of Object.entries(CONFIG_ENV)) {
    if (Object.hasOwn(env, name) && env[name] !== '') config[key] = env[name];
  }
  validateConfig(config);
  const result = { ...locations, dataDir: path.join(homeDir, '.tigerteam-mcp'), ...config };
  result.dataDir = absolutePath(result.dataDir, homeDir);
  if (result.binaryPath) result.binaryPath = absolutePath(result.binaryPath, homeDir);
  return result;
}

async function atomicJson(destination, value, mode = 0o600) {
  const temporary = `${destination}.${process.pid}.${randomBytes(8).toString('hex')}.tmp`;
  try {
    await fs.writeFile(temporary, `${JSON.stringify(value, null, 2)}\n`, { flag: 'wx', mode });
    await fs.rename(temporary, destination);
  } finally {
    await fs.unlink(temporary).catch(error => { if (error.code !== 'ENOENT') throw error; });
  }
}

export async function saveConfig(configPath, values) {
  const config = validateConfig(values);
  await fs.mkdir(path.dirname(configPath), { recursive: true, mode: 0o700 });
  await atomicJson(configPath, config);
}

export function parseArgs(args) {
  let mode = 'start';
  let explicitMode = false;
  let force = false;
  const values = {};
  for (let index = 0; index < args.length; index++) {
    const option = args[index];
    const modes = { '--configure': 'configure', '--install': 'install', '--show-config': 'show-config', '--help': 'help', '-h': 'help' };
    if (Object.hasOwn(modes, option)) {
      if (explicitMode) throw new Error('Choose only one of --configure, --install, --show-config, or --help.');
      mode = modes[option];
      explicitMode = true;
    } else if (option === '--force') {
      force = true;
    } else if (Object.hasOwn(CLI_FIELDS, option)) {
      const key = CLI_FIELDS[option];
      if (Object.hasOwn(values, key)) throw new Error(`Duplicate option: ${option}.`);
      if (index + 1 >= args.length || args[index + 1].startsWith('--')) throw new Error(`A value is required after ${option}.`);
      values[key] = args[++index];
    } else if (option.startsWith('--')) {
      const name = option.split('=', 1)[0];
      if (Object.hasOwn(CLI_FIELDS, name)) {
        throw new Error(`Pass ${name} and its value as two separate arguments. Run --help for usage.`);
      }
      const safeName = /^--[a-z0-9][a-z0-9-]{0,38}$/i.test(name) ? name : null;
      throw new Error(safeName ? `Unknown option: ${safeName}. Run --help for usage.` : 'Unknown option. Run --help for usage.');
    } else {
      throw new Error('Unexpected argument. Run --help for usage.');
    }
  }
  if (mode !== 'configure' && Object.keys(values).length) throw new Error('Configuration values require --configure.');
  if (force && mode !== 'install') throw new Error('--force is only valid with --install.');
  return { mode, values, force };
}

function abortError(signal) {
  return signal?.reason instanceof Error ? signal.reason : new Error('TigerTeam MCP startup cancelled.');
}

function checkAbort(signal) {
  if (signal?.aborted) throw abortError(signal);
}

function delay(milliseconds, signal) {
  checkAbort(signal);
  return new Promise((resolve, reject) => {
    const onAbort = () => { clearTimeout(timer); reject(abortError(signal)); };
    const timer = setTimeout(() => { signal?.removeEventListener('abort', onAbort); resolve(); }, milliseconds);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function responseFor(url, { signal, requestImpl = https.request }, redirects = 0) {
  checkAbort(signal);
  const target = new URL(url);
  if (target.protocol !== 'https:' || target.username || target.password || !ALLOWED_HOSTS.has(target.hostname)) {
    throw new Error(`Refusing a download outside official GitHub HTTPS hosts: ${target.origin}.`);
  }
  return new Promise((resolve, reject) => {
    const request = requestImpl(target, {
      method: 'GET', signal,
      headers: { 'User-Agent': `tigerteam-mcp-codex/${RELEASE_VERSION}`, Accept: 'application/vnd.github+json' },
    }, response => {
      response.on('error', reject);
      const status = response.statusCode;
      if ([301, 302, 303, 307, 308].includes(status)) {
        response.resume();
        if (!response.headers.location || redirects >= 5) {
          reject(new Error('GitHub returned too many redirects or a redirect without a location.'));
        } else {
          try { resolve(responseFor(new URL(response.headers.location, target), { signal, requestImpl }, redirects + 1)); }
          catch (error) { reject(error); }
        }
      } else if (status !== 200) {
        response.resume();
        const hint = status === 404 ? ` Release v${RELEASE_VERSION} may still be building; retry after its native assets are published.` : '';
        reject(new Error(`GitHub download failed with HTTP ${status}.${hint}`));
      } else {
        resolve(response);
      }
    });
    request.on('error', reject);
    request.setTimeout(30_000, () => request.destroy(new Error('GitHub download timed out after 30 seconds without activity.')));
    request.end();
  });
}

async function releaseAssetMetadata(asset, options) {
  const response = await responseFor(`https://api.github.com/repos/${REPOSITORY}/releases/tags/v${RELEASE_VERSION}`, options);
  const chunks = [];
  let size = 0;
  for await (const chunk of response) {
    size += chunk.length;
    if (size > 4 * 1024 * 1024) {
      response.destroy();
      throw new Error('GitHub release metadata exceeded 4 MB.');
    }
    chunks.push(chunk);
  }
  const release = JSON.parse(Buffer.concat(chunks).toString('utf8'));
  const metadata = release.assets?.find(item => item.name === asset);
  if (!metadata) throw new Error(`Release v${RELEASE_VERSION} does not yet contain ${asset}. Retry after the release finishes building.`);
  if (!Number.isSafeInteger(metadata.size) || metadata.size <= 0 || metadata.size > MAX_DOWNLOAD_BYTES) {
    throw new Error(`GitHub reported an invalid size for ${asset}.`);
  }
  if (typeof metadata.digest !== 'string' || !/^sha256:[a-f\d]{64}$/i.test(metadata.digest)) {
    throw new Error(`GitHub did not report a supported SHA-256 digest for ${asset}.`);
  }
  return { size: metadata.size, digest: metadata.digest.slice(7).toLowerCase() };
}

async function hashFile(filename) {
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(filename)) hash.update(chunk);
  return hash.digest('hex');
}

async function cachedBinary(binary, manifest, asset) {
  try {
    const metadata = JSON.parse(await fs.readFile(manifest, 'utf8'));
    if (!metadata || typeof metadata !== 'object' || Array.isArray(metadata)) return undefined;
    const stat = await fs.lstat(binary);
    if (!stat.isFile() || metadata.version !== RELEASE_VERSION || metadata.asset !== asset || metadata.size !== stat.size ||
        typeof metadata.sha256 !== 'string' || !/^[a-f\d]{64}$/.test(metadata.sha256) ||
        typeof metadata.releaseDigest !== 'string' || metadata.releaseDigest !== metadata.sha256 ||
        await hashFile(binary) !== metadata.sha256) return undefined;
    if (process.platform !== 'win32') await fs.access(binary, fsConstants.X_OK);
    return binary;
  } catch (error) {
    if (['ENOENT', 'EACCES'].includes(error.code) || error instanceof SyntaxError) return undefined;
    throw error;
  }
}

const TRANSIENT_FS_CODES = new Set(['EPERM', 'EACCES', 'EBUSY']);
const isBusy = error => process.platform === 'win32' && TRANSIENT_FS_CODES.has(error?.code);

async function removeFile(filename, retries = 4) {
  for (let attempt = 0; ; attempt++) {
    try {
      await fs.unlink(filename);
      return;
    } catch (error) {
      if (error.code === 'ENOENT') return;
      if (isBusy(error) && attempt < retries) {
        await new Promise(resolve => setTimeout(resolve, 25 * (attempt + 1)));
        continue;
      }
      throw error;
    }
  }
}

function isPidDead(pid) {
  if (!Number.isSafeInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return false;
  } catch (error) {
    return error.code === 'ESRCH';
  }
}

async function inspectLockOwner(filename) {
  const stat = await fs.stat(filename);
  let owner;
  try {
    owner = JSON.parse(await fs.readFile(filename, 'utf8'));
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
  }
  // Downloads abort at INSTALL_TIMEOUT_MS; an older lock is stale even if the OS recycled its PID.
  const ageMs = Date.now() - stat.mtimeMs;
  const gone = Number.isSafeInteger(owner?.pid) && owner.pid > 0
    ? isPidDead(owner.pid) || ageMs > INSTALL_TIMEOUT_MS + 30_000
    : ageMs > 10_000;
  return { stat, owner, gone };
}

async function acquireLock(filename, signal, partialFilename) {
  const deadline = Date.now() + INSTALL_TIMEOUT_MS + 30_000;
  const reclaimLock = `${filename}.reclaim`;
  let busyUntil = 0;
  const waitIfBusy = error => {
    busyUntil ||= Date.now() + 5000;
    if (!isBusy(error) || Date.now() > busyUntil) throw error;
  };
  while (true) {
    checkAbort(signal);
    try {
      const file = await fs.open(filename, 'wx', 0o600);
      try {
        const payload = { pid: process.pid, createdAt: Date.now() };
        if (partialFilename) payload.partial = path.basename(partialFilename);
        await file.writeFile(JSON.stringify(payload));
      } finally { await file.close(); }
      return;
    } catch (error) {
      if (error.code === 'EEXIST') busyUntil = 0;
      else waitIfBusy(error);
    }
    try {
      const { gone } = await inspectLockOwner(filename);
      if (gone) {
        // Serialize stale-lock reclamation so concurrent Windows starters do not race on unlink/open (EPERM)
        // and a delayed cleaner cannot remove a newly acquired lock belonging to a live replacement owner.
        let claim;
        try {
          claim = await fs.open(reclaimLock, 'wx', 0o600);
          await claim.writeFile(JSON.stringify({ pid: process.pid, createdAt: Date.now() }));
        } catch (error) {
          if (error.code === 'EEXIST' || isBusy(error)) {
            try {
              if ((await inspectLockOwner(reclaimLock)).gone) await removeFile(reclaimLock);
            } catch { /* Another live starter is actively reclaiming or just finished. */ }
            claim = null;
          } else {
            throw error;
          }
        }
        if (claim) {
          try {
            await claim.close();
            claim = null;
            const confirmed = await inspectLockOwner(filename);
            if (confirmed.gone) {
              const staleTrash = `${filename}.${process.pid}.${randomBytes(6).toString('hex')}.stale`;
              await fs.rename(filename, staleTrash);
              await removeFile(staleTrash);
              if (typeof confirmed.owner?.partial === 'string' &&
                  !confirmed.owner.partial.includes('/') && !confirmed.owner.partial.includes('\\')) {
                await removeFile(path.join(path.dirname(filename), confirmed.owner.partial));
              }
            }
          } finally {
            if (claim) await claim.close().catch(() => {});
            const reclaimTrash = `${reclaimLock}.${process.pid}.${randomBytes(6).toString('hex')}.done`;
            await fs.rename(reclaimLock, reclaimTrash).then(() => removeFile(reclaimTrash), () => removeFile(reclaimLock));
          }
          continue;
        }
      }
    } catch (error) {
      if (error.code !== 'ENOENT') waitIfBusy(error);
    }
    if (Date.now() > deadline) throw new Error(`Timed out waiting for another TigerTeam MCP installation (${filename}). Retry when it finishes.`);
    await delay(40 + Math.floor(Math.random() * 40), signal);
  }
}

/** requestImpl is an https.request-compatible transport for tests, never a user URL override. */
export async function ensureBinary({
  cacheDir, platform = process.platform, arch = detectHostArchitecture({ platform }), force = false, signal, requestImpl = https.request,
} = {}) {
  if (!cacheDir) throw new Error('A TigerTeam MCP cache directory is required.');
  const asset = platformAsset(platform, arch);
  const directory = path.resolve(cacheDir, RELEASE_VERSION);
  const binary = path.join(directory, asset);
  const manifest = `${binary}.json`;
  checkAbort(signal);
  if (!force) {
    const cached = await cachedBinary(binary, manifest, asset);
    if (cached) return cached;
  }
  await fs.mkdir(directory, { recursive: true, mode: 0o700 });
  const lock = `${binary}.lock`;
  const temporary = `${binary}.${process.pid}.${randomBytes(8).toString('hex')}.partial`;
  await acquireLock(lock, signal, temporary);
  const controller = new AbortController();
  const onAbort = () => controller.abort(abortError(signal));
  signal?.addEventListener('abort', onAbort, { once: true });
  const timer = setTimeout(() => controller.abort(new Error('TigerTeam MCP download exceeded five minutes. Retry on a working connection.')), INSTALL_TIMEOUT_MS);
  try {
    checkAbort(signal);
    if (!force) {
      const nowCached = await cachedBinary(binary, manifest, asset);
      if (nowCached) return nowCached;
    }
    for (const entry of await fs.readdir(directory)) {
      if (!entry.startsWith(`${asset}.`) || !entry.endsWith('.partial') || path.join(directory, entry) === temporary) continue;
      const pidMatch = /^(\d+)\.[^.]+\.partial$/.exec(entry.slice(asset.length + 1));
      const fullEntry = path.join(directory, entry);
      const staleEntry = pidMatch
        ? isPidDead(Number(pidMatch[1]))
        : await fs.stat(fullEntry).then(st => Date.now() - st.mtimeMs > INSTALL_TIMEOUT_MS + 30_000, () => false);
      if (staleEntry) {
        await removeFile(fullEntry).catch(error => { if (!isBusy(error)) throw error; });
      }
    }
    // Download and verify into temporary before touching any existing cached binary/manifest so a failed
    // forced refresh (--install --force) leaves a previously verified cache intact for offline starts.
    const metadata = await releaseAssetMetadata(asset, { signal: controller.signal, requestImpl });
    const response = await responseFor(`https://github.com/${REPOSITORY}/releases/download/v${RELEASE_VERSION}/${asset}`, { signal: controller.signal, requestImpl });
    let bytes = 0;
    const hash = createHash('sha256');
    const digestStream = new Transform({
      transform(chunk, encoding, callback) {
        bytes += chunk.length;
        if (bytes > metadata.size || bytes > MAX_DOWNLOAD_BYTES) return callback(new Error(`Downloaded ${asset} exceeds its published size.`));
        hash.update(chunk);
        callback(null, chunk);
      },
    });
    await pipeline(response, digestStream, createWriteStream(temporary, { flags: 'wx', mode: 0o700 }), { signal: controller.signal });
    const sha256 = hash.digest('hex');
    if (bytes !== metadata.size) throw new Error(`Downloaded ${asset} is incomplete (${bytes}/${metadata.size} bytes).`);
    if (sha256 !== metadata.digest) throw new Error(`SHA-256 verification failed for ${asset}; the downloaded executable was discarded.`);
    checkAbort(controller.signal);
    await fs.rename(temporary, binary).catch(error => {
      if (!isBusy(error)) throw error;
      throw new Error(`${asset} is in use. Close all sessions that use it, then run --install --force again.`);
    });
    await atomicJson(manifest, { version: RELEASE_VERSION, asset, size: bytes, sha256, releaseDigest: metadata.digest });
    return binary;
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener('abort', onAbort);
    await removeFile(temporary);
    await removeFile(lock);
  }
}

async function manualBinary(filename) {
  try {
    const stat = await fs.stat(filename);
    if (!stat.isFile()) throw new Error('not a regular file');
    await fs.access(filename, process.platform === 'win32' ? fsConstants.F_OK : fsConstants.X_OK);
  } catch (error) {
    throw new Error(`Cannot execute TIGERTEAM_MCP_BINARY at ${filename}: ${error.message}. Select a native executable for this platform (and chmod +x on macOS/Linux).`, { cause: error });
  }
  return filename;
}

const HELP = `TigerTeam MCP Codex plugin (native release ${RELEASE_VERSION}; Node.js 18 or later)

Usage: node tigerteam-mcp.mjs [command]
  (no command)  Start the native MCP server over stdio.
  --configure [--data-dir "~/.tigerteam-mcp"] [--binary /absolute/path] [--hub-url https://host:18089]
                Save optional overrides outside the plugin installation. Zero
                configuration is required for same-machine collaboration: shells
                default to ~/.tigerteam-mcp and elect a local Hub automatically.
                To configure TIGERTEAM_AUTH_TOKEN for cross-machine LAN use, set
                it in your environment or add "authToken" in config.json using
                your own editor (never pass tokens on the command line).
  --install [--force]
                Download and SHA-256-verify the pinned native executable in
                advance (--force refreshes an existing cached copy).
  --show-config Print the effective paths and settings (tokens are redacted).
  --help        Show this help.

TIGERTEAM_DATA_DIR, TIGERTEAM_AUTH_TOKEN, and TIGERTEAM_HUB_URL override saved
settings. TIGERTEAM_MCP_BINARY selects a manually installed native executable;
TIGERTEAM_MCP_CODEX_CONFIG and TIGERTEAM_MCP_CODEX_CACHE override the config
file and native cache locations.
`;

export async function main(args = process.argv.slice(2), {
  env = process.env, platform = process.platform, arch, homeDir = os.homedir(),
  stdout = process.stdout, stderr = process.stderr, stdin = process.stdin, spawnImpl = spawn,
  shutdownGraceMs = 5000,
} = {}) {
  let controller;
  let input;
  let child;
  let signalExit;
  let hasInputData = false;
  let inputClosed = false;
  let inputError;
  let killTimer;
  let stopTimer;
  let stoppedByGraceTimeout = false;
  const signalHandlers = new Map();
  const stopChild = (signal = 'SIGTERM') => {
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    child.kill(signal);
    if (!killTimer) {
      killTimer = setTimeout(() => { if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL'); }, 3000);
    }
  };
  const scheduleGracefulStop = () => {
    if (child && !stopTimer) {
      stopTimer = setTimeout(() => {
        stoppedByGraceTimeout = true;
        stopChild();
      }, shutdownGraceMs);
    }
  };
  const onInputData = chunk => {
    if (chunk && chunk.length > 0) hasInputData = true;
  };
  const onInputEnd = () => {
    if (input && input.readableLength > 0) hasInputData = true;
    inputClosed = true;
    // Let the piped EOF flush any pending request and allow the server (and Hub goodbye) to shut down cleanly;
    // Windows has no SIGTERM, so killing immediately would terminate the process mid-request. Only cancel
    // pre-spawn binary resolution when the client disconnected without sending any request bytes.
    input?.end();
    if (!child && !hasInputData) {
      controller?.abort(new Error('TigerTeam MCP client closed stdin.'));
    }
    scheduleGracefulStop();
  };
  const onInputError = error => {
    inputError = error;
    controller?.abort(error);
    stopChild();
  };
  try {
    const { mode, values, force } = parseArgs(args);
    if (mode === 'help') { stdout.write(HELP); return 0; }
    const locations = resolvePaths({ env, platform, homeDir });
    if (mode === 'configure') {
      const previous = await readConfig(locations.configPath);
      const updated = { ...previous, ...values };
      if (updated.dataDir) updated.dataDir = absolutePath(updated.dataDir, homeDir);
      if (updated.binaryPath) updated.binaryPath = absolutePath(updated.binaryPath, homeDir);
      await saveConfig(locations.configPath, updated);
      const effective = await resolveConfiguration({ env, platform, homeDir });
      stderr.write(`TigerTeam MCP configuration saved to ${locations.configPath}. Data directory: ${effective.dataDir}. Run --install, then start a new chat.\n`);
      return 0;
    }
    const config = await resolveConfiguration({ env, platform, homeDir });
    if (mode === 'show-config') {
      const redacted = { version: RELEASE_VERSION, ...config };
      const hasToken = Boolean(redacted.authToken && redacted.authToken.trim());
      delete redacted.authToken;
      redacted.authTokenConfigured = hasToken;
      stdout.write(`${JSON.stringify(redacted, null, 2)}\n`);
      return 0;
    }
    controller = new AbortController();
    for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) {
      const handler = () => {
        signalExit = 128 + (os.constants.signals[signal] || 1);
        controller.abort(new Error(`TigerTeam MCP stopped by ${signal}.`));
        stopChild(signal);
      };
      signalHandlers.set(signal, handler);
      process.on(signal, handler);
    }
    if (mode === 'start') {
      input = new PassThrough({ highWaterMark: 1024 * 1024 });
      stdin.on('data', onInputData);
      stdin.once('end', onInputEnd);
      stdin.once('close', onInputEnd);
      stdin.once('error', onInputError);
      stdin.pipe(input);
      if ((stdin.readableEnded || stdin.destroyed) && !inputClosed) onInputEnd();
    }
    const binary = config.binaryPath ? await manualBinary(config.binaryPath) : await ensureBinary({
      cacheDir: config.cacheDir, platform, arch: arch || detectHostArchitecture({ platform, env }), force, signal: controller.signal,
    });
    checkAbort(controller.signal);
    if (mode === 'install') {
      stderr.write(`TigerTeam MCP ${RELEASE_VERSION} executable ready: ${binary}\n`);
      return 0;
    }
    const childEnv = { ...env, TIGERTEAM_DATA_DIR: config.dataDir };
    if (config.hubUrl) childEnv.TIGERTEAM_HUB_URL = config.hubUrl;
    if (config.authToken && config.authToken.trim()) childEnv.TIGERTEAM_AUTH_TOKEN = config.authToken;
    // Spawned over piped stdin (System.console() == null), TigerTeamMain enables MCP stdio automatically.
    // Note: Codex sets cwd to the plugin root via .mcp.json ("cwd": "."), so the tigerteam skill instructs
    // agents to pass the active repository's worktree and branch explicitly to joinChannel.
    child = spawnImpl(binary, [], {
      env: childEnv, stdio: ['pipe', 'inherit', 'inherit'], windowsHide: true, shell: false,
    });
    child.stdin.on('error', error => { if (error.code !== 'EPIPE') stderr.write(`TigerTeam MCP stdin: ${error.message}\n`); });
    input.pipe(child.stdin);
    if (inputClosed) scheduleGracefulStop();
    return await new Promise((resolve, reject) => {
      child.once('error', reject);
      child.once('exit', (code, signal) => {
        if (inputError) reject(inputError);
        else resolve(signalExit ?? (stoppedByGraceTimeout ? 0 : code ?? 128 + (os.constants.signals[signal] || 1)));
      });
    });
  } catch (error) {
    if (controller?.signal.aborted && !signalExit && inputClosed && !hasInputData) return 0;
    stderr.write(`TigerTeam MCP: ${error.message}\n`);
    return signalExit || 1;
  } finally {
    for (const [signal, handler] of signalHandlers) process.off(signal, handler);
    if (killTimer) clearTimeout(killTimer);
    if (stopTimer) clearTimeout(stopTimer);
    stdin.off('data', onInputData);
    stdin.off('end', onInputEnd);
    stdin.off('close', onInputEnd);
    stdin.off('error', onInputError);
    if (input) { stdin.unpipe(input); input.destroy(); stdin.pause(); }
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  process.exitCode = await main();
}
