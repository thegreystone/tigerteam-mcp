// Copyright (C) 2026-2027 Marcus Hirt. SPDX-License-Identifier: BSD-3-Clause
import assert from 'node:assert/strict';
import * as fs from 'node:fs/promises';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const pluginRoot = fileURLToPath(new URL('../', import.meta.url));
const repoRoot = path.resolve(pluginRoot, '..');
const readJson = async relative => JSON.parse(await fs.readFile(path.join(pluginRoot, relative), 'utf8'));

test('package selects the Codex compatibility manifest with explicit MCP registration', async () => {
  for (const portableFile of ['plugin.json', 'mcp.json']) {
    await assert.rejects(fs.access(path.join(pluginRoot, portableFile)), { code: 'ENOENT' });
  }

  const manifest = await readJson('.codex-plugin/plugin.json');
  assert.equal(manifest.name, 'tigerteam-mcp');
  assert.match(manifest.version, /^\d+\.\d+\.\d+$/);
  assert.equal(manifest.$schema, undefined);
  assert.equal(manifest.skills, './skills/');
  assert.equal(manifest.mcpServers, './.mcp.json');
  assert.equal(manifest.requires_local_executor, true);

  const configuration = await readJson(manifest.mcpServers);
  assert.deepEqual(Object.keys(configuration.mcpServers), ['tigerteam-mcp']);
  const server = configuration.mcpServers['tigerteam-mcp'];
  assert.equal(server.command, 'node');
  assert.deepEqual(server.args, ['./scripts/tigerteam-mcp.mjs']);
  assert.equal(server.cwd, '.', 'Codex compatibility .mcp.json does not expand ${PLUGIN_ROOT}; use cwd "." + relative script path');
  for (const requiredVar of [
    'TIGERTEAM_AUTH_TOKEN', 'TIGERTEAM_HUB_URL', 'TIGERTEAM_DATA_DIR',
    'TIGERTEAM_MCP_BINARY', 'TIGERTEAM_MCP_CODEX_CONFIG', 'TIGERTEAM_MCP_CODEX_CACHE',
    'TIGERTEAM_APPROVAL_ALLOW_REQUIRES_OPERATOR_TOKEN',
  ]) {
    assert.ok(Array.isArray(server.env_vars) && server.env_vars.includes(requiredVar), `Missing ${requiredVar} in env_vars`);
  }
  const launcher = path.resolve(pluginRoot, server.cwd, server.args[0]);
  assert.ok((await fs.stat(launcher)).isFile());

  const agyManifest = await readJson('.antigravity-plugin/plugin.json');
  assert.equal(agyManifest.name, 'tigerteam-mcp');
  assert.equal(agyManifest.version, manifest.version);
  const agyMcp = await readJson('mcp_config.json');
  assert.deepEqual(Object.keys(agyMcp.mcpServers), ['tigerteam-mcp']);
  const agyServer = agyMcp.mcpServers['tigerteam-mcp'];
  assert.equal(agyServer.command, 'node');
  assert.deepEqual(agyServer.args, ['${PLUGIN_ROOT}/scripts/tigerteam-mcp.mjs']);
  assert.ok((await fs.stat(agyServer.args[0].replace('${PLUGIN_ROOT}', pluginRoot))).isFile());
});

test('compatibility discovery preserves onboarding, skills, artwork and Claude sibling manifest', async () => {
  const manifest = await readJson('.codex-plugin/plugin.json');
  assert.equal(manifest.extensions['com.openai'].onboardingSkill, './skills/setup/SKILL.md');
  for (const skill of ['tigerteam', 'setup']) {
    const instructions = await fs.readFile(path.join(pluginRoot, manifest.skills, skill, 'SKILL.md'), 'utf8');
    assert.match(instructions, /^---\r?\nname: /);
  }

  assert.equal(manifest.interface.displayName, 'TigerTeam MCP');
  for (const asset of [manifest.interface.composerIcon, manifest.interface.logo]) {
    assert.ok((await fs.stat(path.join(pluginRoot, asset))).isFile());
  }

  const claudeManifest = JSON.parse(await fs.readFile(path.join(repoRoot, 'plugin', '.claude-plugin', 'plugin.json'), 'utf8'));
  assert.equal(claudeManifest.name, 'tigerteam-mcp');
  assert.equal(claudeManifest.version, undefined, 'Claude git-subdir plugin tracks commits when version is omitted');
  assert.match(claudeManifest.mcpServers, /^https:\/\/github\.com\/thegreystone\/tigerteam-mcp\/releases\/download\/v\d+\.\d+\.\d+\/tigerteam-mcp-server-\d+\.\d+\.\d+-universal\.mcpb$/);
  assert.ok((await fs.stat(path.join(repoRoot, 'plugin', claudeManifest.icon))).isFile());
  const claudeSkill = await fs.readFile(path.join(repoRoot, 'plugin', 'skills', 'tigerteam', 'SKILL.md'), 'utf8');
  assert.match(claudeSkill, /^---\r?\nname: tigerteam/);
});
