/** Offline checks for the Clash fake-IP-aware direct fetch provider. */
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {dirname, join} from 'node:path';
import test from 'node:test';
import {
  ClashFakeIpFetchProvider, CLASH_FAKE_IP_PROVIDER_ID,
  isPublicAddress, isClashFakeIp, isPublicHostname, resolvePublicOrFakeIp,
} from '../ai_runtime/dsh/public-fetch.mjs';
import {WebError} from '../ai_runtime/dsh/node_modules/@deepseek-ai/dsh-web/lib/index.js';

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, '..');

test('fake-IP classification is exactly the Clash 198.18.0.0/15 pool', () => {
  for (const address of ['198.18.0.19', '198.18.255.255', '198.19.0.1', '198.19.255.255'])
    assert.equal(isClashFakeIp(address, 4), true, address);
  for (const address of ['198.17.255.255', '198.20.0.1', '10.0.0.1', '93.184.216.34', '2606:4700:4700::1111'])
    assert.equal(isClashFakeIp(address, 4), false, address);
  assert.equal(isClashFakeIp('198.18.0.19', 6), false);
});

test('public-address classification keeps the native public-unicast rule', () => {
  for (const address of ['93.184.216.34', '8.8.8.8', '2606:4700:4700::1111'])
    assert.equal(isPublicAddress(address), true, address);
  for (const address of ['198.18.0.19', '10.0.0.1', '127.0.0.1', '169.254.169.254',
    '100.64.0.1', '192.168.1.1', '::1', 'not-an-ip'])
    assert.equal(isPublicAddress(address), false, address);
});

test('only registrable public names may resolve, never literals or local names', () => {
  for (const host of ['www.vsgg.com', 'example.com'])
    assert.equal(isPublicHostname(host), true, host);
  for (const host of ['198.18.0.1', '127.0.0.1', '[::1]', 'localhost', 'foo.local',
    'printer.internal', 'gcp.tail6df6f.ts.net', 'gcp', '2130706433', ''])
    assert.equal(isPublicHostname(host), false, host);
});

test('a full fake-IP answer set passes; every other shape fails closed', async () => {
  const fake = async () => [{address: '198.18.0.19', family: 4}];
  assert.deepEqual(await resolvePublicOrFakeIp('www.vsgg.com', undefined, fake),
    [{address: '198.18.0.19', family: 4}]);

  const publicAnswers = async () => [
    {address: '93.184.216.34', family: 4},
    {address: '2606:4700:4700::1111', family: 6},
  ];
  assert.equal((await resolvePublicOrFakeIp('example.com', undefined, publicAnswers)).length, 2);

  const cases = [
    ['literal fake IP', '198.18.0.1', async () => [{address: '198.18.0.1', family: 4}]],
    ['literal loopback', '127.0.0.1', async () => [{address: '127.0.0.1', family: 4}]],
    ['mixed private', 'example.com', async () => [
      {address: '198.18.0.19', family: 4}, {address: '10.0.0.5', family: 4}]],
    ['private only', 'example.com', async () => [{address: '10.0.0.5', family: 4}]],
    ['metadata', 'example.com', async () => [{address: '169.254.169.254', family: 4}]],
    ['local name', 'foo.local', async () => [{address: '198.18.0.19', family: 4}]],
    ['empty', 'example.com', async () => []],
  ];
  for (const [label, host, resolver] of cases)
    await assert.rejects(resolvePublicOrFakeIp(host, undefined, resolver), WebError, label);
});

test('NAT64 translations to private IPv4 addresses are rejected', async () => {
  const prefix = '2606:4700:64::';
  const answer = address => [{address, family: 6}];
  const privateTranslation = async host => host === 'ipv4only.arpa'
    ? answer(`${prefix}c000:aa`)   // 192.0.0.170 sentinel publishes the /96
    : answer(`${prefix}a9fe:a9fe`); // 169.254.169.254 metadata
  await assert.rejects(resolvePublicOrFakeIp('example.com', undefined, privateTranslation),
    {code: 'WEB_BLOCKED_URL'});
  const publicTranslation = async host => host === 'ipv4only.arpa'
    ? answer(`${prefix}c000:aa`)
    : answer(`${prefix}5db8:d822`); // 93.184.216.34
  assert.equal((await resolvePublicOrFakeIp('example.com', undefined, publicTranslation)).length, 1);
});

test('the provider is registered under the id the launch profiles select', () => {
  assert.equal(CLASH_FAKE_IP_PROVIDER_ID, 'csbot-public');
  const runner = readFileSync(join(ROOT, 'ai_runtime/runner.py'), 'utf8');
  assert.match(runner, /"fetchProvider":"csbot-public"/);
  assert.match(runner, /"id":"csbot-public-fetch"/);
  assert.match(runner, /public-fetch\.mjs/);
  const launch = readFileSync(join(ROOT, 'ai_runtime/dsh/daemon-launch.mjs'), 'utf8');
  assert.match(launch, /fetchProvider: 'csbot-public'/);
  assert.match(launch, /'csbot-public-fetch'/);
  assert.match(launch, /public-fetch\.mjs/);
  const provider = new ClashFakeIpFetchProvider();
  assert.equal(provider.id, 'csbot-public');
});
