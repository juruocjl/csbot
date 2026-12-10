/**
 * Direct public HTTP(S) fetch that tolerates Clash fake-IP answers.
 *
 * The shipped `web-fetch-http` provider pins every connection to the addresses
 * it resolved and refuses any answer that is not public unicast. Under Clash
 * Verge / mihomo with fake-IP enabled, every public hostname resolves into
 * 198.18.0.0/15, so that gate rejects ordinary pages before any request. The
 * TUN adapter maps the fake address back to the real domain, exactly as it does
 * for Chromium, so this provider keeps the same public-IP validation with one
 * narrow exception: a non-literal hostname whose complete answer set is inside
 * the fake-IP range may pin the fake address.
 *
 * Everything else stays fail-closed: IP literals (including 198.18.0.1), any
 * private, loopback, link-local, CGNAT/Tailscale or metadata answer, local-only
 * hostnames, authenticated URLs and cross-origin redirects are still refused.
 */
import { HttpFetchProvider, DEFAULT_USER_AGENT } from '@deepseek-ai/dsh-web-fetch-http';
import { WebError } from '@deepseek-ai/dsh-web';
import { lookup } from 'node:dns/promises';
import { isIP } from 'node:net';
import ipaddr from 'ipaddr.js';

export const name = 'csbot-public-fetch';
export const inject = ['web'];
/** Registry id selected through the `web.fetchProvider` configuration. */
export const CLASH_FAKE_IP_PROVIDER_ID = 'csbot-public';

const FAKE_IP_FIRST_OCTET = 198;
const FAKE_IP_SECOND_OCTETS = new Set([18, 19]);
const BLOCKED_HOSTNAMES = new Set([
  'localhost', 'metadata', 'metadata.google.internal', 'metadata.goog',
  'instance-data', 'ip6-localhost', 'ip6-loopback',
]);
const BLOCKED_NAME_SUFFIXES = [
  '.localhost', '.local', '.internal', '.localdomain', '.home.arpa', '.ts.net',
];
const NUMERIC_LABEL = /^(?:0[xX][0-9a-fA-F]+|[0-9]+)$/;

// RFC 6052 layouts a DNS64 answer may use to carry an IPv4 destination. The
// native provider discovers the active prefix and rejects a translation to a
// non-public IPv4 address; the same check is kept here so allowing fake-IP
// never weakens the NAT64 boundary.
const RFC6052_PREFIX_LENGTHS = [32, 40, 48, 56, 64, 96];
const IPV4ONLY_DISCOVERY_HOST = 'ipv4only.arpa';
const IPV4ONLY_SENTINELS = new Set(['192.0.0.170', '192.0.0.171']);

function unbracket(hostname) {
  const text = String(hostname ?? '');
  return text.startsWith('[') && text.endsWith(']') ? text.slice(1, -1) : text;
}

/** `true` only for a public unicast literal, mirroring the native provider. */
export function isPublicAddress(input) {
  let parsed;
  try {
    parsed = ipaddr.parse(unbracket(input));
  } catch {
    return false;
  }
  if (parsed instanceof ipaddr.IPv4) return parsed.range() === 'unicast';
  if (parsed.isIPv4MappedAddress()) return parsed.toIPv4Address().range() === 'unicast';
  return parsed.range() === 'unicast';
}

/** True only for an IPv4 answer inside Clash's 198.18.0.0/15 fake-IP range. */
export function isClashFakeIp(address, family) {
  if (family !== 4) return false;
  const parts = String(address ?? '').split('.');
  if (parts.length !== 4) return false;
  const octets = parts.map(Number);
  if (octets.some(octet => !Number.isInteger(octet) || octet < 0 || octet > 255)) return false;
  return octets[0] === FAKE_IP_FIRST_OCTET && FAKE_IP_SECOND_OCTETS.has(octets[1]);
}

/**
 * A name allowed to resolve: not an IP literal, not a local-only name, and
 * shaped like a registrable public name. This is what keeps the fake-IP
 * exception from weakening literal or intranet blocking.
 */
export function isPublicHostname(hostname) {
  const host = unbracket(hostname).toLowerCase().replace(/\.$/, '');
  if (!host || isIP(host) !== 0) return false;
  if (BLOCKED_HOSTNAMES.has(host) || BLOCKED_NAME_SUFFIXES.some(suffix => host.endsWith(suffix)))
    return false;
  const labels = host.split('.');
  if (labels.length < 2 || labels.some(label => !label)) return false;
  return !labels.every(label => NUMERIC_LABEL.test(label));
}

function raceWithSignal(promise, signal) {
  if (signal === undefined) return promise;
  const abortError = () => new Error('web fetch aborted during hostname resolution', {cause: signal.reason});
  if (signal.aborted) return Promise.reject(abortError());
  return new Promise((resolve, reject) => {
    const abort = () => reject(abortError());
    signal.addEventListener('abort', abort, {once: true});
    promise.then(resolve, reject).finally(() => signal.removeEventListener('abort', abort));
  });
}

/** Extract one IPv4 address from an RFC 6052 IPv6 layout. */
function embeddedIpv4Address(bytes, prefixLength) {
  if (prefixLength === 96) return bytes.slice(12, 16).join('.');
  if (bytes[8] !== 0) return undefined;
  const prefixBytes = prefixLength / 8;
  const beforeReservedOctet = 8 - prefixBytes;
  return [...bytes.slice(prefixBytes, prefixBytes + beforeReservedOctet),
    ...bytes.slice(9, 13 - beforeReservedOctet)].join('.');
}

/** Discover the active DNS64 prefix set through RFC 7050's reserved hostname. */
async function discoverNat64Prefixes(resolver, signal) {
  const discovered = await raceWithSignal(resolver(IPV4ONLY_DISCOVERY_HOST,
    {all: true, order: 'verbatim'}), signal);
  const prefixes = [];
  const seen = new Set();
  for (const entry of discovered) {
    if (entry.family !== 6 || isIP(entry.address) !== 6) continue;
    const bytes = ipaddr.parse(entry.address).toByteArray();
    for (const length of RFC6052_PREFIX_LENGTHS) {
      const embedded = embeddedIpv4Address(bytes, length);
      if (embedded === undefined || !IPV4ONLY_SENTINELS.has(embedded)) continue;
      const prefixBytes = bytes.slice(0, length / 8);
      const key = `${length}:${prefixBytes.join('.')}`;
      if (seen.has(key)) continue;
      seen.add(key);
      prefixes.push({bytes: prefixBytes, length});
    }
  }
  return prefixes;
}

/** Return the RFC 6052-embedded IPv4 when an IPv6 address matches a discovered prefix. */
function translatedIpv4Address(input, prefixes) {
  if (isIP(input) !== 6) return undefined;
  const bytes = ipaddr.parse(input).toByteArray();
  for (const prefix of prefixes) {
    if (!prefix.bytes.every((byte, index) => bytes[index] === byte)) continue;
    const embedded = embeddedIpv4Address(bytes, prefix.length);
    if (embedded !== undefined) return embedded;
  }
  return undefined;
}

/**
 * Resolve once and return the address set the transport may pin. Public
 * destinations pass unchanged; an all-fake-IP answer set for a public hostname
 * also passes so the TUN adapter can route it by domain. Every other shape is
 * refused with the native `WEB_BLOCKED_URL` code.
 */
export async function resolvePublicOrFakeIp(hostname, signal, resolver = lookup) {
  const host = unbracket(hostname);
  const literalFamily = isIP(host);
  if (literalFamily !== 0) {
    if (!isPublicAddress(host))
      throw new WebError(`URL hostname "${hostname}" resolves to a non-public IP address`, 'WEB_BLOCKED_URL');
    return [{address: host, family: literalFamily}];
  }
  if (!isPublicHostname(host))
    throw new WebError(`URL hostname "${hostname}" resolves to a non-public IP address`, 'WEB_BLOCKED_URL');
  const answers = await raceWithSignal(resolver(host, {all: true, order: 'verbatim'}), signal);
  if (!answers.length)
    throw new WebError(`hostname "${hostname}" resolved to no addresses`, 'WEB_PROVIDER_ERROR');
  const nat64Prefixes = answers.some(entry => entry.family === 6 && isIP(entry.address) === 6)
    ? await discoverNat64Prefixes(resolver, signal)
    : [];
  const addresses = [];
  for (const entry of answers) {
    if ((entry.family !== 4 && entry.family !== 6) || isIP(entry.address) !== entry.family)
      throw new WebError(`hostname "${hostname}" resolved to an invalid IP address`, 'WEB_PROVIDER_ERROR');
    if (!isPublicAddress(entry.address) && !isClashFakeIp(entry.address, entry.family))
      throw new WebError(`URL hostname "${hostname}" resolves to a non-public IP address`, 'WEB_BLOCKED_URL');
    const translated = translatedIpv4Address(entry.address, nat64Prefixes);
    if (translated !== undefined && !isPublicAddress(translated))
      throw new WebError(`URL hostname "${hostname}" resolves through NAT64 to a non-public IPv4 address`, 'WEB_BLOCKED_URL');
    addresses.push({address: entry.address, family: entry.family});
  }
  // Real Clash answers are all-fake or all-real; a mixed set is still valid to
  // pin, because every entry individually passed the public/fake-IP gate above.
  return addresses;
}

export class ClashFakeIpFetchProvider extends HttpFetchProvider {
  // The parent's instance field is the native "http" id; override it so this
  // provider can coexist with the shipped one and be selected by id.
  id = CLASH_FAKE_IP_PROVIDER_ID;

  constructor(limits = {}, resolveAddresses) {
    super({maxResponseBytes: 500000, maxBodyChars: 300000, timeoutMs: 15000,
      maxRedirects: 3, userAgent: DEFAULT_USER_AGENT, ...limits},
    resolveAddresses ?? ((hostname, signal) => resolvePublicOrFakeIp(hostname, signal)));
  }
}

/** Register the fake-IP-aware direct provider selected by the web profile. */
export function apply(ctx, config = {}) {
  const provider = new ClashFakeIpFetchProvider(config);
  ctx.web.registerFetchProvider(provider);
}
