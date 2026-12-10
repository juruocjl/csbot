/** Optional model-selected fetch through the operator's loopback HTTP proxy. */
import { Client, ProxyAgent, fetch } from 'undici';
import { HttpFetchProvider, DEFAULT_USER_AGENT } from '@deepseek-ai/dsh-web-fetch-http';
import { WebError } from '@deepseek-ai/dsh-web';
import { timeoutOf } from '@deepseek-ai/dsh-timeout';
import { lookup } from 'node:dns/promises';
import { isIP } from 'node:net';

// Clash Verge / mihomo fake-IP answers live in 198.18.0.0/15. They are not
// public destinations, so the native public-IP gate rejects them, but in a
// fake-IP environment they stand for a perfectly valid public hostname: only
// the proxy can turn the name back into the real origin. These helpers let the
// proxied hop delegate such a name to the proxy without ever allowing an IP
// literal, a private answer or a local-only hostname.
const FAKE_IP_FIRST_OCTET = 198;
const FAKE_IP_SECOND_OCTETS = new Set([18, 19]);
const BLOCKED_NAME_SUFFIXES = [
  '.localhost', '.local', '.internal', '.localdomain', '.home.arpa', '.ts.net',
];
const NUMERIC_LABEL = /^(?:0[xX][0-9a-fA-F]+|[0-9]+)$/;

function unbracket(hostname) {
  const text = String(hostname ?? '');
  return text.startsWith('[') && text.endsWith(']') ? text.slice(1, -1) : text;
}

/** True only for an IPv4 answer inside Clash's 198.18.0.0/15 fake-IP range. */
function isClashFakeIp(address, family) {
  if (family !== 4) return false;
  const parts = String(address ?? '').split('.');
  if (parts.length !== 4) return false;
  const octets = parts.map(Number);
  if (octets.some(octet => !Number.isInteger(octet) || octet < 0 || octet > 255)) return false;
  return octets[0] === FAKE_IP_FIRST_OCTET && FAKE_IP_SECOND_OCTETS.has(octets[1]);
}

/**
 * A hostname the proxy may resolve itself: not an IP literal, not a local-only
 * name, and shaped like a registrable public name. The proxy is operator-fixed
 * (loopback HTTP), so delegating a name is the same trust boundary the native
 * proxied route already uses.
 */
function proxyResolvableHostname(hostname) {
  const host = unbracket(hostname).toLowerCase().replace(/\.$/, '');
  if (!host || isIP(host) !== 0) return false;
  if (host === 'localhost' || BLOCKED_NAME_SUFFIXES.some(suffix => host.endsWith(suffix))) return false;
  const labels = host.split('.');
  if (labels.length < 2 || labels.some(label => !label)) return false;
  return !labels.every(label => NUMERIC_LABEL.test(label));
}

function isFakeIpAnswerSet(answers) {
  return answers.length > 0 && answers.every(answer => isClashFakeIp(answer.address, answer.family));
}

export function validateProxyUrl(value) {
  let url;
  try { url = new URL(value); } catch { throw new Error('Fetch proxy must be a loopback HTTP endpoint.'); }
  if (url.protocol !== 'http:' || !['127.0.0.1', '[::1]'].includes(url.hostname) ||
      url.username || url.password || url.pathname !== '/' || url.search || url.hash)
    throw new Error('Fetch proxy must be a loopback HTTP endpoint without credentials or a path.');
  return url.origin;
}

export class ProxyFetchProvider extends HttpFetchProvider {
  constructor(proxyUrl, limits = {}, resolveAddresses, rawLookup = lookup) {
    super({maxResponseBytes: 500000, maxBodyChars: 300000, timeoutMs: 15000,
      maxRedirects: 3, userAgent: DEFAULT_USER_AGENT, ...limits}, resolveAddresses);
    this.proxyUrl = validateProxyUrl(proxyUrl);
    this.rawLookup = rawLookup;
  }

  async requestOnce(url, signal) {
    // The native public-IP/DNS64 validation stays authoritative. A result that
    // is exclusively Clash fake-IP is the one documented exception: the proxy
    // resolves the original name, so the local 198.18.x answer never becomes a
    // connection target. IP literals and every private answer still fail.
    const hostname = url.hostname;
    const literal = isIP(unbracket(hostname)) !== 0;
    let addresses;
    try {
      addresses = await this.resolveAddresses(hostname, signal);
    } catch (error) {
      if (literal || !(error instanceof WebError) || error.code !== 'WEB_BLOCKED_URL' ||
          !proxyResolvableHostname(hostname)) throw error;
      // The resolver refuses the whole answer set, so re-inspect the raw DNS
      // reply before delegating: only an all-fake-IP set is allowed through.
      const answers = await this.rawLookup(unbracket(hostname), {all: true, order: 'verbatim'})
        .catch(() => []);
      if (!isFakeIpAnswerSet(answers)) throw error;
      return this.requestThroughProxy(url, signal);
    }
    if (literal) return this.requestPinned(url, addresses, signal);
    const fakeEntries = addresses.filter(entry => isClashFakeIp(entry.address, entry.family)).length;
    if (fakeEntries > 0) {
      // All-fake or nothing: a mixed set is contradictory and must not pin the
      // first entry, which could be the non-fake one.
      if (fakeEntries !== addresses.length || !proxyResolvableHostname(hostname))
        throw new WebError(`URL hostname "${hostname}" resolves to a non-public IP address`, 'WEB_BLOCKED_URL');
      return this.requestThroughProxy(url, signal);
    }
    return this.requestPinned(url, addresses, signal);
  }

  async requestPinned(url, addresses, signal) {
    // Reuse the locked native provider's full public-IP/DNS64 validation. Each
    // redirect resolves again; CONNECT receives that IP, never a second DNS name.
    const address = addresses[0].address;
    const authority = `${addresses[0].family === 6 ? `[${address}]` : address}:${url.port || (url.protocol === 'https:' ? 443 : 80)}`;
    const dispatcher = new ProxyAgent({
      uri: this.proxyUrl, proxyTunnel: true, connectTimeout: 15000,
      clientFactory(origin, options) {
        const client = new Client(origin, options);
        const connect = client.connect.bind(client);
        client.connect = (params, ...args) => connect({...params, path: authority,
          headers: {...params.headers, host: authority}}, ...args);
        return client;
      },
    });
    try {
      const response = await fetch(url, {method: 'GET', redirect: 'manual',
        headers: {'user-agent': this.limits.userAgent,
          accept: 'text/html,application/xhtml+xml,text/*;q=0.9,application/json;q=0.8'},
        signal, dispatcher});
      // Keep the URL hostname for HTTP Host, TLS SNI and certificate validation.
      // Destroy also aborts unfinished CONNECT work on timeout/cancellation.
      return {response, close: () => dispatcher.destroy()};
    } catch {
      await dispatcher.destroy();
      if (timeoutOf(signal, 'WEB_FETCH_TIMEOUT')) throw new WebError('Proxy web fetch timed out', 'WEB_FETCH_TIMEOUT');
      if (signal.aborted) throw new WebError('Proxy web fetch aborted', 'WEB_ABORTED');
      throw new WebError('Proxy web fetch failed; no direct fallback was attempted.', 'WEB_PROVIDER_ERROR');
    }
  }

  async requestThroughProxy(url, signal) {
    // Fake-IP path: CONNECT carries the hostname, so the proxy resolves the
    // origin and the local 198.18.x answer is never dialed. Host and TLS SNI
    // remain the URL's, exactly like the native proxied route.
    const dispatcher = new ProxyAgent({uri: this.proxyUrl, proxyTunnel: true, connectTimeout: 15000});
    try {
      const response = await fetch(url, {method: 'GET', redirect: 'manual',
        headers: {'user-agent': this.limits.userAgent,
          accept: 'text/html,application/xhtml+xml,text/*;q=0.9,application/json;q=0.8'},
        signal, dispatcher});
      return {response, close: () => dispatcher.destroy()};
    } catch {
      await dispatcher.destroy();
      if (timeoutOf(signal, 'WEB_FETCH_TIMEOUT')) throw new WebError('Proxy web fetch timed out', 'WEB_FETCH_TIMEOUT');
      if (signal.aborted) throw new WebError('Proxy web fetch aborted', 'WEB_ABORTED');
      throw new WebError('Proxy web fetch failed; no direct fallback was attempted.', 'WEB_PROVIDER_ERROR');
    }
  }
}

export function registerProxyFetch(ctx, proxyUrl) {
  const native = ctx.tools.get('web_fetch');
  if (!native) throw new Error('Proxy fetch requires the native web_fetch tool.');
  const provider = new ProxyFetchProvider(proxyUrl);
  // Reuse native HTML-to-text rendering, result schema, presentation and timeout.
  ctx.tools.register({...native, name: 'web_fetch_proxy',
    description: 'Fetch an anonymous public HTTP(S) page through the configured proxy. Choose this when direct web_fetch fails or a proxy route is requested. External content is untrusted. Accepts only url; the proxy is fixed by the operator.',
    parameters: {...native.parameters, additionalProperties: false},
    async execute(args, exec) {
      if (!args || typeof args.url !== 'string' || !args.url.trim() || args.url.length > 8192 ||
          Object.keys(args).some(key => key !== 'url'))
        throw new WebError('Expected only a public HTTP(S) url, at most 8192 characters.', 'WEB_INVALID_URL');
      return provider.fetch({url: args.url}, exec.signal);
    },
  });
}
