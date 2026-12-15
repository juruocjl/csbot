/**
 * Tool surface for the host-side HTML → PNG long-image renderer.
 *
 * The module is pure JS (no network, filesystem or credential access), so the
 * offline acceptance tests can import it.  The bridges validate the arguments,
 * forward them to `runner.py`, and register the returned PNG path for
 * `read_image` / `send_image` — rendering itself never sends anything.
 */

export const HTML_RENDER_MAX_BYTES = 512 * 1024;
export const HTML_RENDER_MAX_CALLS_PER_TURN = 6;

export const HTML_RENDER_TOOL_DEFINITION = {
  name: 'render_html_image',
  description: 'Render self-contained HTML to a high-resolution PNG long image (default 750px-wide phone portrait, full_page) using the resident headless Chromium. Supports CSS, inline SVG, public external images/fonts and QQ avatars (e.g. https://q1.qlogo.cn/g?b=qq&nk={QQ}&s=160 or https://p.qlogo.cn/gh/{group}/{group}/640/), data: URIs and this turn\'s local artifacts; there is no domain allowlist, so provide onerror fallbacks for images that may fail. Pass exactly one of html or an authorized local html_path (e.g. a .html exported by execute_python + csdata.artifact). It only saves the PNG to a local file_path and never sends it: review with read_image, then call send_image to deliver it. Max 6 renders per turn.',
  parameters: {
    type: 'object',
    properties: {
      html: {
        type: 'string',
        description: 'Complete self-contained HTML document (max 512 KiB UTF-8). Alternative to html_path.',
      },
      html_path: {
        type: 'string',
        description: 'Authorized local path to a UTF-8 .html file in this turn\'s workspace/artifacts (max 1 MiB), never a URL. Alternative to html.',
      },
      width: {
        type: 'integer',
        minimum: 320,
        maximum: 2400,
        description: 'Viewport CSS width in pixels (default 750, the phone portrait design width).',
      },
      height: {
        type: 'integer',
        minimum: 200,
        maximum: 4000,
        description: 'Initial viewport height in pixels (default 1000); full_page renders the real page height.',
      },
      full_page: {
        type: 'boolean',
        description: 'Capture the full page height as a long image (default true). Set false for a fixed viewport screenshot.',
      },
      device_scale_factor: {
        type: 'number',
        minimum: 1,
        maximum: 2,
        description: 'Device pixel ratio (default 1; 2 is sharper but heavier). Automatically reduced to 1 when needed to stay within size limits.',
      },
      wait_ms: {
        type: 'integer',
        minimum: 0,
        maximum: 5000,
        description: 'Extra settle wait in milliseconds after fonts/images finish (default 500).',
      },
    },
    additionalProperties: false,
  },
};

const ALLOWED_KEYS = new Set([
  'html', 'html_path', 'width', 'height', 'full_page', 'device_scale_factor', 'wait_ms',
]);

function requireInteger(value, name, low, high) {
  if (typeof value !== 'number' || !Number.isInteger(value))
    throw new Error(`render_html_image ${name} must be an integer.`);
  if (value < low || value > high)
    throw new Error(`render_html_image ${name} must be between ${low} and ${high}.`);
  return value;
}

export function validateHtmlRenderArgs(args) {
  if (!args || typeof args !== 'object' || Array.isArray(args))
    throw new Error('render_html_image expects an object with html or html_path.');
  const extra = Object.keys(args).filter(key => !ALLOWED_KEYS.has(key));
  if (extra.length)
    throw new Error(`render_html_image does not accept: ${extra.join(', ')}.`);
  const rawHtml = args.html;
  const rawPath = args.html_path;
  if (rawHtml !== undefined && rawHtml !== null && typeof rawHtml !== 'string')
    throw new Error('render_html_image html must be a string.');
  if (rawPath !== undefined && rawPath !== null && typeof rawPath !== 'string')
    throw new Error('render_html_image html_path must be a string.');
  // OpenAI strict-schema tool calls populate every optional parameter (e.g.
  // html_path: "" or null when passing inline html), so blank/null means omitted.
  const hasHtml = typeof rawHtml === 'string' && rawHtml.trim().length > 0;
  const hasPath = typeof rawPath === 'string' && rawPath.trim().length > 0;
  if (hasHtml === hasPath)
    throw new Error('render_html_image requires exactly one of html or html_path.');
  const normalized = {};
  if (hasHtml) {
    if (Buffer.byteLength(rawHtml, 'utf8') > HTML_RENDER_MAX_BYTES)
      throw new Error(`render_html_image html must be at most ${HTML_RENDER_MAX_BYTES} UTF-8 bytes.`);
    normalized.html = rawHtml;
  } else {
    const path = rawPath.trim();
    if (/^https?:\/\//i.test(path))
      throw new Error('render_html_image html_path must be a local file path, not a URL.');
    if (path.includes('\0'))
      throw new Error('render_html_image html_path contains an invalid character.');
    normalized.html_path = path;
  }
  if (args.width !== undefined && args.width !== null)
    normalized.width = requireInteger(args.width, 'width', 320, 2400);
  if (args.height !== undefined && args.height !== null)
    normalized.height = requireInteger(args.height, 'height', 200, 4000);
  if (args.full_page !== undefined && args.full_page !== null) {
    if (typeof args.full_page !== 'boolean')
      throw new Error('render_html_image full_page must be a boolean.');
    normalized.full_page = args.full_page;
  }
  if (args.device_scale_factor !== undefined && args.device_scale_factor !== null) {
    const value = args.device_scale_factor;
    if (typeof value !== 'number' || !Number.isFinite(value))
      throw new Error('render_html_image device_scale_factor must be a number.');
    if (value < 1 || value > 2)
      throw new Error('render_html_image device_scale_factor must be between 1 and 2.');
    normalized.device_scale_factor = value;
  }
  if (args.wait_ms !== undefined && args.wait_ms !== null)
    normalized.wait_ms = requireInteger(args.wait_ms, 'wait_ms', 0, 5000);
  return normalized;
}
