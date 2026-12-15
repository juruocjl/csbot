/**
 * Tool surface for asynchronous maintainer issue reporting.
 *
 * The module is pure JS (no network, filesystem or credential access), so the
 * offline acceptance tests can import it.  The bridges validate arguments, cap
 * the per-turn report budget, and forward the normalized call to `runner.py`,
 * which owns the server-side scope/run_id context and the Matrix notify POST.
 */

export const ISSUE_REPORT_MAX_SUMMARY_CHARS = 200;
export const ISSUE_REPORT_MAX_DETAILS_CHARS = 2000;
export const ISSUE_REPORT_MAX_TOOL_NAME_CHARS = 80;
export const ISSUE_REPORT_MAX_CALLS_PER_TURN = 2;
export const ISSUE_REPORT_SEVERITIES = ['normal', 'urgent'];

export const ISSUE_REPORT_TOOL_DEFINITION = {
  name: 'report_issue',
  description: 'Asynchronously report a CSBot tool bug, parameter-validation error, data/environment failure, or blocker that you cannot resolve to the maintainer. Use it once when a tool keeps failing for reasons that are not your own argument errors: include the concrete error and context, then answer the group honestly with the current limitation. This only notifies the maintainer and returns immediately; it does not fix the problem, so do not wait for a reply or repeat the call. The server adds the group and run_id. Max 2 reports per turn.',
  parameters: {
    type: 'object',
    properties: {
      summary: {
        type: 'string',
        description: 'Short issue title/summary (required, max 200 chars).',
      },
      details: {
        type: 'string',
        description: 'Optional concrete error text, steps to reproduce and relevant context (max 2000 chars).',
      },
      tool_name: {
        type: 'string',
        description: 'Optional name of the failing tool, e.g. render_html_image (max 80 chars).',
      },
      severity: {
        type: 'string',
        enum: ['normal', 'urgent'],
        description: 'Optional urgency; blank or null means normal.',
      },
    },
    required: ['summary'],
    additionalProperties: false,
  },
};

const ALLOWED_KEYS = new Set(['summary', 'details', 'tool_name', 'severity']);

function optionalText(value, name, maxChars) {
  // OpenAI strict-schema calls populate every optional parameter (often as ""
  // or null), so both mean "not provided" here.
  if (value === undefined || value === null) return '';
  if (typeof value !== 'string')
    throw new Error(`report_issue ${name} must be a string.`);
  const text = value.trim();
  if (text.length > maxChars)
    throw new Error(`report_issue ${name} must be at most ${maxChars} characters.`);
  return text;
}

export function validateIssueReportArgs(args) {
  if (!args || typeof args !== 'object' || Array.isArray(args))
    throw new Error('report_issue expects an object with summary.');
  const extra = Object.keys(args).filter(key => !ALLOWED_KEYS.has(key));
  if (extra.length)
    throw new Error(`report_issue does not accept: ${extra.join(', ')}.`);
  if (typeof args.summary !== 'string' || !args.summary.trim())
    throw new Error('report_issue summary is required and must be a non-empty string.');
  const summary = args.summary.trim();
  if (summary.length > ISSUE_REPORT_MAX_SUMMARY_CHARS)
    throw new Error(`report_issue summary must be at most ${ISSUE_REPORT_MAX_SUMMARY_CHARS} characters.`);
  const details = optionalText(args.details, 'details', ISSUE_REPORT_MAX_DETAILS_CHARS);
  const toolName = optionalText(args.tool_name, 'tool_name', ISSUE_REPORT_MAX_TOOL_NAME_CHARS);
  let severity = optionalText(args.severity, 'severity', 16);
  severity = severity ? severity.toLowerCase() : 'normal';
  if (!ISSUE_REPORT_SEVERITIES.includes(severity))
    throw new Error("report_issue severity must be 'normal' or 'urgent'.");
  const normalized = {summary};
  if (details) normalized.details = details;
  if (toolName) normalized.tool_name = toolName;
  normalized.severity = severity;
  return normalized;
}
