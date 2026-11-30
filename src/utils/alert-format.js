// @ts-check
/**
 * Canonical Slack alert format (v2) — shared across Aaron's Cloud Run fleet.
 *
 *   :rotating_light: *DM4 — dungeon run failed*
 *   *WHO:* `aaron@mixpanel.com` / `3276012`
 *   *WHAT:* `runner` / `POST /api/run` · `500` Internal Server Error
 *   *WHERE:* <https://github.com/mixpanel/dm4/blob/main/server/v5/runner.js#L212|server/v5/runner.js:212>
 *   *WHEN:* 11/26/26: Thursday @ 11:15 PM ET · +3 more since 11:02 PM
 *   *WHY:*
 *   > TypeError: Cannot read properties of undefined (reading 'events')
 *   ```
 *   at buildEvents (server/v5/runner.js:212:18)
 *   ```
 *   <https://console.cloud.google.com/logs/...|logs>
 *
 * Rules: every label always present. WHO falls back to the internal actor
 * ('cron', 'Cloud Tasks', ...), then to 'unknown caller'. WHAT always ends in a
 * status and a short message. No SHA, PR, run id, revision, or request bodies
 * in visible text — those stay in Cloud Logging. Pure function, no I/O, never
 * throws on odd input. Copy this file verbatim into a repo (CommonJS/TS/Go/
 * Python ports must produce byte-identical text for the same input; the
 * contract is snowcat/go-worker/internal/alertfmt/testdata/vectors.json).
 */

const DASH = '—';
const TITLE_MAX = 120;
const FIELD_MAX = 160;
const MSG_MAX_CHARS = 1000;
const MSG_MAX_LINES = 6;
const FRAMES_MAX = 8;
const FRAME_MAX = 200;

/** Short reason phrases for HTTP status codes. */
const HTTP_TEXT = {
	400: 'Bad Request', 401: 'Unauthorized', 403: 'Forbidden', 404: 'Not Found',
	405: 'Method Not Allowed', 408: 'Request Timeout', 409: 'Conflict', 410: 'Gone',
	413: 'Payload Too Large', 422: 'Unprocessable Entity', 429: 'Too Many Requests',
	499: 'Client Closed Request', 500: 'Internal Server Error', 501: 'Not Implemented',
	502: 'Bad Gateway', 503: 'Service Unavailable', 504: 'Gateway Timeout'
};

/** Slack mrkdwn escape. @param {unknown} s */
export function esc(s) {
	return String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

/** One line, trimmed, truncated with …. @param {unknown} v @param {number} max */
function oneLine(v, max) {
	const s = String(v ?? '').replace(/\s+/g, ' ').trim();
	return s.length > max ? s.slice(0, max - 1) + '…' : s;
}

/** Inline code span. Backticks inside would end the span, so they become '. @param {string} s */
function code(s) {
	return '`' + esc(s.replace(/`/g, "'")) + '`';
}

/** Present parts as code spans joined with ' / ', or '' when none. @param {unknown[]} parts */
function codeJoin(parts) {
	return parts.map(p => oneLine(p, FIELD_MAX)).filter(Boolean).map(code).join(' / ');
}

/**
 * '11:15 PM' in America/New_York. withDate adds the date and weekday:
 * '11/26/26: Thursday @ 11:15 PM'.
 * @param {number} ms
 * @param {boolean} [withDate]
 */
export function etTime(ms, withDate = true) {
	const d = new Date(ms);
	const parts = Object.fromEntries(
		new Intl.DateTimeFormat('en-US', {
			timeZone: 'America/New_York', weekday: 'long', month: '2-digit', day: '2-digit', year: '2-digit',
			hour: 'numeric', minute: '2-digit', hour12: true
		}).formatToParts(d).map(p => [p.type, p.value])
	);
	const time = `${parts.hour}:${parts.minute} ${String(parts.dayPeriod).toUpperCase()}`;
	return withDate ? `${parts.month}/${parts.day}/${parts.year}: ${parts.weekday} @ ${time}` : time;
}

/** Make a stack path repo-relative: strip file://, cwd, and container roots. @param {string} file */
function relPath(file) {
	let f = file.replace(/^file:\/\//, '');
	const cwd = typeof process !== 'undefined' && process.cwd ? process.cwd() + '/' : '';
	if (cwd && cwd !== '/' && f.startsWith(cwd)) f = f.slice(cwd.length);
	return f.replace(/^\/(app|workspace|usr\/src\/app)\//, '');
}

/**
 * First stack frame that is app code (not node_modules / node: internals).
 * Returns {file, line} with the path made repo-relative ('/app/' or cwd stripped).
 * @param {string | undefined} stack
 * @returns {{file: string, line: string} | null}
 */
export function whereFromStack(stack) {
	if (typeof stack !== 'string') return null;
	for (const raw of stack.split('\n').slice(1)) {
		const m = raw.match(/\(?((?:file:\/\/)?[^\s()]+?):(\d+):\d+\)?\s*$/);
		if (!m) continue;
		if (/node_modules|^node:|^internal\//.test(m[1])) continue;
		return { file: relPath(m[1]), line: m[2] };
	}
	return null;
}

/** A stack frame line: 'at fn (file:1:2)'. Ports convert their tracebacks to this shape. @param {string} l */
function isFrame(l) {
	return /^\s*at\s/.test(l);
}

/**
 * Error code or class for WHAT when there is no HTTP status:
 * 'ENOENT: no such file' -> 'ENOENT', 'TypeError: x' -> 'TypeError', else 'Error'.
 * @param {string} text
 */
function errorName(text) {
	const first = text.trim().split('\n')[0] || '';
	const c = first.match(/^(?:[\w$.]*Error:\s*)?(E[A-Z0-9]{2,}|[A-Z][A-Z0-9]*_[A-Z0-9_]+):/);
	if (c && c[1] !== 'ERROR') return c[1];
	const k = first.match(/^([A-Za-z_$][\w$.]*(?:Error|Exception))\b/);
	return k ? k[1] : 'Error';
}

/**
 * @typedef {object} AlertInput
 * @property {string} service        Human service name, e.g. 'DM4', 'Snowcat Worker'
 * @property {string} title          Short error (log message first line)
 * @property {string} [userId]
 * @property {string} [clientId]     project id / customer / client id
 * @property {string} [actor]        internal caller when there is no user/client: 'cron', 'Cloud Tasks', 'Eventarc'
 * @property {string} [component]    module / subarea / macro
 * @property {string} [path]         'POST /api/run' or job/task name
 * @property {string|number} [status] HTTP status, exit code, or error code
 * @property {string} [statusText]   short message after the status (else HTTP reason / 'job failed')
 * @property {string} [file]         WHERE file (else derived from stack)
 * @property {string|number} [line]
 * @property {string} [repoUrl]      GitHub blob base for WHERE links, e.g. 'https://github.com/mixpanel/dm4/blob/main'
 * @property {string} [stack]        Error stack (used for WHERE and WHY)
 * @property {string} [detail]       Longer error text (used for WHY when no stack, or prepended)
 * @property {number} atMs
 * @property {string[]} [notes]      dedupe/cap notes: '+3 more since 11:02 PM'
 * @property {string} [logsUrl]
 * @property {string} [envTag]       e.g. 'staging' — shown as [staging] before service; omit in prod
 */

/** @param {AlertInput} a @returns {string} */
export function formatAlert(a) {
	const title = oneLine(a.title, TITLE_MAX) || 'error';
	const env = a.envTag ? `[${esc(a.envTag)}] ` : '';
	const stack = typeof a.stack === 'string' ? a.stack.trim() : '';
	const detail = String(a.detail ?? '').trim();

	// WHO: user / client, else the internal actor, else say we do not know.
	const people = codeJoin([a.userId, a.clientId]);
	const actor = oneLine(a.actor, FIELD_MAX);
	const who = people || (actor ? `${code(actor)} (internal)` : '_unknown caller_');

	// WHAT: component / path · status + short message. Never a bare number.
	const st = oneLine(a.status, 40);
	const httpCode = /^\d{3}$/.test(st) && +st >= 100 && +st <= 599 ? +st : 0;
	const label = st || errorName(detail || stack || title);
	const text = oneLine(a.statusText, 80) ||
		(httpCode ? HTTP_TEXT[/** @type {keyof typeof HTTP_TEXT} */ (httpCode)] || (httpCode >= 500 ? 'Server Error' : 'Client Error') : 'job failed');
	const what = [codeJoin([a.component, a.path]), `${code(label)} ${esc(text)}`].filter(Boolean).join(' · ');

	// WHERE: GitHub link to file:line when the path is repo-relative.
	const where = a.file ? { file: relPath(String(a.file)), line: a.line != null ? String(a.line) : '' } : whereFromStack(stack);
	let whereText = DASH;
	if (where) {
		const label = esc(`${where.file}${where.line ? `:${where.line}` : ''}`);
		const base = String(a.repoUrl ?? '').trim().replace(/\/+$/, '');
		whereText = base && /^[\w@.-][\w@./-]*$/.test(where.file)
			? `<${base}/${where.file}${where.line ? `#L${where.line}` : ''}|${label}>`
			: label;
	}

	const when = [etTime(a.atMs) + ' ET', ...(a.notes || []).filter(Boolean)].map(esc).join(' · ');

	// WHY: the error message as a quote, the stack frames as a code block.
	const msgLines = [];
	const frames = [];
	if (detail) msgLines.push(...detail.split('\n'));
	if (stack) {
		const sl = stack.split('\n');
		let i = 0;
		for (; i < sl.length && !isFrame(sl[i]); i++) {
			if (!(i === 0 && msgLines.length && sl[0].trim() === msgLines[0].trim())) msgLines.push(sl[i]);
		}
		for (; i < sl.length; i++) {
			if (!isFrame(sl[i]) || /\(node:internal|at node:internal|\(internal\//.test(sl[i])) continue;
			const f = sl[i].trim().replace(/((?:file:\/\/)?\/[^\s():]+)/g, m => relPath(m));
			frames.push(f.length > FRAME_MAX ? f.slice(0, FRAME_MAX - 1) + '…' : f);
		}
	}
	let msg = msgLines.map(l => l.trim()).filter(Boolean).slice(0, MSG_MAX_LINES).join('\n');
	if (msg.length > MSG_MAX_CHARS) msg = msg.slice(0, MSG_MAX_CHARS - 1) + '…';
	if (!msg) msg = title;
	const why = msg.split('\n').map(l => `> ${esc(l)}`);
	if (frames.length) why.push('```', ...frames.slice(0, FRAMES_MAX).map(f => esc(f.replace(/```/g, "'''"))), '```');

	const lines = [
		`:rotating_light: ${env}*${esc(oneLine(a.service, 60))} — ${esc(title)}*`,
		`*WHO:* ${who}`,
		`*WHAT:* ${what}`,
		`*WHERE:* ${whereText}`,
		`*WHEN:* ${when}`,
		`*WHY:*`,
		...why
	];
	if (a.logsUrl) lines.push(`<${a.logsUrl}|logs>`);
	return lines.join('\n');
}

/**
 * Logs Explorer link pinned to the alert time (−1h / +30m).
 * @param {{project: string, service?: string, job?: string, needle?: string, atMs: number}} o
 */
export function logsExplorerUrl({ project, service, job, needle, atMs }) {
	const q = [
		job ? 'resource.type="cloud_run_job"' : 'resource.type="cloud_run_revision"',
		job ? `resource.labels.job_name="${job}"` : service ? `resource.labels.service_name="${service}"` : '',
		'severity>=ERROR',
		needle ? `jsonPayload.message:"${needle.slice(0, 120).replace(/\\/g, '\\\\').replace(/"/g, '\\"')}"` : ''
	].filter(Boolean).join('\n');
	const from = new Date(atMs - 3600_000).toISOString();
	const to = new Date(atMs + 1800_000).toISOString();
	return 'https://console.cloud.google.com/logs/query' +
		`;query=${encodeURIComponent(q)}` +
		`;timeRange=${encodeURIComponent(`${from}/${to}`)}` +
		`;cursorTimestamp=${encodeURIComponent(new Date(atMs).toISOString())}` +
		`?project=${encodeURIComponent(project)}`;
}
