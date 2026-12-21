// Markdown long-term memory for CSBot's DSH turns.
//
// The memory store is a flat directory of `.md` notes. Only three engineering
// guardrails remain here (scope-confined paths, atomic writes, size/count
// caps); the model itself decides what is worth remembering during normal
// conversation. Pure Node standard library, no Mneme dependency.
import {randomUUID} from 'node:crypto';
import {
  lstatSync, mkdirSync, readdirSync, readFileSync, realpathSync, renameSync,
  statSync, unlinkSync, writeFileSync,
} from 'node:fs';
import {dirname, join, resolve} from 'node:path';

export const MAX_FILE_BYTES = 65536;
export const MAX_TOTAL_BYTES = 524288;
export const MAX_FILES = 64;
export const INDEX_INJECT_MAX_CHARS = 12000;

const NOTE_NAME = /^[A-Za-z0-9\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff._ -]{0,76}\.md$/;
const RESERVED_NAME = /^(?:CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9])$/i;
const EMPTY_CONTEXT = '当前记忆笔记为空；如需长期记住稳定事实、群友称呼、黑话或约定，可直接用 `memory_write` 创建 `INDEX.md` 及对应主题 `.md` 文件。';
const NO_INDEX_HINT = '未找到 `INDEX.md`；可用 `memory_read` 查看上述文件，建议维护 `INDEX.md` 作为总索引。';

function invalid(message) {
  return new Error(message);
}

export function validateNoteName(raw) {
  if (typeof raw !== 'string') throw invalid('记忆文件名必须是字符串');
  if (!raw) throw invalid('记忆文件名不能为空');
  if (raw.includes('\0')) throw invalid('记忆文件名不能包含空字符');
  if (raw.includes('/') || raw.includes('\\') || raw.includes('..')) {
    throw invalid('记忆文件名必须是扁平的单层 .md 文件名，不能包含路径分隔符或 ..');
  }
  if (!NOTE_NAME.test(raw)) {
    throw invalid('记忆文件名只能由中英文、数字、点、下划线、空格和连字符组成，以字母/数字/中文开头、以 .md 结尾，最长 78 字符');
  }
  if (RESERVED_NAME.test(raw.slice(0, -3))) {
    throw invalid('记忆文件名不能使用 Windows 保留设备名');
  }
  return raw;
}

function isLink(info) {
  return Boolean(info && info.isSymbolicLink());
}

function existingDir(notesDir, {create = false} = {}) {
  if (typeof notesDir !== 'string' || !notesDir.trim()) throw invalid('记忆笔记目录不可用');
  const base = resolve(notesDir);
  let info;
  try {
    info = lstatSync(base);
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
    if (!create) return null;
    mkdirSync(base, {recursive: true, mode: 0o700});
    info = lstatSync(base);
  }
  if (isLink(info)) throw invalid('notes 目录不能是符号链接或 junction');
  if (!info.isDirectory()) throw invalid('notes 路径不是目录');
  const real = realpathSync(base);
  if (isLink(lstatSync(real))) throw invalid('notes 目录不能是符号链接或 junction');
  return real;
}

function targetInfo(base, name) {
  const target = join(base, name);
  let info = null;
  try {
    info = lstatSync(target);
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  if (info) {
    if (isLink(info)) throw invalid('目标笔记不能是符号链接或 junction');
    if (!info.isFile()) throw invalid('目标笔记不是普通文件');
    const real = realpathSync(target);
    if (dirname(real) !== base) throw invalid('目标笔记不在受控的 notes 目录内');
  }
  return target;
}

function listRaw(base) {
  const entries = readdirSync(base, {withFileTypes: true});
  const files = [];
  for (const entry of entries) {
    let name;
    try { name = validateNoteName(entry.name); } catch { continue; }
    if (entry.isSymbolicLink() || !entry.isFile()) continue;
    const path = join(base, name);
    try {
      const info = lstatSync(path);
      if (isLink(info) || !info.isFile()) continue;
      files.push({name, path, bytes: info.size, mtime: info.mtime});
    } catch { /* vanished between listing and stat */ }
  }
  files.sort((a, b) => {
    if (a.name === 'INDEX.md') return b.name === 'INDEX.md' ? 0 : -1;
    if (b.name === 'INDEX.md') return 1;
    return a.name < b.name ? -1 : a.name > b.name ? 1 : 0;
  });
  return files;
}

function firstHeading(text) {
  const match = /^#\s+(.+?)\s*$/m.exec(text);
  return match ? match[1].trim() : '';
}

function readText(base, name) {
  const target = targetInfo(base, name);
  let info;
  try { info = statSync(target); } catch (error) {
    if (error?.code === 'ENOENT') throw new Error(`记忆笔记不存在：${name}`);
    throw error;
  }
  return {target, info, text: readFileSync(target, 'utf8')};
}

function sleepSync(ms) {
  try { Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms); }
  catch { /* best-effort short backoff */ }
}

function atomicWrite(base, name, content) {
  const target = join(base, name);
  const temp = join(base, `.tmp-${randomUUID()}.part`);
  try {
    writeFileSync(temp, content, {encoding: 'utf8', flag: 'wx', mode: 0o600});
    for (let attempt = 0; ; attempt++) {
      try {
        renameSync(temp, target);
        break;
      } catch (error) {
        if (attempt < 2 && (error?.code === 'EPERM' || error?.code === 'EACCES')) {
          sleepSync(30);
          continue;
        }
        throw error;
      }
    }
  } finally {
    try { unlinkSync(temp); } catch { /* already renamed or never created */ }
  }
}

function bytesOf(text) {
  return Buffer.byteLength(text, 'utf8');
}

function ensureRoom(base, name, bytes) {
  const files = listRaw(base);
  const existing = files.find(item => item.name === name);
  const total = files.reduce((sum, item) => sum + item.bytes, 0);
  if (bytes > MAX_FILE_BYTES) {
    throw invalid(`单篇记忆笔记不能超过 ${MAX_FILE_BYTES} 字节（当前 ${bytes} 字节）`);
  }
  if (!existing && files.length >= MAX_FILES) {
    throw invalid(`记忆笔记数量已达上限 ${MAX_FILES} 篇，请先合并或删除旧笔记`);
  }
  if (total - (existing?.bytes ?? 0) + bytes > MAX_TOTAL_BYTES) {
    throw invalid(`当前记忆笔记总容量不能超过 ${MAX_TOTAL_BYTES} 字节，请先精简旧笔记`);
  }
}

export function loadMemoryContext(notesDir, maxChars = INDEX_INJECT_MAX_CHARS) {
  const base = existingDir(notesDir);
  const files = base ? listRaw(base) : [];
  if (!files.length) return EMPTY_CONTEXT;
  const limit = Number.isFinite(maxChars) && maxChars > 0 ? Math.trunc(maxChars) : INDEX_INJECT_MAX_CHARS;
  const header = ['长期记忆笔记（Markdown）文件清单：',
    ...files.map(file => `- ${file.name} (${file.bytes} bytes, ${file.mtime.toISOString().slice(0, 10)})`)].join('\n');
  const index = files.find(file => file.name === 'INDEX.md');
  if (!index) return `${header}\n\n${NO_INDEX_HINT}`;
  let text;
  try { text = readFileSync(join(base, 'INDEX.md'), 'utf8'); }
  catch { return `${header}\n\n${NO_INDEX_HINT}`; }
  const prefix = `${header}\n\n【INDEX.md 全文】\n`;
  const note = '\n\n（`INDEX.md` 内容超出注入上限，已截断；可使用 `memory_read(\'INDEX.md\')` 查看余下内容）';
  const budget = Math.max(0, limit - prefix.length - note.length);
  if (text.length > budget) {
    return prefix + text.slice(0, budget) + note;
  }
  return prefix + text;
}

function resolveDir(notesDir, readOnly) {
  return existingDir(notesDir, {create: !readOnly});
}

function sessionFor(resolveSession, exec) {
  const session = resolveSession(exec) || {};
  return {notesDir: session.notesDir, readOnly: Boolean(session.readOnly)};
}

const output = {schema: {type: 'object'}, render: (_, value) => [{type: 'text', text: JSON.stringify(value)}]};

export function registerMarkdownMemoryTools(ctx, resolveSession) {
  const register = definition => ctx.tools.register({...definition, output});

  register({
    name: 'memory_list',
    description: '列出当前会话长期记忆笔记（Markdown 文件）：文件名、字节数、更新时间和首个标题。',
    parameters: {type: 'object', properties: {}, required: [], additionalProperties: false},
    async execute(args, exec) {
      const {notesDir} = sessionFor(resolveSession, exec);
      const base = existingDir(notesDir);
      const files = base ? listRaw(base) : [];
      return {
        files: files.map(file => ({
          name: file.name,
          bytes: file.bytes,
          updated_at: file.mtime.toISOString(),
          first_heading: firstHeading(readFileSync(file.path, 'utf8')),
        })),
        total_files: files.length,
        total_bytes: files.reduce((sum, file) => sum + file.bytes, 0),
        max_bytes: MAX_TOTAL_BYTES,
      };
    },
  });

  register({
    name: 'memory_read',
    description: '按行号读取一篇长期记忆笔记。默认从第 1 行读 400 行；返回 total_lines 与 truncated。',
    parameters: {type: 'object', properties: {
      path: {type: 'string', description: '笔记文件名，例如 INDEX.md 或 members.md。'},
      offset: {type: 'integer', minimum: 1, description: '起始行号，默认 1。'},
      limit: {type: 'integer', minimum: 1, description: '最多读取的行数，默认 400。'},
    }, required: ['path'], additionalProperties: false},
    async execute(args, exec) {
      const {notesDir} = sessionFor(resolveSession, exec);
      const base = existingDir(notesDir);
      if (!base) throw new Error('记忆笔记目录不存在');
      const name = validateNoteName(args.path);
      const {text} = readText(base, name);
      const lines = text.split(/\r?\n/);
      if (lines.length && lines[lines.length - 1] === '') lines.pop();
      const offset = Number.isInteger(args.offset) && args.offset >= 1 ? args.offset : 1;
      const limit = Number.isInteger(args.limit) && args.limit >= 1 ? args.limit : 400;
      const start = offset - 1;
      const selected = lines.slice(start, start + limit);
      return {
        path: name,
        offset,
        limit,
        content: selected.join('\n'),
        total_lines: lines.length,
        truncated: start + selected.length < lines.length,
      };
    },
  });

  register({
    name: 'memory_search',
    description: '在当前会话的全部长期记忆笔记中做大小写无关的纯文本逐行搜索。默认最多返回 30 条，上限 100 条。',
    parameters: {type: 'object', properties: {
      query: {type: 'string', description: '要搜索的文本（大小写无关的字面匹配）。'},
      limit: {type: 'integer', minimum: 1, description: '最多返回条数，默认 30，上限 100。'},
    }, required: ['query'], additionalProperties: false},
    async execute(args, exec) {
      const {notesDir} = sessionFor(resolveSession, exec);
      const base = existingDir(notesDir);
      const needle = String(args.query ?? '').trim().toLowerCase();
      const raw = Number(args.limit);
      const limit = Number.isFinite(raw) ? Math.min(100, Math.max(1, Math.trunc(raw))) : 30;
      const matches = [];
      let total = 0;
      if (base && needle) {
        for (const file of listRaw(base)) {
          const lines = readFileSync(file.path, 'utf8').split(/\r?\n/);
          for (let index = 0; index < lines.length; index++) {
            if (!lines[index].toLowerCase().includes(needle)) continue;
            total++;
            if (matches.length < limit) {
              matches.push({path: file.name, line: index + 1, text: lines[index]});
            }
          }
        }
      }
      return {matches, total};
    },
  });

  register({
    name: 'memory_write',
    description: '新建或整篇覆盖一篇长期记忆笔记（Markdown）。需要长期记住的事实、称呼、黑话、约定等由你判断后写入，并同步维护 INDEX.md。',
    parameters: {type: 'object', properties: {
      path: {type: 'string', description: '单层 .md 文件名，例如 INDEX.md 或 members.md。'},
      content: {type: 'string', description: '完整文件内容（UTF-8，单文件最多 64 KiB）。'},
    }, required: ['path', 'content'], additionalProperties: false},
    async execute(args, exec) {
      const {notesDir, readOnly} = sessionFor(resolveSession, exec);
      if (readOnly) return {ok: false, error: '当前记忆为只读（本轮不允许修改记忆笔记）。'};
      const name = validateNoteName(args.path);
      if (typeof args.content !== 'string') throw new Error('content 必须是字符串');
      const base = resolveDir(notesDir, false);
      const bytes = bytesOf(args.content);
      ensureRoom(base, name, bytes);
      const created = !listRaw(base).some(file => file.name === name);
      atomicWrite(base, name, args.content);
      return {ok: true, path: name, bytes, created};
    },
  });

  register({
    name: 'memory_edit',
    description: '精确编辑一篇长期记忆笔记：默认要求 old_text 唯一匹配；replace_all=true 时替换全部匹配。',
    parameters: {type: 'object', properties: {
      path: {type: 'string', description: '单层 .md 文件名。'},
      old_text: {type: 'string', description: '要被替换的原文（必须非空；默认须全文件唯一匹配）。'},
      new_text: {type: 'string', description: '替换后的文本。'},
      replace_all: {type: 'boolean', description: '是否替换全部匹配，默认 false。'},
    }, required: ['path', 'old_text', 'new_text'], additionalProperties: false},
    async execute(args, exec) {
      const {notesDir, readOnly} = sessionFor(resolveSession, exec);
      if (readOnly) return {ok: false, error: '当前记忆为只读（本轮不允许修改记忆笔记）。'};
      const name = validateNoteName(args.path);
      if (typeof args.old_text !== 'string' || !args.old_text) throw new Error('old_text 必须是非空字符串');
      if (typeof args.new_text !== 'string') throw new Error('new_text 必须是字符串');
      const base = existingDir(notesDir);
      if (!base) throw new Error('记忆笔记目录不存在');
      const {text} = readText(base, name);
      const count = text.split(args.old_text).length - 1;
      if (count === 0) throw new Error(`未在 ${name} 中找到 old_text 指定的原文`);
      if (count > 1 && args.replace_all !== true) {
        throw new Error(`old_text 在 ${name} 中匹配到 ${count} 处，请提供更精确的上下文，或设置 replace_all=true`);
      }
      const updated = args.replace_all === true
        ? text.split(args.old_text).join(args.new_text)
        : text.replace(args.old_text, () => args.new_text);
      const bytes = bytesOf(updated);
      ensureRoom(base, name, bytes);
      atomicWrite(base, name, updated);
      return {ok: true, path: name, replacements: args.replace_all === true ? count : 1, bytes};
    },
  });

  register({
    name: 'memory_delete',
    description: '删除一篇长期记忆笔记（如内容已过期或被合并）。文件不存在时安全返回 deleted=false。',
    parameters: {type: 'object', properties: {
      path: {type: 'string', description: '单层 .md 文件名。'},
    }, required: ['path'], additionalProperties: false},
    async execute(args, exec) {
      const {notesDir, readOnly} = sessionFor(resolveSession, exec);
      if (readOnly) return {ok: false, error: '当前记忆为只读（本轮不允许修改记忆笔记）。'};
      const name = validateNoteName(args.path);
      const base = existingDir(notesDir);
      if (!base) return {ok: true, path: name, deleted: false};
      const target = targetInfo(base, name);
      let info = null;
      try { info = lstatSync(target); } catch (error) {
        if (error?.code !== 'ENOENT') throw error;
      }
      if (!info) return {ok: true, path: name, deleted: false};
      unlinkSync(target);
      return {ok: true, path: name, deleted: true};
    },
  });
}
