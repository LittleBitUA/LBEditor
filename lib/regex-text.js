'use strict';
// Витяг тексту регулярним виразом і запис правок назад.
// Два режими: по одному збігу в рядку або всі збіги в суцільному тексті, коли вираз переходить через переноси.

const CLASS_OR_ESCAPE = /\[(?:\\.|[^\]\\])*\]|\\r\\n|\\n|\\./g;

/** Чи згадує вираз перенос рядка (заперечення на кшталт [^\n] не рахується). */
function spansLines(pattern) {
  return (String(pattern).match(CLASS_OR_ESCAPE) || []).some(t => t === '\\n' || t === '\\r\\n' || /^\[(?!\^).*\\n/.test(t));
}

/** Текст у редакторі завжди з \n, тож \r\n у виразі має збігатися і з ним. */
const normalize = (pattern) => String(pattern).replace(CLASS_OR_ESCAPE, t => (t === '\\r\\n' ? '\\r?\\n' : t));

const isMultiline = (rule) => rule.multiline ?? spansLines(rule.regex);

function lineStarts(text) {
  const starts = [0];
  for (let i = text.indexOf('\n'); i >= 0; i = text.indexOf('\n', i + 1)) starts.push(i + 1);
  return starts;
}

/** Збіги rule = { regex, multiline? }: [{ line, start, end, match }], зміщення — від початку тексту. */
function findMatches(text, rule, flags = '') {
  if (isMultiline(rule)) {
    const starts = lineStarts(text);
    let line = 0;
    return Array.from(text.matchAll(new RegExp(normalize(rule.regex), 'gmd' + flags)), match => {
      while (line + 1 < starts.length && starts[line + 1] <= match.index) line++;
      return { line, base: 0, start: match.index, end: match.index + match[0].length, match };
    });
  }
  const re = new RegExp(rule.regex, 'd' + flags);
  const out = [];
  let base = 0;
  text.split('\n').forEach((str, line) => {
    const match = re.exec(str);
    if (match) out.push({ line, base, start: base + match.index, end: base + match.index + match[0].length, match });
    base += str.length + 1;
  });
  return out;
}

/** Межі групи в тексті або null, якщо група не спрацювала. */
function groupRange(found, group) {
  const at = found.match.indices[group];
  return at ? { start: found.base + at[0], end: found.base + at[1] } : null;
}

const groupRanges = (text, rule) => findMatches(text, rule).map(m => groupRange(m, rule.group || 1)).filter(Boolean);

/** Рядки для редактора або null, якщо збігів немає. */
function extract(text, rule) {
  const ranges = groupRanges(text, rule);
  return ranges.length ? ranges.flatMap(r => text.slice(r.start, r.end).split('\n')) : null;
}

function splice(text, edits) {
  let out = '', cursor = 0;
  for (const e of edits) {
    if (e.start < cursor) return null;
    out += text.slice(cursor, e.start) + e.value;
    cursor = e.end;
  }
  return out + text.slice(cursor);
}

/** Спільні рядки двох списків: пари [i, j] найдовшої спільної підпослідовності або null, якщо списки завеликі. */
function commonLines(a, b) {
  let head = 0;
  while (head < a.length && head < b.length && a[head] === b[head]) head++;
  let tail = 0;
  while (tail < a.length - head && tail < b.length - head && a[a.length - 1 - tail] === b[b.length - 1 - tail]) tail++;
  const n = a.length - head - tail, m = b.length - head - tail;
  if (n * m > 4e6) return null;
  const w = m + 1, len = new Uint32Array((n + 1) * w);
  for (let i = n - 1; i >= 0; i--) for (let j = m - 1; j >= 0; j--) {
    len[i * w + j] = a[head + i] === b[head + j] ? len[(i + 1) * w + j + 1] + 1 : Math.max(len[(i + 1) * w + j], len[i * w + j + 1]);
  }
  const pairs = Array.from({ length: head }, (_, i) => [i, i]);
  for (let i = 0, j = 0; i < n && j < m;) {
    if (a[head + i] === b[head + j]) pairs.push([head + i++, head + j++]);
    else if (len[(i + 1) * w + j] >= len[i * w + j + 1]) i++;
    else j++;
  }
  for (let k = tail; k > 0; k--) pairs.push([a.length - k, b.length - k]);
  return pairs;
}

/** Розкладає рядки редактора по значеннях. null — рядки додано так, що не ясно, до якого значення вони належать. */
function fitEdited(values, edited, resizable) {
  const blocks = values.map(v => v.split('\n'));
  const orig = blocks.flat();
  if (orig.length === edited.length) {
    let at = 0;
    return blocks.map(b => edited.slice(at, at += b.length).join('\n'));
  }
  if (!resizable) return null;
  const owner = blocks.flatMap((b, i) => b.map(() => i));
  const pairs = commonLines(orig, edited);
  if (!pairs) return null;
  const out = blocks.map(() => []);
  let i = 0, j = 0;
  for (const [pi, pj] of [...pairs, [orig.length, edited.length]]) {
    if (pi - i === pj - j) for (; i < pi; i++, j++) out[owner[i]].push(edited[j]);
    else {
      const to = i === pi ? owner[Math.max(0, i - 1)] : owner[i];
      if (i < pi && owner[pi - 1] !== to) return null;
      out[to].push(...edited.slice(j, pj));
    }
    if (pi < orig.length) out[owner[pi]].push(edited[pj]);
    i = pi + 1; j = pj + 1;
  }
  return out.map(b => b.join('\n'));
}

/** Новий текст файлу або null, якщо правки не можна вписати однозначно. */
function apply(text, rule, edited) {
  const ranges = groupRanges(text, rule);
  if (ranges.length === 0) return edited.join('\n'); // без збігів у редакторі був увесь файл
  const values = fitEdited(ranges.map(r => text.slice(r.start, r.end)), edited, isMultiline(rule));
  return values && splice(text, ranges.map((r, i) => ({ ...r, value: values[i] })));
}

module.exports = { spansLines, isMultiline, findMatches, groupRange, lineStarts, extract, apply, fitEdited, splice };
