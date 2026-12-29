'use strict';
// Межі значень у тексті XML за тими самими шляхами, які бачить схема (_xmlNodeToObj):
// тег → поле, повторені теги → список, атрибут → "@ім'я", текст елемента з атрибутами → "#text".

const TOKEN = /<!--[\s\S]*?-->|<!\[CDATA\[[\s\S]*?\]\]>|<\?[\s\S]*?\?>|<!(?:[^<>[]|\[[\s\S]*?\])*>|<\/[^>]+>|<(?:[^<>"']|"[^"]*"|'[^']*')+>/g;
const NAMED = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'" };

const decode = (s) => s.replace(/&(?:#x([\da-f]+)|#(\d+)|(\w+));/gi, (all, hex, dec, name) => (
  hex ? String.fromCodePoint(parseInt(hex, 16)) : dec ? String.fromCodePoint(+dec) : NAMED[name] ?? all));

/** Map: шлях (частини через \0) → { start, end, value, attr }. */
function scan(text) {
  const root = { name: '', kids: [], attrs: [] };
  const stack = [root];
  for (const m of text.matchAll(TOKEN)) {
    const tag = m[0], top = stack[stack.length - 1];
    if (tag.startsWith('<!') || tag.startsWith('<?')) { top.mixed = true; continue; }
    if (tag[1] === '/') { top.close = m.index; if (stack.length > 1) stack.pop(); continue; }
    const node = { name: /^<([^\s/>]+)/.exec(tag)[1], kids: [], attrs: [], open: m.index + tag.length };
    for (const a of tag.matchAll(/([^\s=<>"'/]+)\s*=\s*("[^"]*"|'[^']*')/g)) {
      const start = m.index + a.index + a[0].length - a[2].length + 1;
      node.attrs.push({ name: a[1], start, end: start + a[2].length - 2 });
    }
    top.kids.push(node);
    if (tag.endsWith('/>')) node.close = node.open; else stack.push(node);
  }
  const out = new Map();
  const put = (path, start, end, attr) => out.set(path.join('\0'), { start, end, value: decode(text.slice(start, end)), attr });
  const visit = (node, path) => {
    for (const a of node.attrs) put([...path, '@' + a.name], a.start, a.end, true);
    if (node.kids.length === 0) {
      if (node.mixed || node.close === undefined) return;
      const raw = text.slice(node.open, node.close), body = raw.trim();
      const start = node.open + raw.length - raw.trimStart().length;
      put(node.attrs.length ? [...path, '#text'] : path, start, start + body.length, false);
      return;
    }
    const total = new Map(), seen = new Map();
    for (const k of node.kids) total.set(k.name, (total.get(k.name) || 0) + 1);
    for (const k of node.kids) {
      const i = seen.get(k.name) || 0;
      seen.set(k.name, i + 1);
      visit(k, total.get(k.name) > 1 ? [...path, k.name, String(i)] : [...path, k.name]);
    }
  };
  if (root.kids[0]) visit(root.kids[0], []);
  return out;
}

module.exports = { scan };
