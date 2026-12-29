'use strict';
// Мінімальна заміна модуля path з Node: ті самі правила для Windows і POSIX.

function create(windows, cwd) {
  const sep = windows ? '\\' : '/';
  const isSep = (c) => c === '/' || (windows && c === '\\');

  // Корінь: "/", "C:\", "C:" або "\\server\share\"
  function rootOf(p) {
    if (!windows) return p.startsWith('/') ? '/' : '';
    const m = /^(?:[\\/]{2}[^\\/]+[\\/]+[^\\/]+[\\/]?|[A-Za-z]:[\\/]?|[\\/])/.exec(p);
    return m ? m[0] : '';
  }
  const isAbsolute = (p) => { const r = rootOf(p); return r !== '' && !/^[A-Za-z]:$/.test(r); };

  function normalize(p) {
    let root = rootOf(p);
    const abs = isAbsolute(p);
    const out = [];
    for (const part of p.slice(root.length).split(windows ? /[\\/]+/ : /\/+/)) {
      if (!part || part === '.') continue;
      if (part === '..') {
        if (out.length && out[out.length - 1] !== '..') out.pop();
        else if (!abs) out.push('..');
      } else out.push(part);
    }
    if (windows) {
      root = root.replace(/\//g, '\\');
      if (root.startsWith('\\\\') && !root.endsWith('\\')) root += '\\';
    }
    return { root, parts: out };
  }
  const join2 = ({ root, parts }) => root + parts.join(sep);

  function resolve(p) {
    return join2(normalize(isAbsolute(p) ? p : cwd + sep + p));
  }

  function basename(p, ext) {
    let end = p.length;
    const start0 = rootOf(p).length;
    while (end > start0 && isSep(p[end - 1])) end--;
    let start = end;
    while (start > start0 && !isSep(p[start - 1])) start--;
    const base = p.slice(start, end);
    return ext && base !== ext && base.endsWith(ext) ? base.slice(0, -ext.length) : base;
  }

  function dirname(p) {
    const root = rootOf(p);
    let end = p.length;
    while (end > root.length && isSep(p[end - 1])) end--;
    while (end > root.length && !isSep(p[end - 1])) end--;
    while (end > root.length && isSep(p[end - 1])) end--;
    return p.slice(0, end) || '.';
  }

  function extname(p) {
    const base = basename(p);
    const dot = base.lastIndexOf('.');
    return dot <= 0 || base === '..' ? '' : base.slice(dot);
  }

  const join = (...parts) => join2(normalize(parts.filter(Boolean).join(sep))) || '.';

  return { sep, basename, dirname, extname, join, resolve, isAbsolute };
}

module.exports = { create };
