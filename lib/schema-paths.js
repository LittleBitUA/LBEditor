'use strict';
// Schema path traversal: reading values out of parsed data, collecting the
// writable slots that map back to them, structure fingerprinting, and the
// path helpers the schema tree UI uses for Shift+click ranges.
// Pure — lifted from src/16-stats.js so it can be unit-tested.

const isIndex = (part) => /^\d+$/.test(part);
const own = (obj, key) => Object.prototype.hasOwnProperty.call(obj, key);

// {container, key, path} of every string `pathStr` reaches, in document order.
// `*` walks a whole list, a number picks one element ("rows.*.text", "text.3").
// A list at the end of the path means all of its strings.
function collectWritableSlots(obj, pathStr) {
  const out = [];
  if (!obj || !pathStr) return out;
  const parts = pathStr.split('.');
  const step = (container, key, k, path) => {
    const val = container[key];
    if (val == null) return;
    if (k === parts.length) {
      if (typeof val === 'string') out.push({ container, key, path });
      else if (Array.isArray(val)) val.forEach((s, i) => { if (typeof s === 'string') out.push({ container: val, key: i, path: [...path, String(i)] }); });
    } else if (Array.isArray(val)) {
      if (parts[k] === '*') for (let i = 0; i < val.length; i++) step(val, i, k + 1, [...path, String(i)]);
      else if (isIndex(parts[k])) step(val, Number(parts[k]), k + 1, [...path, parts[k]]);
    } else if (typeof val === 'object') {
      const found = ownKey(val, parts, k);
      if (found) step(val, found.name, found.next, [...path, found.name]);
    }
  };
  step({ root: obj }, 'root', 0, []);
  return out;
}

// Keys may contain dots themselves ("menu.start"), so try joining the parts.
function ownKey(obj, parts, k) {
  let name = parts[k], next = k + 1;
  while (!own(obj, name) && next < parts.length) name += '.' + parts[next++];
  return own(obj, name) ? { name, next } : null;
}

const extractByPath = (obj, pathStr) => collectWritableSlots(obj, pathStr).map(s => s.container[s.key]);

// Which fields and list elements are ticked in the schema tree. A list ticked
// as a whole is stored as one path; unticking one element splits it into the
// rest, and ticking the last missing one joins them back.
function createSelection(sample, paths) {
  const KEY = '\0';
  const lists = new Map(); // prefix → list or null
  const chosen = new Set();
  let partial = null;

  function valueAt(tokens) {
    let val = sample;
    for (const t of tokens) {
      if (Array.isArray(val)) val = t === '*' ? val[0] : (val[t] ?? val[0]);
      else if (val && typeof val === 'object') val = val[t];
      else return undefined;
    }
    return val;
  }
  function listAt(tokens) {
    const key = tokens.join(KEY);
    if (!lists.has(key)) { const v = valueAt(tokens); lists.set(key, Array.isArray(v) ? v : null); }
    return lists.get(key);
  }
  function parse(path) {
    const parts = path.split('.'), out = [];
    let val = sample;
    for (let k = 0; k < parts.length;) {
      if (Array.isArray(val)) {
        if (parts[k] !== '*' && !isIndex(parts[k])) return null;
        val = parts[k] === '*' ? val[0] : (val[parts[k]] ?? val[0]);
        out.push(parts[k++]);
      } else if (val && typeof val === 'object') {
        const found = ownKey(val, parts, k);
        if (!found) return null;
        val = val[found.name];
        out.push(found.name);
        k = found.next;
      } else return null;
    }
    return out;
  }
  // The path itself and every wider one that includes it.
  function forms(tokens) {
    let all = [[]];
    tokens.forEach((t, i) => {
      const wide = isIndex(t) && listAt(tokens.slice(0, i));
      all = all.flatMap(f => (wide ? [[...f, t], [...f, '*']] : [[...f, t]]));
    });
    const last = tokens.length - 1;
    if (last > 0 && isIndex(tokens[last]) && listAt(tokens.slice(0, last))) all = all.map(f => (f[last] === '*' ? f.slice(0, last) : f));
    return all.map(f => f.join(KEY));
  }
  const covered = (tokens) => forms(tokens).some(f => chosen.has(f));
  const dropInside = (key) => { for (const q of [...chosen]) if (q !== key && /\d/.test(q) && forms(q.split(KEY)).includes(key)) chosen.delete(q); };

  function exclude(wide, tokens) {
    const w = wide.split(KEY);
    if (w.length < tokens.length) w.push('*');
    for (let k = 0; k < w.length; k++) {
      if (w[k] !== '*' || tokens[k] === '*') continue;
      const list = listAt(tokens.slice(0, k));
      for (let i = 0; i < list.length; i++) {
        if (String(i) === tokens[k]) continue;
        const rest = [...tokens.slice(0, k), String(i), ...w.slice(k + 1)];
        if (rest[rest.length - 1] === '*') rest.pop();
        chosen.add(rest.join(KEY));
      }
    }
  }
  function join(tokens) {
    for (let k = tokens.length - 1; k > 0; k--) {
      const list = isIndex(tokens[k]) && listAt(tokens.slice(0, k));
      if (!list || list.length < 2) continue;
      const other = (i) => [...tokens.slice(0, k), String(i), ...tokens.slice(k + 1)];
      if (!list.every((_, i) => chosen.has(other(i).join(KEY)))) continue;
      list.forEach((_, i) => chosen.delete(other(i).join(KEY)));
      tokens = k === tokens.length - 1 ? tokens.slice(0, k) : other('*');
      chosen.add(tokens.join(KEY));
      dropInside(tokens.join(KEY));
      k = Math.min(k, tokens.length);
    }
  }
  function set(path, on) {
    const tokens = parse(path);
    if (!tokens) return;
    const key = tokens.join(KEY);
    partial = null;
    if (on) {
      if (covered(tokens)) return;
      dropInside(key);
      chosen.add(key);
      join(tokens);
    } else {
      dropInside(key);
      for (const f of forms(tokens)) if (chosen.delete(f) && f !== key) exclude(f, tokens);
    }
  }
  function state(path) {
    const tokens = parse(path);
    if (!tokens) return 'none';
    if (covered(tokens)) return 'all';
    if (!partial) {
      partial = new Set();
      for (const q of chosen) if (/\d/.test(q)) for (const f of forms(q.split(KEY))) partial.add(f);
    }
    return partial.has(tokens.join(KEY)) ? 'some' : 'none';
  }
  // Document order: it decides the order of lines in the editor.
  function list() {
    const orders = new Map();
    const rank = (tokens, i) => {
      if (listAt(tokens.slice(0, i))) return tokens[i] === '*' ? -1 : Number(tokens[i]);
      const key = tokens.slice(0, i).join(KEY);
      if (!orders.has(key)) orders.set(key, new Map(Object.keys(valueAt(tokens.slice(0, i)) || {}).map((k, n) => [k, n])));
      return orders.get(key).get(tokens[i]) ?? 0;
    };
    const ranked = [...chosen].map(q => { const t = q.split(KEY); return { path: t.join('.'), rank: t.map((_, i) => rank(t, i)) }; });
    ranked.sort((a, b) => {
      for (let i = 0; i < Math.min(a.rank.length, b.rank.length); i++) if (a.rank[i] !== b.rank[i]) return a.rank[i] - b.rank[i];
      return a.rank.length - b.rank.length;
    });
    return ranked.map(r => r.path);
  }
  // True when something deeper than `path` is ticked (`elements` — only single list elements).
  function hasInside(path, elements) {
    const head = (parse(path) || []).join(KEY) + KEY;
    for (const q of chosen) if (q.startsWith(head) && (!elements || /^\d/.test(q.slice(head.length)))) return true;
    return false;
  }

  for (const p of paths || []) set(p, true);
  return { set, state, list, hasInside };
}

function valueType(val) {
  if (val === null || val === undefined) return 'null';
  if (typeof val === 'string') return 'string';
  if (typeof val === 'number') return 'number';
  if (typeof val === 'boolean') return 'boolean';
  if (Array.isArray(val)) {
    if (val.length === 0) return 'empty-array';
    if (typeof val[0] === 'string') return 'string-array';
    if (typeof val[0] === 'object' && val[0] !== null) return 'object-array';
    return 'array';
  }
  if (typeof val === 'object') return 'object';
  return 'unknown';
}

// Shape fingerprint used to auto-match a saved schema to a structurally
// identical file. Depth-capped so huge nested files stay cheap.
//
// DO NOT change the output format: signatures are persisted in
// settings.file_schemas[*].structureSig, so any change silently stops existing
// saved schemas from auto-matching their files.
function structureSignature(obj, depth) {
  if (depth === undefined) depth = 0;
  if (!obj || typeof obj !== 'object' || depth > 2) return '';
  const parts = [];
  for (const key of Object.keys(obj).sort()) {
    const val = obj[key];
    let type;
    if (val === null || val === undefined) type = 'null';
    else if (typeof val === 'string') type = 'string';
    else if (typeof val === 'number') type = 'number';
    else if (typeof val === 'boolean') type = 'boolean';
    else if (Array.isArray(val)) {
      if (val.length > 0 && typeof val[0] === 'string') type = 'string[]';
      else if (val.length > 0 && typeof val[0] === 'object' && val[0] !== null) {
        type = 'object[]:{' + structureSignature(val[0], depth + 1) + '}';
      } else type = 'array';
    } else if (typeof val === 'object') {
      type = 'object:{' + structureSignature(val, depth + 1) + '}';
    } else type = typeof val;
    parts.push(key + ':' + type);
  }
  return parts.join(',');
}

// Last real segment of a schema path — `rows.*.value` → `value`
function pathLeaf(path) {
  if (!path) return '';
  const parts = String(path).split('.');
  let i = parts.length - 1;
  while (i > 0 && parts[i] === '*') i--;
  return parts[i];
}

// Nesting level of a schema path, ignoring the `*` array markers
function pathDepth(path) {
  if (!path) return 0;
  return String(path).split('.').filter(p => p !== '*').length;
}

// Which checkboxes a Shift+click range should cover, given the visible paths
// in tree order plus the anchor/target positions. Same field name on both ends
// ⇒ the user is picking one field out of repeated records, so siblings in
// between are skipped; otherwise it's a plain contiguous run.
function shiftRangeIndexes(paths, anchorIdx, targetIdx) {
  const lo = Math.min(anchorIdx, targetIdx);
  const hi = Math.max(anchorIdx, targetIdx);
  const leaf = pathLeaf(paths[anchorIdx]);
  const depth = pathDepth(paths[anchorIdx]);
  const oneField = leaf === pathLeaf(paths[targetIdx]) && depth === pathDepth(paths[targetIdx]);
  const out = [];
  for (let i = lo; i <= hi; i++) {
    if (oneField && (pathLeaf(paths[i]) !== leaf || pathDepth(paths[i]) !== depth)) continue;
    out.push(i);
  }
  return out;
}

module.exports = {
  extractByPath, collectWritableSlots, createSelection, valueType, structureSignature,
  pathLeaf, pathDepth, shiftRangeIndexes,
};
