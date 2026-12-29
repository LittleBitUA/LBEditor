'use strict';
// Звірка Rust-ядра (src-tauri) з JS-воркерами з версії 1.x на однакових даних.
// Потрібен зібраний приклад: cargo build --release --example parity --manifest-path src-tauri/Cargo.toml
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { execFileSync } = require('child_process');

const ROOT = path.join(__dirname, '..');
const BIN = ['', '.exe'].map(e => path.join(ROOT, 'src-tauri/target/release/examples/parity' + e)).find(fs.existsSync);
const opts = { skip: BIN ? false : 'приклад parity не зібрано' };

const rust = (reqs) => JSON.parse(execFileSync(BIN, { input: JSON.stringify(reqs), maxBuffer: 1 << 30, stdio: ['pipe', 'pipe', 'inherit'] }));
const load = (file, names) => new Function('require', fs.readFileSync(path.join(ROOT, file), 'utf-8')
  .split("process.on('message'")[0].replace("'use strict';", '') + `;return {${names}}`)(require);
const analysis = load('test/reference/analysis-worker.js', 'calcExtendedStats,scanFreqWords,precomputeNav');
const compute = load('test/reference/compute-worker.js', 'buildSideBySideDiff,migrateTexts,detectEncoding,decodeBuffer,detectCsvDelimiter,parseCsvFull,rowsToLines');

let seed = 7;
const rnd = (n) => { seed = (seed * 1103515245 + 12345) & 0x7fffffff; return Math.floor(seed / 0x80000000 * n); };
const pick = (a) => a[rnd(a.length)];
const WORDS = ['Kiryu', 'tojo', 'Tojo Clan', 'слово', "м'яч", 'Їжак', '🦔', '<b>', '&', '123', '...', "don't", 'A', '\t', '\u00a0', 'the', 'fight', ' '];
const line = () => Array.from({ length: rnd(9) }, () => pick(WORDS)).join(pick([' ', ' ', '  ']));
const linesOf = (n) => Array.from({ length: n }, line);
const glossary = JSON.parse(fs.readFileSync(path.join(ROOT, 'editor_glossary.json'), 'utf-8'));
const latinKeys = Object.keys(glossary).filter(k => /^[\w][\w '-]*[\w]$/.test(k));

test('статистика збігається', opts, () => {
  const entries = Array.from({ length: 500 }, () => ({ text: linesOf(rnd(6)) }));
  const [got] = rust([{ type: 'stats', entries: entries.map(e => e.text) }]);
  assert.deepStrictEqual(got, analysis.calcExtendedStats(entries));
});

test('часті слова збігаються', opts, () => {
  const entries = Array.from({ length: 400 }, () => ({ text: linesOf(4) }));
  const cases = [[true, true], [true, false], [false, true], [false, false]];
  const got = rust(cases.map(([c, whole]) => ({ type: 'freq', texts: entries.map(e => e.text.join('\n')), keys: ['Kiryu'], case: c, whole })));
  cases.forEach(([c, whole], i) => assert.deepStrictEqual(got[i], analysis.scanFreqWords(entries, ['Kiryu'], 2, c, whole)));
});

test('порівняння збігається', opts, () => {
  const pairs = Array.from({ length: 300 }, () => {
    const a = linesOf(rnd(14));
    const b = a.flatMap(l => rnd(5) === 0 ? [] : rnd(4) === 0 ? [l + line()] : rnd(6) === 0 ? [l, line()] : [l]);
    return [a, b];
  });
  const got = rust(pairs.map(([a, b]) => ({ type: 'diff', a, b })));
  pairs.forEach(([a, b], i) => assert.deepStrictEqual(got[i], compute.buildSideBySideDiff(a, b)));
});

test('міграція збігається', opts, () => {
  const [old, next, ua] = [linesOf(300), linesOf(300), linesOf(280)];
  next.push(...old.slice(50, 200));
  assert.deepStrictEqual(rust([{ type: 'migrate', old, new: next, ua }])[0], compute.migrateTexts(old, next, ua));
});

test('CSV збігається', opts, () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lb-parity-'));
  try {
    const files = Array.from({ length: 60 }, (_, i) => {
      const d = pick([',', ';', '\t', '|']);
      const field = () => pick(['a', 'слово', '"x""y"', '"a\nb"', `"q${d}z"`, '', '7', 'b"c', '""']);
      const cols = 2 + rnd(3);
      const body = Array.from({ length: 1 + rnd(8) }, () => Array.from({ length: cols }, field).join(d)).join(pick(['\n', '\r\n'])) + pick(['', '\n']);
      const file = path.join(dir, `${i}.csv`);
      fs.writeFileSync(file, pick([Buffer.from(body), Buffer.from('\ufeff' + body), Buffer.from('\ufeff' + body, 'utf16le')]));
      return file;
    });
    const got = rust(files.map(p => ({ type: 'csv', path: p })));
    files.forEach((p, i) => {
      const buf = fs.readFileSync(p);
      const enc = compute.detectEncoding(buf);
      const text = compute.decodeBuffer(buf, enc).replace(/\r\n/g, '\n').replace(/\r/g, '\n');
      const delimiter = compute.detectCsvDelimiter(text);
      assert.deepStrictEqual(got[i], { lines: compute.rowsToLines(compute.parseCsvFull(text, delimiter), delimiter), encoding: enc.encoding, delimiter });
    });
  } finally { fs.rmSync(dir, { recursive: true }); }
});

test('підказки глосарію збігаються для латинських термінів', opts, () => {
  const entries = Array.from({ length: 1500 }, (_, index) => ({ index, text: Array.from({ length: 12 }, () => pick([pick(latinKeys), 'the', 'and,', 'fight.'])).join(' ') }));
  assert.deepStrictEqual(rust([{ type: 'nav', entries, keys: latinKeys }])[0], analysis.precomputeNav(entries, latinKeys));
});

test('підсвітка глосарію збігається', opts, () => {
  const keys = Object.keys(glossary);
  const sorted = [...keys].sort((a, b) => b.length - a.length).map(t => t.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'));
  const re = new RegExp('(?<![\\p{L}\\p{N}])(?:' + sorted.join('|') + ')(?![\\p{L}\\p{N}])', 'giu');
  const texts = Array.from({ length: 400 }, () => Array.from({ length: 15 }, () => pick([pick(keys), '🦔', 'слово,', 'the', '«'])).join(pick([' ', '\n'])));
  const [got] = rust([{ type: 'highlight', texts, keys, values: [] }]);
  texts.forEach((t, i) => assert.deepStrictEqual(got[i].glossRanges,
    [...t.matchAll(re)].map(m => ({ start: m.index, end: m.index + m[0].length, text: m[0] }))));
});
