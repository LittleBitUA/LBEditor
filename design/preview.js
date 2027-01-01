'use strict';
// Знімок інтерфейсу з ui-dist/ у Chrome без Tauri, на вигаданих даних.
//   node build.js && node design/preview.js <тема> <сцена> <файл.png> [ширина висота]
// Сцени: welcome, editor, settings, themes, find, palette, menu, appmenu, terms, compare, stats, backups, table, columns, closed, nolist, schema, regex
const http = require('http'), fs = require('fs'), os = require('os'), path = require('path');
const { spawn } = require('child_process');

const [theme = 'graphite', scene = 'editor', out = 'preview.png', w = '1400', h = '850'] = process.argv.slice(2);
const DIST = path.join(__dirname, '../ui-dist');
const CHROME = process.env.CHROME || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';

// Звичайні написи з меню, а не репліки якоїсь справжньої гри
const LINES = [
  ['Press any key to continue.', 'Натисніть будь-яку клавішу.'], ['Save your progress before you quit?', 'Зберегти поступ перед виходом?'],
  ['Not enough space on the disk.', 'На диску бракує місця.'], ['Inventory is full.', 'Інвентар заповнено.'],
  ['Choose a difficulty level.', 'Виберіть рівень складності.'], ['Controller disconnected.', 'Контролер від’єднано.'],
];
const NAMES = ['menu_main', 'menu_pause', 'settings_audio', 'settings_video', 'controls', 'inventory', 'save_load', 'tutorial', 'errors', 'credits'];
const files = Array.from({ length: 48 }, (_, i) => {
  const lines = Array.from({ length: 14 }, (_, k) => LINES[(i * 5 + k * 7) % 6][i % 4 === 2 || (i % 4 === 1 && k > 6) ? 0 : 1]);
  if (i === 0) lines.splice(3, 0, 'Натисніть Start, щоб розпочяти гру.');
  return { path: `/ігри/приклад/${i}.txt`, rel: `${NAMES[i % 10]}_${String(i + 1).padStart(2, '0')}.txt`, spreadsheet: false, lines, encoding: 'utf-8' };
});
const ROWS = Array.from({ length: 400 }, (_, i) => { const [en, ua] = LINES[i % 6]; const long = i % 5 === 2; return [`ui_${String(i + 1).padStart(4, '0')}`, NAMES[i % 10], long ? en + ' Everything after the last checkpoint will be lost if you leave now.' : en, long ? ua + '\nЯкщо вийти зараз, усе після останньої контрольної точки буде втрачено.' : ua, i % 3 ? '' : 'перевірити довжину', String(i * 7)]; });
const q = v => (/[,"\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v);
files.push({ path: '/ігри/приклад/dialogs.csv', rel: 'dialogs.csv', spreadsheet: false, encoding: 'utf-8', delimiter: ',', lines: [['id', 'scene', 'English', 'Українська', 'Примітка', 'offset'], ...ROWS].map(r => r.map(q).join(',')) });
files.push({ path: '/ігри/приклад/menu.json', rel: 'menu.json', spreadsheet: false, encoding: 'utf-8', lines: JSON.stringify({ id: 12, view: false, textInLanguage: ['PLAY', 'JOUER', 'SPIELEN', 'GIOCA', 'JUGAR', 'GRAJ'], LanguageData: [{ lang: 'en', title: 'New game' }, { lang: 'uk', title: 'Нова гра' }, { lang: 'fr', title: 'Nouvelle partie' }] }, null, 2).split('\n') });
const progress = (pct, files, totalFiles) => ({ pct, files, totalFiles, unit: 'lines' });
const data = {
  'editor_settings.json': { theme, ui_version: 2, spellcheck_enabled: true, font_family: 'Menlo', font_size: 11 },
  'editor_sessions.json': {
    'txtdir:/ігри/приклад': { index: 0, timestamp: '2026-12-29T14:10:00', mode: 'other', progress: progress(64.5, 31, 48) },
    '/ігри/приклад-2/dialogs.json': { index: 4, timestamp: '2026-12-28T20:00:00', mode: 'ishin', progress: progress(100, 1204, 1204) },
    '/ігри/приклад-3/menu.json': { index: 0, timestamp: '2026-12-20T11:00:00', mode: 'jojo', progress: progress(12, 0, 1) },
  },
};
const GLOSS = { Start: 'Старт', Inventory: 'Інвентар', Controller: 'Контролер' };
const ranges = (text, re) => [...text.matchAll(re)].map(m => ({ start: m.index, end: m.index + m[0].length, text: m[0] }));
const invoke = {
  load_dir: () => files, exists_batch: a => Object.fromEntries(a.paths.map(p => [p, true])),
  highlight: a => ({ glossRanges: ranges(a.text, /Start|Inventory|Controller/g), spellRanges: ranges(a.text, /розпочяти/g) }),
  menu_spec: () => ['Файл', 'Редагування', 'Словник', 'Закладки', 'Налаштування', 'Перенесення', 'Довідка'].map(title => ({ title, items: [
    { label: 'Відкрити...', keys: 'Ctrl+O', id: 'open-file' }, { label: 'Відкрити недавнє', items: [{ label: 'приклад', id: 'recent:a' }, null, { label: 'Очистити список', id: 'clear-recent' }] },
    null, { label: 'Зберегти', keys: 'Ctrl+S', id: 'save-file' }, { label: 'Зберегти як...', keys: 'Ctrl+Shift+S', id: 'save-file-as' }, null, { label: 'Вийти', keys: 'Ctrl+Q', id: 'quit' }] })),
  analyze_translation: () => ({ pairs: 8412, terms: [
    ['Inventory', 'Інвентар', 214, 214, [], 'Inventory is full.', 'Інвентар заповнено.'], ['Controller', 'Контролер', 96, 93, [], 'Controller disconnected.', 'Контролер від’єднано.'],
    ['checkpoint', 'контрольна точка', 41, 38, [['чекпойнт', 3]], 'Return to the last checkpoint?', 'Повернутися до останньої контрольної точки?'],
    ['difficulty', 'складність', 37, 37, [], 'Choose a difficulty level.', 'Виберіть рівень складності.'],
    ['quest', 'завдання', 24, 17, [['квест', 5], ['місія', 2]], 'Quest completed.', 'Завдання виконано.'], ['save', 'збереження', 88, 86, [], 'Delete this save?', 'Видалити це збереження?'],
    ['volume', 'гучність', 12, 12, [], 'Music volume', 'Гучність музики'], ['skill', 'навичка', 9, 6, [['уміння', 3]], 'New skill unlocked.', 'Відкрито нову навичку.'],
  ].map(([source, target, count, hits, v, en, ua], i) => ({ source, target, name: i < 2, count, hits, sure: hits / count > 0.8, variants: v.map(([text, count]) => ({ text, count })), example: [en, ua] })) }),
  nav_hints: () => [], calc_stats: () => ({ totalEntries: 48, totalLines: 672, totalWords: 3120, totalChars: 18240, neutralLines: 12, uaLines: 426, uaWords: 1980, uaChars: 11800, uaPct: 64.5, enLines: 234, enWords: 1140, enChars: 6440, enPct: 35.5 }),
  diff_lines: a => a.a.map((l, i) => { const same = l === a.b[i]; const s = t => ({ num: i + 1, html: t || '', type: same ? 'equal' : 'changed' }); return { left: s(l), right: s(a.b[i]) }; }),
};
const bridge = r => {
  const name = path.basename(r.path);
  if (r.op === 'env') return { dataDir: '/data', args: [], cwd: '/', windows: false, customFrame: true, isPackaged: false, isPortable: false, version: '2.0.3' };
  if (r.op === 'exists') return name in data;
  if (r.op === 'read') return JSON.stringify(data[name] || {});
  if (r.op === 'stat') return { isDir: true, size: 1, mtimeMs: 0 };
  return null;
};
const MOCK = `<script>
const _open = XMLHttpRequest.prototype.open; XMLHttpRequest.prototype.open = function (m, u, a) { return _open.call(this, m, '/fs', a); };
window.__TAURI__ = { event: { listen: async () => {} }, core: { invoke: (c, args) => fetch('/invoke/' + encodeURIComponent(c), { method: 'POST', body: JSON.stringify(args || {}) }).then(r => r.json()) } };
</script>`;
const SCENES = {
  welcome: '', editor: '', settings: 'showSettingsModal();', find: "showFindDialog('replace');", palette: 'showCmdPalette();', terms: 'showTermsModal(); await runTermsAnalysis();', appmenu: "await openAppMenu(0); appMenu.panels[0].querySelectorAll('.ctx-item')[1].dispatchEvent(new MouseEvent('mouseenter'));", menu: "document.querySelectorAll('.entry-item')[3].dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, clientX: 380, clientY: 180 }));", themes: "showSettingsModal(); document.querySelector('[data-tab=themes]').click();", table: "selectEntryByIndex(48); state.settings.table_row_lines = 1; showSpreadsheetView(state.entries[48]); _ssSelect(3, 3); document.querySelector('.ss-scroll').scrollTop = 300;", columns: "selectEntryByIndex(48); setTableView(state.entries[48], { hidden: [1, 5] }); state.settings.table_row_lines = 3; loadEditor(); _ssSelect(3, 3); showSchemaModal();", schema: "selectEntryByIndex(49); showSchemaModal(); document.querySelector('[data-path=\"textInLanguage.0\"]').click(); document.querySelector('[data-path=\"textInLanguage.5\"]').click();", regex: "selectEntryByIndex(49); showSchemaModal(); document.getElementById('schema-custom-add').click(); const rx = document.getElementById('schema-custom-regex'); rx.value = '\"lang\": \"uk\",\\\\n\\\\s*\"title\": \"(.*)\"'; rx.dispatchEvent(new Event('input'));",
  closed: 'selectEntryByIndex(48); for (const t of [..._openTabs]) await closeEntryTab(t);', nolist: 'selectEntryByIndex(48); toggleEntryList();',
  compare: 'showCompareModal(0, 1);', stats: 'showStatsModal();',
  backups: "listBackups = () => [0, 1, 2].map(i => ({ path: '', date: new Date(2026, 11, 31 - i, 14 - i, 5 + i * 17, 20) })); showBackupsModal();",
};
const RUN = `<script>
(async () => {
  while (!_monacoReady || !state.spellCheckReady) await new Promise(r => setTimeout(r, 30));
  if (${JSON.stringify(scene)} !== 'welcome') {
    await loadTxtDirectory('/ігри/приклад');
    state.entries.forEach((e, i) => { if (i % 4 === 0) state.entryTags[getEntryTagKey(e)] = { tag: 'translated' }; if (i % 7 === 3) state.entryTags[getEntryTagKey(e)] = { tag: 'edited' }; });
    state.entries[2].applyChanges(['Привіт']);
    openEntryTab(3, true); openEntryTab(5, true); selectEntryByIndex(0); refreshList(); updateProgress();
    await new Promise(r => setTimeout(r, 300)); ${SCENES[scene]}
  }
  await new Promise(r => setTimeout(r, 900)); fetch('/ready');
})().catch(e => fetch('/ready?' + encodeURIComponent(e.stack)));
</script>`;

let ready;
const done = new Promise(r => { ready = r; });
const TYPES = { '.js': 'text/javascript', '.css': 'text/css', '.html': 'text/html', '.ttf': 'font/ttf', '.svg': 'image/svg+xml', '.webp': 'image/webp' };
const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://x');
  let body = ''; for await (const c of req) body += c;
  const json = v => { res.setHeader('content-type', 'application/json; charset=utf-8'); res.end(JSON.stringify(v ?? null)); };
  if (url.pathname === '/ready') { json(1); return ready(decodeURIComponent(url.search)); }
  if (url.pathname === '/fs') return json(bridge(JSON.parse(body)));
  if (url.pathname.startsWith('/invoke/')) return json((invoke[decodeURIComponent(url.pathname.slice(8))] || (() => null))(JSON.parse(body)));
  const file = path.join(DIST, url.pathname === '/' ? 'index.html' : path.normalize(url.pathname));
  if (!fs.existsSync(file)) { res.statusCode = 404; return res.end(); }
  res.setHeader('content-type', (TYPES[path.extname(file)] || 'application/octet-stream') + '; charset=utf-8');
  if (url.pathname !== '/') return res.end(fs.readFileSync(file));
  res.end(fs.readFileSync(file, 'utf-8').replace('<script src="lib.js">', MOCK + '<script src="lib.js">').replace('</body>', RUN + '</body>'));
});

server.listen(0, '127.0.0.1', async () => {
  const profile = fs.mkdtempSync(path.join(os.tmpdir(), 'lb-shot-'));
  const chrome = spawn(CHROME, ['--headless=new', '--remote-debugging-port=0', `--user-data-dir=${profile}`, `--window-size=${w},${h}`, '--hide-scrollbars=false', '--force-device-scale-factor=1', 'about:blank'], { stdio: ['ignore', 'ignore', 'pipe'] });
  const ws = await new Promise(r => { let s = ''; chrome.stderr.on('data', d => { s += d; const m = /ws:\/\/\S+/.exec(s); if (m) r(m[0]); }); });
  const targets = await (await fetch(`http://${new URL(ws).host}/json`)).json();
  const sock = new WebSocket(targets.find(t => t.type === 'page').webSocketDebuggerUrl);
  await new Promise(r => { sock.onopen = r; });
  let id = 0; const wait = new Map();
  sock.onmessage = e => { const m = JSON.parse(e.data); if (m.id) wait.get(m.id)(m.result); else if (m.method === 'Runtime.exceptionThrown') console.log('✖', m.params.exceptionDetails.exception?.description || m.params.exceptionDetails.text); };
  const cdp = (method, params) => new Promise(r => { wait.set(++id, r); sock.send(JSON.stringify({ id, method, params })); });
  await cdp('Runtime.enable'); await cdp('Emulation.setDeviceMetricsOverride', { width: +w, height: +h, deviceScaleFactor: 1, mobile: false });
  await cdp('Page.navigate', { url: `http://127.0.0.1:${server.address().port}/` });
  const err = await Promise.race([done, new Promise(r => setTimeout(() => r('час вийшов'), 15000))]);
  if (err) { console.log('✖', err); process.exitCode = 1; }
  fs.writeFileSync(out, Buffer.from((await cdp('Page.captureScreenshot', { format: 'png' })).data, 'base64'));
  chrome.on('exit', () => { fs.rmSync(profile, { recursive: true, force: true }); process.exit(); });
  chrome.kill();
});
