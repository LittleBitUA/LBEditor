  { label: 'Довідка перекладача', action: () => showRefModal(), cat: 'Довідка' },
  { label: 'Проаналізувати переклад...', shortcut: '', action: () => showTermsModal(), cat: 'Словник' },
  { label: 'Часті слова...', shortcut: 'Ctrl+Shift+A', action: () => showFreqModal(), cat: 'Словник' },
  { label: 'Поставити або зняти закладку', shortcut: 'F2', action: () => toggleEntryBookmark(), cat: 'Закладки' },
  { label: 'Наступна закладка', shortcut: 'Ctrl+F2', action: () => goToNextBookmark(), cat: 'Закладки' },
  { label: 'Попередня закладка', shortcut: 'Ctrl+Shift+F2', action: () => goToPrevBookmark(), cat: 'Закладки' },
  { label: 'Панель закладок', shortcut: 'Ctrl+B', action: () => showBookmarksPanel(), cat: 'Закладки' },
  { label: 'Історія змін запису', shortcut: 'Ctrl+Shift+H', action: () => showHistoryPanel(), cat: 'Редагування' },
  { label: 'Синхронізація прогресу', shortcut: 'Ctrl+Shift+P', action: () => showProgressModal(), cat: 'Редагування' },
  { label: 'Попередній запис', shortcut: 'Ctrl+↑', action: () => goPrev(), cat: 'Навігація' },
  { label: 'Наступний запис', shortcut: 'Ctrl+↓', action: () => goNext(), cat: 'Навігація' },
  { label: 'Закрити вкладку', shortcut: 'Ctrl+W', action: () => closeEntryTab(state.currentIndex), cat: 'Вкладки' },
  { label: 'Перенести переклад: файл', action: () => showMigrateModal('file'), cat: 'Перенесення' },
  { label: 'Перенести переклад: тека', action: () => showMigrateModal('dir'), cat: 'Перенесення' },
  { label: 'Показати всі символи', action: () => toggleWhitespace(), cat: 'Редагування' },
  { label: 'Відкрити або закрити бічну панель', action: () => toggleSidePanel(), cat: 'Вигляд' },
  { label: 'Показати або сховати список файлів', action: () => toggleEntryList(), cat: 'Вигляд' },
  { label: 'Вигляд: список ліворуч', action: () => setLayout('list-left'), cat: 'Вигляд' },
  { label: 'Вигляд: список праворуч', action: () => setLayout('list-right'), cat: 'Вигляд' },
  { label: 'Вигляд: список зверху', action: () => setLayout('list-top'), cat: 'Вигляд' },
  { label: 'Вигляд: тільки редактор', action: () => setLayout('editor-only'), cat: 'Вигляд' },
  { label: 'Налаштування', shortcut: 'Ctrl+,', action: () => showSettingsModal(), cat: 'Налаштування' },
];

let _cmdActiveIdx = 0;
let _cmdFilteredItems = [];

function showCmdPalette() {
  const overlay = document.getElementById('cmd-palette-overlay');
  const input = document.getElementById('cmd-input');
  overlay.classList.remove('hidden');
  input.value = '';
  _cmdActiveIdx = 0;
  filterCmdResults('');
  setTimeout(() => input.focus(), 30);
}

function hideCmdPalette() {
  document.getElementById('cmd-palette-overlay').classList.add('hidden');
}

function filterCmdResults(query) {
  const container = document.getElementById('cmd-results');
  container.innerHTML = '';
  _cmdFilteredItems = [];

  if (query.startsWith('#')) {
    // Go to entry by number (user types 1-based, entry.index is 0-based)
    const num = parseInt(query.slice(1), 10);
    if (!isNaN(num) && num >= 1) {
      const idx = num - 1;
      const entry = state.entries[idx];
      if (entry) {
        _cmdFilteredItems = [{ label: 'Перейти до [' + num + '] ' + entry.file, action: () => selectEntryByIndex(idx) }];
      }
    }
  } else if (query.startsWith('@')) {
    // Glossary search
    const term = query.slice(1).toLowerCase();
    if (term.length > 0) {
      const matches = Object.entries(state.glossary).filter(([k]) => k.toLowerCase().includes(term)).slice(0, 15);
      _cmdFilteredItems = matches.map(([orig, trans]) => ({
        label: orig + ' \u2192 ' + trans, cat: 'Словник',
        action: () => { /* just show */ },
      }));
    }
  } else if (query.startsWith('>')) {
    // Search entries by text
    const text = query.slice(1).toLowerCase();
    if (text.length > 1) {
      const matches = state.entries.filter(e => e.getSearchIndex().includes(text)).slice(0, 20);
      _cmdFilteredItems = matches.map(e => ({
        label: '[' + (e.index + 1) + '] ' + e.file,
        action: () => selectEntryByIndex(e.index),
      }));
    }
  } else {
    // Command search
    const q = query.toLowerCase();
    _cmdFilteredItems = CMD_COMMANDS.filter(c => c.label.toLowerCase().includes(q));
  }

  _cmdActiveIdx = 0;
  for (let i = 0; i < _cmdFilteredItems.length; i++) {
    const item = _cmdFilteredItems[i];
    const el = document.createElement('div');
    el.className = 'cmd-item' + (i === 0 ? ' cmd-active' : '');
    if (item.cat) {
      const catEl = document.createElement('span');
      catEl.className = 'cmd-item-category';
      catEl.textContent = item.cat;
      el.appendChild(catEl);
    }
    const labelEl = document.createElement('span');
    labelEl.className = 'cmd-item-label';
    labelEl.textContent = item.label;
    el.appendChild(labelEl);
    if (item.shortcut) {
      const scEl = document.createElement('span');
      scEl.className = 'cmd-item-shortcut';
      scEl.textContent = item.shortcut;
      el.appendChild(scEl);
    }
    el.addEventListener('click', () => executeCmdItem(i));
    el.addEventListener('mouseenter', () => setCmdActive(i));
    container.appendChild(el);
  }
}

function setCmdActive(idx) {
  const items = document.querySelectorAll('#cmd-results .cmd-item');
  items.forEach((el, i) => el.classList.toggle('cmd-active', i === idx));
  _cmdActiveIdx = idx;
}

function executeCmdItem(idx) {
  const item = _cmdFilteredItems[idx];
  if (!item) return;
  hideCmdPalette();
  try { item.action(); } catch (_) {}
}

function setupCmdPalette() {
  const overlay = document.getElementById('cmd-palette-overlay');
  const input = document.getElementById('cmd-input');

  overlay.addEventListener('click', (e) => {
    if (e.target === overlay) hideCmdPalette();
  });

  input.addEventListener('input', () => filterCmdResults(input.value));
  input.addEventListener('keydown', (e) => {
    e.stopPropagation();
    if (e.key === 'Escape') { hideCmdPalette(); return; }
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      if (_cmdFilteredItems.length > 0) setCmdActive((_cmdActiveIdx + 1) % _cmdFilteredItems.length);
      const active = document.querySelector('#cmd-results .cmd-active');
      if (active) active.scrollIntoView({ block: 'nearest' });
      return;
    }
    if (e.key === 'ArrowUp') {
      e.preventDefault();
      if (_cmdFilteredItems.length > 0) setCmdActive((_cmdActiveIdx - 1 + _cmdFilteredItems.length) % _cmdFilteredItems.length);
      const active = document.querySelector('#cmd-results .cmd-active');
      if (active) active.scrollIntoView({ block: 'nearest' });
      return;
    }
    if (e.key === 'Enter') {
      e.preventDefault();
      if (_cmdFilteredItems.length > 0) executeCmdItem(_cmdActiveIdx);
      return;
    }
  });
}

// Read tag data — handles both old string format and new {tag, note} format
function getEntryTagData(entryOrKey) {
  const key = typeof entryOrKey === 'string' ? entryOrKey : getEntryTagKey(entryOrKey);
  const raw = state.entryTags[key];
  if (!raw) return { tag: null, note: '' };
  if (typeof raw === 'string') return { tag: raw, note: '' };
  return { tag: raw.tag || null, note: raw.note || '' };
}

function setEntryTag(entryIndex, tag) {
  const entry = state.entries[entryIndex];
  if (!entry) return;
  const key = getEntryTagKey(entry);
  const existing = getEntryTagData(key);
  if (tag || existing.note) {
    state.entryTags[key] = { tag: tag, note: existing.note };
  } else {
    delete state.entryTags[key];
  }
  saveEntryTags();
  updateVisibleEntry(entryIndex);
  updateProgress();
  renderTabBar();
}

function setEntryNote(entryIndex, note) {
  const entry = state.entries[entryIndex];
  if (!entry) return;
  const key = getEntryTagKey(entry);
  const existing = getEntryTagData(key);
  if (note || existing.tag) {
    state.entryTags[key] = { tag: existing.tag, note: note || '' };
  } else {
    delete state.entryTags[key];
  }
  saveEntryTags();
  updateVisibleEntry(entryIndex);
}

// Recent-projects history. A truncated or corrupt file used to be swallowed
// here, so the list silently came back empty with no way to tell that anything
// had been lost — which is exactly what happened when an interrupted write left
// editor_sessions.json at zero bytes.
function loadSessions() {
  try {
    if (fs.existsSync(SESSIONS_FILE)) {
      const raw = fs.readFileSync(SESSIONS_FILE, 'utf-8');
      if (raw.trim()) return JSON.parse(raw);
      logError('loadSessions', new Error('editor_sessions.json is empty'));
    }
  } catch (e) {
    logError('loadSessions', e);
  }
  // Fall back to the last known-good copy rather than starting from nothing
  try {
    if (fs.existsSync(SESSIONS_BAK)) {
      const raw = fs.readFileSync(SESSIONS_BAK, 'utf-8');
      if (raw.trim()) {
        const data = JSON.parse(raw);
        logError('loadSessions', new Error('recovered history from .bak (' +
          Object.keys(data).length + ' projects)'));
        return data;
      }
    }
  } catch (e) {
    logError('loadSessions:bak', e);
  }
  return {};
}

// `backup` is opt-in: the .bak copy is synchronous disk I/O, and saveSessions
// runs on every entry switch. Only worth doing when the project list itself
// changes — an index/timestamp bump has nothing new to protect.
function saveSessions(data, opts) {
  if (opts && opts.backup) {
    try {
      if (fs.existsSync(SESSIONS_FILE) && fs.statSync(SESSIONS_FILE).size > 0) {
        fs.copyFileSync(SESSIONS_FILE, SESSIONS_BAK);
      }
    } catch (e) {
      logError('saveSessions:bak', e);
    }
  }
  ioWriteJSON(SESSIONS_FILE, data);
}

// The File → Відкрити недавнє submenu is built in the main process, and
// rebuilding it means re-reading the sessions file and calling
// Menu.setApplicationMenu — a native menu-bar rebuild. saveSession() runs on
// every entry switch, so firing this each time made switching visibly stutter.
// Only the SET of projects matters to the menu; index/timestamp bumps don't.
let _recentMenuSig = null;
let _recentMenuTimer = null;

function refreshRecentMenu(keys) {
  if (Array.isArray(keys)) {
    const sig = keys.join('\n');
    if (sig === _recentMenuSig) return; // same projects — menu is still correct
    _recentMenuSig = sig;
  } else {
    _recentMenuSig = null; // forced (list cleared / entry removed)
  }
  if (_recentMenuTimer) clearTimeout(_recentMenuTimer);
  _recentMenuTimer = setTimeout(() => {
    _recentMenuTimer = null;
    // Меню читає файл сесій, тож спершу дочекатися його запису
    host.flush().then(() => host.call('refresh_recent')).catch(e => logError('refreshRecentMenu', e));
  }, 400);
}

function currentSessionKey() {
  const key = state.appMode === 'other'
    ? ('txtdir:' + normPath(state.txtDirPath || ''))
    : normPath(state.filePath || '');
  return (!key || key === 'txtdir:') ? null : key;
}

function saveSession() {
  if (state.currentIndex < 0) return;
  const key = currentSessionKey();
  if (!key) return;
  const sessions = loadSessions();
  const isNewProject = !sessions[key];
  const prev = sessions[key] || {};
  sessions[key] = {
    ...prev,
    index: state.currentIndex,
    timestamp: new Date().toISOString().slice(0, 19),
    mode: state.appMode,
  };
  // A first-time project is worth backing up; a cursor-position bump is not.
  saveSessions(sessions, { backup: isNewProject });
  refreshRecentMenu(Object.keys(sessions));
}

// Latest computed progress for the open project, stashed by _applyProgress.
let _lastProgressSnapshot = null;
let _sessionProgressTimer = null;

// Progress recalculates on every keystroke-ish event; persist at most once every
// few seconds so the welcome screen has fresh numbers without hammering disk.
function scheduleSessionProgressSave() {
  if (_sessionProgressTimer) return;
  _sessionProgressTimer = setTimeout(() => {
    _sessionProgressTimer = null;
    saveSessionProgress();
  }, 4000);
}

function saveSessionProgress() {
  const snap = _lastProgressSnapshot;
  const key = currentSessionKey();
  if (!snap || !key) return;
  try {
    const sessions = loadSessions();
    const prev = sessions[key] || {};
    sessions[key] = {
      ...prev,
      mode: prev.mode || state.appMode,
      timestamp: prev.timestamp || new Date().toISOString().slice(0, 19),
      progress: {
        pct: Math.round(snap.pct * 10) / 10,
        files: snap.transE,
        totalFiles: snap.totalE,
        units: snap.tVal,
        totalUnits: snap.tTotal,
        unit: snap.useWords ? 'words' : 'lines',
      },
    };
    saveSessions(sessions);
  } catch (e) {
    logError('saveSessionProgress', e);
  }
}

function restoreSessionIndex() {
  const key = state.appMode === 'other' ? ('txtdir:' + normPath(state.txtDirPath || '')) : normPath(state.filePath || '');
  if (!key || key === 'txtdir:') return 0;
  const sessions = loadSessions();
  const info = sessions[key];
  if (info && typeof info.index === 'number' && info.index >= 0 && info.index < state.entries.length) {
    return info.index;
  }
  return 0;
}

function loadGlossary() {
  // Load global glossary
  state.globalGlossary = Object.assign({}, DEFAULT_GLOSSARY);
  try {
    if (fs.existsSync(GLOSSARY_FILE)) {
      const stored = JSON.parse(fs.readFileSync(GLOSSARY_FILE, 'utf-8'));
      if (stored && typeof stored === 'object') Object.assign(state.globalGlossary, stored);
    }
  } catch (_) {}
  // Load project glossary
  state.projectGlossary = {};
  if (state.projectDictFile) {
    try {
      if (fs.existsSync(state.projectDictFile)) {
        const stored = JSON.parse(fs.readFileSync(state.projectDictFile, 'utf-8'));
        if (stored && typeof stored === 'object') state.projectGlossary = stored;
      }
    } catch (_) {}
  }
  mergeGlossaries();
}

function mergeGlossaries() {
  // Project overrides global on conflicts
  state.glossary = Object.assign({}, state.globalGlossary, state.projectGlossary);
  _glossaryRegexMapVersion = ''; // invalidate per-key regex cache
  sendGlossary();
  requestNavPrecompute();
}

function saveGlossary(which) {
  if (which === 'project' && state.projectDictFile) {
    ioWriteJSON(state.projectDictFile, state.projectGlossary);
  } else {
    ioWriteJSON(GLOSSARY_FILE, state.globalGlossary);
  }
  mergeGlossaries();
}

function setupProjectDict(name) {
  if (!name) { state.projectDictName = ''; state.projectDictFile = ''; return; }
  const glossariesDir = nodePath.join(DATA_DIR, 'glossaries');
  try { if (!fs.existsSync(glossariesDir)) fs.mkdirSync(glossariesDir, { recursive: true }); } catch (_) {}
  state.projectDictName = name;
  state.projectDictFile = nodePath.join(glossariesDir, name + '.dict.json');
  // Load project glossary
  state.projectGlossary = {};
  if (fs.existsSync(state.projectDictFile)) {
    try {
      const stored = JSON.parse(fs.readFileSync(state.projectDictFile, 'utf-8'));
      if (stored && typeof stored === 'object') state.projectGlossary = stored;
    } catch (_) {}
  }
  mergeGlossaries();
}

// ═══════════════════════════════════════════════════════════
//  Welcome Screen
// ═══════════════════════════════════════════════════════════

// Right-hand figures for a project row. Sessions saved before progress was
// recorded show "не відкривався" rather than a fake 0%.
function _welcomeNumbersHtml(p) {
  if (!p || typeof p.pct !== 'number') {
    return '<span class="welcome-proj-sub">не відкривався</span>';
  }
  const pct = Math.max(0, Math.min(100, p.pct));
  const counts = (typeof p.files === 'number' && typeof p.totalFiles === 'number')
    ? ` <span class="welcome-proj-sub">· ${p.files}/${p.totalFiles}</span>` : '';
  return `<span class="welcome-proj-pct">${pct.toFixed(pct % 1 === 0 ? 0 : 1)}%</span>${counts}`;
}

function showWelcomeScreen() {
  const welcomeEl = document.getElementById('welcome-screen');
  const splitEl = document.getElementById('split-container');
  const statusBar = document.getElementById('status-bar');
  welcomeEl.classList.remove('hidden');
  splitEl.classList.add('hidden');
  statusBar.classList.add('hidden');
  buildRecentFilesList();
  _fillWelcomeVersion();
}

async function _fillWelcomeVersion() {
  const el = document.getElementById('welcome-version');
  if (!el || el.textContent) return;
  try {
    const v = host.env.version;
    if (v) el.textContent = 'v' + v;
  } catch (e) {
    logError('welcomeVersion', e);
  }
}

// Live filter over the rendered recent list — cheap enough to do in the DOM,
// the list is capped at 15 items.
function _filterWelcomeRecent(query) {
  const q = String(query || '').trim().toLowerCase();
  const list = document.getElementById('welcome-recent-list');
  if (!list) return;
  let shown = 0;
  for (const item of list.querySelectorAll('.welcome-proj')) {
    const hay = (item.dataset.search || '').toLowerCase();
    const match = !q || hay.includes(q);
    item.style.display = match ? '' : 'none';
    if (match) shown++;
  }
  let empty = list.querySelector('.welcome-filter-empty');
  if (shown === 0 && q) {
    if (!empty) {
      empty = document.createElement('div');
      empty.className = 'welcome-empty welcome-filter-empty';
      empty.textContent = 'Нічого не знайдено';
      list.appendChild(empty);
    }
  } else if (empty) {
    empty.remove();
  }
}

function hideWelcomeScreen() {
  const welcomeEl = document.getElementById('welcome-screen');
  const splitEl = document.getElementById('split-container');
  const statusBar = document.getElementById('status-bar');
  welcomeEl.classList.add('hidden');
  splitEl.classList.remove('hidden');
  statusBar.classList.remove('hidden');
}

function isWelcomeVisible() {
  return !document.getElementById('welcome-screen').classList.contains('hidden');
}

function buildRecentFilesList() {
  const container = document.getElementById('welcome-recent-list');
  container.innerHTML = '<div class="welcome-empty" style="opacity:0.5">Завантаження...</div>';
  _buildRecentFilesListAsync(container);
}

async function _buildRecentFilesListAsync(container) {
  const sessions = loadSessions();
  const entries = Object.entries(sessions);

  if (entries.length === 0) {
    container.innerHTML = '<div class="welcome-empty">Немає останніх файлів</div>';
    return;
  }

  // Sort by timestamp descending (newest first)
  entries.sort((a, b) => (b[1].timestamp || '').localeCompare(a[1].timestamp || ''));

  // Limit to 15 most recent
  const recent = entries.slice(0, 15);

  // Batch-check existence of all paths via io-worker (non-blocking)
  const pathsToCheck = recent.map(([key]) => {
    const isTxtDir = key.startsWith('txtdir:');
    return isTxtDir ? key.slice(7) : key;
  });
  // Асинхронно: недоступний мережевий диск не має підвішувати вікно
  const existsMap = await host.call('exists_batch', { paths: pathsToCheck });

  container.innerHTML = '';
  for (const [key, data] of recent) {
    const isTxtDir = key.startsWith('txtdir:');
    const rawPath = isTxtDir ? key.slice(7) : key;

    // Determine mode
    let mode = data.mode || null;
    if (!mode) {
      mode = isTxtDir ? 'other' : 'ishin';
    }

    const exists = !!existsMap[rawPath];

    // File/dir display name
    const displayName = isTxtDir
      ? nodePath.basename(rawPath) + '/'
      : nodePath.basename(rawPath);

    // Parent path
    const parentPath = nodePath.dirname(rawPath);

    // Badge
    const badgeLabel = mode === 'jojo' ? 'JoJo' : mode === 'other' ? 'Тека' : 'LaD: Ishin';

    // Date
    const ts = data.timestamp || '';
    let dateLabel = '';
    if (ts) {
      const d = new Date(ts);
      const pad = n => String(n).padStart(2, '0');
      const today = new Date();
      const isToday = d.getFullYear() === today.getFullYear() && d.getMonth() === today.getMonth() && d.getDate() === today.getDate();
      const yesterday = new Date(today); yesterday.setDate(yesterday.getDate() - 1);
      const isYesterday = d.getFullYear() === yesterday.getFullYear() && d.getMonth() === yesterday.getMonth() && d.getDate() === yesterday.getDate();

      if (isToday) {
        dateLabel = `Сьогодні ${pad(d.getHours())}:${pad(d.getMinutes())}`;
      } else if (isYesterday) {
        dateLabel = `Вчора ${pad(d.getHours())}:${pad(d.getMinutes())}`;
      } else {
        dateLabel = `${pad(d.getDate())}.${pad(d.getMonth()+1)}.${d.getFullYear()} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
      }
    }

    const prog = data.progress;
    const pct = (prog && typeof prog.pct === 'number') ? Math.max(0, Math.min(100, prog.pct)) : 0;
    const unknown = !prog || typeof prog.pct !== 'number';
    // A folder keeps its trailing slash as a muted glyph rather than an icon —
    // the name itself says what kind of thing this is.
    const nameHtml = isTxtDir
      ? `${escHtml(displayName.replace(/\/$/, ''))}<span class="welcome-proj-slash">/</span>`
      : escHtml(displayName);

    const item = document.createElement('button');
    item.className = 'welcome-proj' + (exists ? '' : ' missing');
    item.dataset.search = displayName + ' ' + parentPath;
    item.dataset.done = String(pct >= 100 && !unknown);
    item.dataset.unknown = String(unknown);
    item.title = exists ? rawPath : `Не знайдено: ${rawPath}`;
    item.innerHTML =
      `<span class="welcome-proj-top">` +
        `<span class="welcome-proj-name">${nameHtml}</span>` +
        `<span class="welcome-proj-mode">${badgeLabel}</span>` +
        `<span class="welcome-proj-num">${_welcomeNumbersHtml(prog)}</span>` +
      `</span>` +
      `<span class="welcome-proj-rule">` +
        `<span class="welcome-proj-fill" style="width:${unknown ? 0 : pct}%"></span>` +
      `</span>` +
      `<span class="welcome-proj-foot">` +
        `<span class="welcome-proj-path">${escHtml(parentPath)}</span>` +
        `<span class="welcome-proj-when">${escHtml(dateLabel)}</span>` +
      `</span>` +
      `<span class="welcome-proj-remove" role="button" title="Прибрати зі списку">&times;</span>`;

    // Click to open
    item.addEventListener('click', (e) => {
      if (e.target.closest('.welcome-proj-remove')) return;
      if (!exists) {
        setStatus(`Файл не знайдено: ${rawPath}`);
        return;
      }
      item.classList.add('loading');
      setTimeout(() => openRecentFile(rawPath, mode), 30);
    });

    // Remove button
    item.querySelector('.welcome-proj-remove').addEventListener('click', (e) => {
      e.stopPropagation();
      removeFromRecent(key);
      buildRecentFilesList();
    });

    container.appendChild(item);
  }

  // Re-apply an active filter after a rebuild (e.g. after removing an item)
  const filterEl = document.getElementById('welcome-recent-filter');
  if (filterEl && filterEl.value) _filterWelcomeRecent(filterEl.value);
}

function removeFromRecent(key) {
  const sessions = loadSessions();
  delete sessions[key];
  // Write synchronously so the next loadSessions() reads updated data
  try { fs.writeFileSync(SESSIONS_FILE, JSON.stringify(sessions, null, 2), 'utf-8'); }
  catch (e) { logError('removeFromRecent', e); }
  refreshRecentMenu();
}

// Route by what the path actually is, not by the mode stored in the session.
// A single .txt opened on its own is recorded with appMode 'other' and a plain
// file key, so trusting the mode sent it to loadTxtDirectory (a file, not a
// dir) — and sessions written before `mode` existed fell through to loadJson,
// which failed with "Не вдалося прочитати JSON" on ordinary text.
function openRecentFile(filePath, mode) {
  let isDir = false;
  try { isDir = fs.statSync(filePath).isDirectory(); }
  catch (e) { logError('openRecentFile:stat', e); }

  if (isDir) { loadTxtDirectory(filePath); return; }

  const ext = nodePath.extname(filePath).toLowerCase();
  if (typeof _SPREADSHEET_EXTS !== 'undefined' && _SPREADSHEET_EXTS.includes(ext)) {
    openSpreadsheetFile(filePath).catch(e => logError('openRecentFile:spreadsheet', e));
    return;
  }
  if (ext === '.json') {
    // loadJsonAuto figures out ishin vs jojo from the content itself
    if (mode === 'jojo') loadJoJoJson(filePath);
    else loadJsonAuto(filePath, true);
    return;
  }
  openTxtFile(filePath);
}

function setupWelcomeListeners() {
  document.getElementById('welcome-open-other').addEventListener('click', () => openTxtDirectory());

  // Delegate to openFile(), which routes by extension (spreadsheet / json /
  // plain text). This button used to call loadJsonAuto() unconditionally, so
  // picking a .txt threw "Не вдалося прочитати JSON" — it was labelled
  // "Відкрити JSON" back then, which merely hid the problem.
  document.getElementById('welcome-open-json').addEventListener('click', () => openFile());

  const filterEl = document.getElementById('welcome-recent-filter');
  if (filterEl) {
    filterEl.addEventListener('input', () => _filterWelcomeRecent(filterEl.value));
    filterEl.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') { filterEl.value = ''; _filterWelcomeRecent(''); }
      // Enter opens the only remaining match — fast keyboard path into a project
      if (e.key === 'Enter') {
        const visible = [...document.querySelectorAll('#welcome-recent-list .welcome-proj')]
          .filter(el => el.style.display !== 'none');
        if (visible.length === 1) visible[0].click();
      }
    });
  }
}
