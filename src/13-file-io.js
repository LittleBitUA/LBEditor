    lines.push('(Без змін — збережено вручну)');
  }
  lines.push(`Прогрес: ${transE}/${totalE} (${pctE}%) | ${transL}/${totalL} (${pctL}%)`);
  lines.push('');
  try { fs.appendFileSync(logPath, lines.join('\n') + '\n', 'utf-8'); } catch (_) {}
}

// ═══════════════════════════════════════════════════════════
//  File I/O (JSON — auto-detect Ishin / JoJo)
// ═══════════════════════════════════════════════════════════

function loadJsonAuto(filePath, fallbackToText) {
  let data;
  try {
    const raw = fs.readFileSync(filePath, 'utf-8');
    data = JSON.parse(raw);
  } catch (e) {
    // Not valid JSON — open as plain text if allowed
    if (fallbackToText) { openTxtFile(filePath); return; }
    showInfo('Не вдалося прочитати JSON', e.message);
    return;
  }
  if (!Array.isArray(data) || data.length === 0) {
    // Not a recognized array format — open as plain text if allowed
    if (fallbackToText) { openTxtFile(filePath); return; }
    showInfo('Цей JSON не підходить', 'Потрібен список записів, а не порожній файл чи окремий об’єкт.');
    return;
  }
  if (typeof data[0] === 'string') {
    loadJoJoJson(filePath);
  } else if (data[0] && typeof data[0] === 'object' && ('speaker' in data[0] || 'id' in data[0])) {
    // Known Ishin/structured format
    loadJson(filePath);
  } else {
    // Unknown JSON structure — open as plain text if allowed
    if (fallbackToText) { openTxtFile(filePath); return; }
    loadJson(filePath);
  }
}

const _SPREADSHEET_EXTS = ['.xlsx', '.xls', '.ods'];
const _CSV_EXTS = ['.csv', '.tsv'];

async function openFile() {
  if (_dialogBusy) return;
  _dialogBusy = true;
  try {
    const filePath = await host.dialog('open-file');
    if (!filePath) return;
    const ext = nodePath.extname(filePath).toLowerCase();
    if (_SPREADSHEET_EXTS.includes(ext)) {
      await openSpreadsheetFile(filePath);
    } else if (ext === '.json') {
      if (!(await confirmDiscardAll())) return;
      loadJsonAuto(filePath, true);
    } else {
      await openTxtFile(filePath);
    }
  } finally { _dialogBusy = false; }
}

// ═══════════════════════════════════════════════════════════
//  CSV / Spreadsheet helpers  (Tablecruncher-style FSM parser)
// ═══════════════════════════════════════════════════════════

// ── FSM CSV parser (handles multiline quoted fields) ───────────────

/**
 * Parse full CSV text into an array of logical rows (each row = array of fields).
 * Handles: multiline fields, doubled-quote escaping (""), bare quotes mid-field.
 * Inspired by Tablecruncher's parseCsvLine FSM.
 */
function _parseCsvFull(text, delim) {
  const rows = [];
  let fields = [];
  let field = '';
  let enclosed = false;
  let startField = true;

  for (let i = 0; i < text.length; i++) {
    const ch = text[i];

    // Quote handling
    if (ch === '"') {
      if (i + 1 < text.length && text[i + 1] === '"') {
        // Doubled quote
        if (enclosed) {
          field += '"';
          i++;
          continue;
        } else {
          enclosed = true;
          startField = false;
          continue;
        }
      } else {
        if (enclosed) {
          enclosed = false;
        } else if (startField) {
          enclosed = true;
          startField = false;
        } else {
          field += ch; // bare quote mid-field
        }
        continue;
      }
    }

    // Delimiter
    if (ch === delim && !enclosed) {
      fields.push(field);
      field = '';
      startField = true;
      continue;
    }

    // Line breaks
    if ((ch === '\n' || ch === '\r') && !enclosed) {
      // Skip \r\n as one break
      if (ch === '\r' && i + 1 < text.length && text[i + 1] === '\n') i++;
      fields.push(field);
      rows.push(fields);
      fields = [];
      field = '';
      startField = true;
      continue;
    }

    // Normal character (including \n inside quotes)
    field += ch;
    startField = false;
  }

  // Last field / row (if text doesn't end with newline)
  if (field || fields.length > 0) {
    fields.push(field);
    rows.push(fields);
  }

  return rows;
}

/**
 * Split a single CSV line (no multiline support — for display/cell editing).
 * Kept for backward compatibility with per-line operations.
 */
function _splitCsvLine(line, delim) {
  const fields = [];
  let cur = '', inQuote = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (inQuote) {
      if (ch === '"') {
        if (i + 1 < line.length && line[i + 1] === '"') { cur += '"'; i++; }
        else inQuote = false;
      } else cur += ch;
    } else {
      if (ch === '"') inQuote = true;
      else if (ch === delim) { fields.push(cur); cur = ''; }
      else cur += ch;
    }
  }
  fields.push(cur);
  return fields;
}

/**
 * Serialize a row of fields to a single CSV line (RFC 4180 minimal quoting).
 */
function _csvQuoteField(val, delim) {
  const s = String(val);
  if (s.includes(delim) || s.includes('"') || s.includes('\n') || s.includes('\r')) {
    return '"' + s.replace(/"/g, '""') + '"';
  }
  return s;
}

function _rowToLine(fields, delim) {
  return fields.map(f => _csvQuoteField(f, delim)).join(delim);
}

/**
 * Convert parsed rows (arrays of fields) to logical line strings for entry.text.
 * Each logical line is a properly quoted CSV row — may contain \n inside quotes.
 */
function _rowsToLines(rows, delim) {
  return rows.map(fields => _rowToLine(fields, delim));
}

// ── Delimiter detection (Tablecruncher-style statistical probing) ──

function _detectCsvDelimiterFromText(text) {
  // Extract first 10 non-empty physical lines for quick probing
  const physLines = text.split('\n').filter(l => l.trim()).slice(0, 10);
  if (physLines.length === 0) return ',';

  const candidates = [
    { delim: ',',  penalty: 1.0 },
    { delim: ';',  penalty: 1.0 },
    { delim: '\t', penalty: 1.0 },
    { delim: '|',  penalty: 0.7 },
    { delim: ':',  penalty: 0.7 },
  ];

  let best = ',', bestScore = -1;

  for (const { delim, penalty } of candidates) {
    // Parse with full FSM parser for accurate field counts
    const probeText = physLines.join('\n');
    const rows = _parseCsvFull(probeText, delim);
    if (rows.length === 0) continue;

    const counts = rows.map(r => r.length);
    const maxCols = Math.max(...counts);
    if (maxCols < 2) continue;

    // Count rows shorter than the longest (like Tablecruncher's tableStatistics)
    const shorterRows = counts.filter(c => c < maxCols).length;

    // Score: prefer fewer short rows, then more columns, apply penalty
    const consistencyScore = (rows.length - shorterRows) / rows.length; // 0..1
    const score = (consistencyScore * 1000 + maxCols) * penalty;

    if (score > bestScore) {
      bestScore = score;
      best = delim;
    }
  }

  return best;
}

function _getCsvFormat(entry) {
  const csvFormats = state.settings.csv_formats || {};
  // Check per-file by display name
  if (entry.file && csvFormats[entry.file]) return csvFormats[entry.file];
  // Check per-file by full path
  const key = entry.filePath || '';
  if (csvFormats[key]) return csvFormats[key];
  // Check extension-based
  const ext = nodePath.extname(key).toLowerCase();
  if (csvFormats[ext]) return csvFormats[ext];
  // Check default delimiter from settings
  const defaultDelim = csvFormats._default_delimiter;
  if (defaultDelim && defaultDelim !== 'auto') return { delimiter: defaultDelim };
  // Auto-detect
  return null;
}

function _parseCsvText(text, format) {
  const delim = (format && format.delimiter) || _detectCsvDelimiterFromText(text);
  const rows = _parseCsvFull(text, delim);
  // Convert to logical line strings
  const lines = _rowsToLines(rows, delim);

  let hasHeaders = format ? format.hasHeaders : null;
  if (hasHeaders === null && rows.length > 1) {
    const firstFields = rows[0];
    if (firstFields.length >= 2) {
      const unique = new Set(firstFields.map(f => f.trim().toLowerCase()));
      hasHeaders = unique.size === firstFields.length && firstFields.every(f => f.trim() && isNaN(Number(f.trim())));
    } else {
      hasHeaders = false;
    }
  }

  return { delim, hasHeaders, lines };
}

function _sheetToText(sheet, delim) {
  // Convert a XLSX sheet to CSV text with the given delimiter
  return XLSX.utils.sheet_to_csv(sheet, { FS: delim, RS: '\n' });
}

// lines — рядки таблиці; перенос усередині комірки лишається в лапках того самого рядка
function _linesToSheet(lines, delim) {
  return XLSX.utils.aoa_to_sheet(lines.map(l => _splitCsvLine(l, delim)));
}

function _makeTextEntry(filePath, file, idx) {
  const entry = new TxtEntry(filePath, file.lines, idx);
  entry._encoding = file.encoding;
  if (file.delimiter) {
    entry._csvDelim = file.delimiter;
    entry._isCsv = true;
  }
  return entry;
}

// Один запис на книгу; аркуші перемикаються вкладками.
async function _makeSpreadsheetEntry(filePath, idx) {
  const wb = await host.readWorkbook(filePath);
  const names = wb.SheetNames || [];
  if (names.length === 0) throw new Error('Файл не містить аркушів.');
  const format = (state.settings.csv_formats || {})[nodePath.extname(filePath).toLowerCase()] || {};
  const delim = format.delimiter || ',';
  const sheets = {};
  for (const name of names) {
    sheets[name] = _rowsToLines(_parseCsvFull(_sheetToText(wb.Sheets[name], delim), delim), delim);
  }
  const entry = new TxtEntry(filePath, [...sheets[names[0]]], idx);
  entry._xlsxSourcePath = filePath;
  entry._xlsxDelim = delim;
  entry._isSpreadsheet = true;
  entry._xlsxSheetNames = [...names];
  entry._xlsxCurrentSheet = names[0];
  if (names.length > 1) entry._xlsxSheets = sheets;
  return entry;
}

async function openSpreadsheetFile(filePath) {
  try {
  if (isWelcomeVisible()) hideWelcomeScreen();

  // If switching from another mode, clear state
  if (state.appMode !== 'other') {
    if (!(await confirmDiscardAll())) return;
    state.appMode = 'other';
    state.filePath = '';
    state.txtDirPath = '';
    state.bookmarks = {};
    state.splitMode = false;
    if (dom.flatContainer) dom.flatContainer.style.display = 'flex';
    if (dom.splitContainer) dom.splitContainer.style.display = 'none';
    state.entries = [];
    state.currentIndex = -1;
    clearEntryTabs();
  }

  // Apply current editor changes before adding
  if (state.currentIndex >= 0 && editorDirty()) {
    await applyChanges();
  }

  // Check if this file is already open
  const normFilePath = nodePath.resolve(filePath);
  const existingIdx = state.entries.findIndex(e => e._xlsxSourcePath && nodePath.resolve(e._xlsxSourcePath) === normFilePath);
  if (existingIdx >= 0) {
    selectEntryByIndex(existingIdx);
    openEntryTab(existingIdx, true);
    setStatus(`Файл вже відкритий: ${nodePath.basename(filePath)}`);
    return;
  }

  const idx = state.entries.length;
  let entry;
  try {
    entry = await _makeSpreadsheetEntry(filePath, idx);
  } catch (e) {
    showInfo('Не вдалося прочитати Excel', e.message);
    return;
  }
  const baseName = nodePath.basename(filePath);
  entry.file = baseName;
  entry.external = true;
  entry.externalDir = nodePath.basename(nodePath.dirname(filePath));

  state.entries.push(entry);

  refreshList();
  selectEntryByIndex(idx);
  openEntryTab(idx, true);
  updateProgress();

  setTitle(`LB \u2014 ${baseName}`);
  const sheets = entry._xlsxSheetNames.length;
  const sheetInfo = sheets > 1
    ? ` (${plural(sheets, 'аркуш', 'аркуші', 'аркушів')})`
    : '';
  setStatus(`Відкрито: ${baseName}${sheetInfo}`);
  } catch (err) {
    console.error('openSpreadsheetFile error:', err);
    showInfo('Не вдалося відкрити Excel', err.message || String(err));
  }
}

function switchXlsxSheet(entry, sheetName) {
  if (!entry._xlsxSheets || !entry._xlsxSheets[sheetName]) return;
  // Save current sheet text
  if (entry._xlsxCurrentSheet && entry._xlsxSheets) {
    entry._xlsxSheets[entry._xlsxCurrentSheet] = [...entry.text];
  }
  // Load new sheet
  entry.text = [...entry._xlsxSheets[sheetName]];
  entry._xlsxCurrentSheet = sheetName;
  entry._invalidateCaches();
  loadEditor();
  updateMeta();
  renderSheetTabs(entry);
}

function renderSheetTabs(entry) {
  // Use the bar inside spreadsheet-container (bottom, like Google Sheets)
  const ssBar = document.getElementById('ss-sheet-tabs-bar');
  // Also keep the old bar for non-spreadsheet view (monaco editor mode)
  const oldBar = document.getElementById('sheet-tabs-bar');

  if (!entry || !entry._xlsxSheetNames || entry._xlsxSheetNames.length <= 1) {
    if (ssBar) { ssBar.style.display = 'none'; ssBar.innerHTML = ''; }
    if (oldBar) { oldBar.style.display = 'none'; oldBar.innerHTML = ''; }
    return;
  }

  // Only show the bar that matches current view mode
  const activeBar = _ssViewActive ? ssBar : oldBar;
  const inactiveBar = _ssViewActive ? oldBar : ssBar;
  if (inactiveBar) { inactiveBar.style.display = 'none'; inactiveBar.innerHTML = ''; }
  if (!activeBar) return;

  activeBar.style.display = 'flex';
  activeBar.innerHTML = '';
  for (const sn of entry._xlsxSheetNames) {
    const tab = document.createElement('button');
    tab.className = 'ss-sheet-tab' + (sn === entry._xlsxCurrentSheet ? ' active' : '');
    tab.textContent = sn;
    tab.addEventListener('click', () => {
      if (sn === entry._xlsxCurrentSheet) return;
      if (_ssViewActive && typeof _ssCommitEdit === 'function') _ssCommitEdit();
      if (!_ssViewActive && editorDirty()) {
        const currentText = _monacoFlat.getValue().split('\n');
        entry.text = currentText;
        if (entry._xlsxSheets) entry._xlsxSheets[entry._xlsxCurrentSheet] = currentText;
        entry._invalidateCaches();
      }
      switchXlsxSheet(entry, sn);
    });
    activeBar.appendChild(tab);
  }
}

// ═══════════════════════════════════════════════════════════
//  Spreadsheet grid view
// ═══════════════════════════════════════════════════════════

let _ssViewActive = false;

let _ssCurrentEntry = null;
let _ssShownKey = '';
let _ssHasHeaders = false;

function _delimName(d) {
  switch (d) {
    case ',': return 'COMMA';
    case ';': return 'SEMICOLON';
    case '\t': return 'TAB';
    case '|': return 'PIPE';
    default: return JSON.stringify(d);
  }
}

function _detectHasHeaders(rows) {
  if (rows.length > 1) {
    const firstFields = rows[0];
    const unique = new Set(firstFields.map(f => f.trim().toLowerCase()));
    return firstFields.length >= 2 && unique.size === firstFields.length &&
      firstFields.every(f => f.trim() && isNaN(Number(f.trim())));
  }
  return false;
}

function showSpreadsheetView(entry) {
  const viewKey = tableView(entry).key;
  const same = _ssViewActive && viewKey === _ssShownKey;
  if (!same) _ssSel = null;
  _ssShownKey = viewKey;
  _ssEditingCell = null;
  _ssCurrentEntry = entry;
  const delim = entry._xlsxDelim || entry._csvDelim || ',';
  const lines = entry.text;
  const rows = lines.map(l => _splitCsvLine(l, delim));

  _ssHasHeaders = tableHasHeaders(entry, rows);

  // Populate toolbar
  const infoEl = document.getElementById('ss-toolbar-info');
  if (infoEl) infoEl.textContent = entry.file || '';
  const delimBadge = document.getElementById('ss-delim-badge');
  if (delimBadge) delimBadge.textContent = _delimName(delim);
  const encBadge = document.getElementById('ss-encoding-badge');
  if (encBadge) encBadge.textContent = (entry._encoding || 'UTF-8').toUpperCase();
  document.getElementById('ss-header-check').checked = _ssHasHeaders;

  // Show spreadsheet container, hide monaco — до побудови, бо ширина стовпців залежить від вікна
  document.getElementById('spreadsheet-container').style.display = 'flex';
  document.getElementById('flat-editor-container').style.display = 'none';
  _ssViewActive = true;
  _ssApplyLook();
  _rebuildSpreadsheetTable(entry, same);

  // Hide left panel for spreadsheet (sheets are in bottom tabs)
  document.getElementById('left-panel').style.display = 'none';
  document.getElementById('split-handle').style.display = 'none';

  // Render sheet tabs at the bottom (Google Sheets style)
  renderSheetTabs(entry);
}

// ── Virtualized spreadsheet rendering ──────────────────────
// Only renders visible rows (± buffer) for smooth scrolling on large CSVs.

let _ssRowH = 28;        // row height in px (залежить від кількості рядків тексту в комірці)
const _SS_BUFFER = 10;   // extra rows above/below viewport
let _ssRows = [];         // parsed rows (arrays of fields)
let _ssColCount = 0;
let _ssStartRow = 0;      // first data row index (0 or 1 if headers)
let _ssColWidths = [];    // computed column widths
let _ssRenderedFirst = -1;
let _ssRenderedLast = -1;
let _ssEditingCell = null; // { row, col, input } — currently edited cell

// keepScroll — та сама таблиця після зміни вигляду, а не інший файл
function _rebuildSpreadsheetTable(entry, keepScroll) {
  const delim = entry._xlsxDelim || entry._csvDelim || ',';
  const lines = entry.text;
  _ssRows = lines.map(l => _splitCsvLine(l, delim));
  const hasHeaders = _ssHasHeaders;
  _ssStartRow = hasHeaders ? 1 : 0;
  _ssColCount = _ssRows.reduce((max, r) => Math.max(max, r.length), 0);
  _ssEditingCell = null;
  const hidden = new Set(tableView(entry).hidden);
  _ssCols = Array.from({ length: _ssColCount }, (_, c) => c).filter(c => !hidden.has(c));
  if (_ssCols.length === 0) _ssCols = Array.from({ length: _ssColCount }, (_, c) => c); // файл змінився — не лишаємо порожню таблицю
  if (_ssSel && (!_ssCols.includes(_ssSel.col) || _ssSel.row >= _ssRows.length)) _ssSel = null;

  const thead = document.getElementById('ss-thead');
  const tbody = document.getElementById('ss-tbody');
  thead.innerHTML = '';
  tbody.innerHTML = '';

  // Header row
  const headerRow = document.createElement('tr');
  const numTh = document.createElement('th');
  numTh.className = 'ss-row-num';
  numTh.textContent = '';
  headerRow.appendChild(numTh);

  for (const c of _ssCols) {
    const th = document.createElement('th');
    th.dataset.col = c;
    th.textContent = th.title = _ssColName(c);
    headerRow.appendChild(th);
  }
  thead.appendChild(headerRow);

  // Compute column widths from data (using canvas — fast, no DOM)
  _ssColWidths = _computeColWidths(_ssRows, _ssCols, hasHeaders);

  // Apply colgroup + table width
  _applyColWidths();

  // Setup virtual scroll container
  const dataRowCount = _ssRows.length - _ssStartRow;
  const totalH = dataRowCount * _ssRowH;

  // Spacer to set the scroll height
  tbody.innerHTML = '';
  const spacer = document.createElement('tr');
  spacer.id = 'ss-spacer-top';
  spacer.style.height = '0px';
  const spacerTd = document.createElement('td');
  spacerTd.colSpan = _ssColCount + 1;
  spacerTd.style.padding = '0';
  spacerTd.style.border = 'none';
  spacer.appendChild(spacerTd);
  tbody.appendChild(spacer);

  const spacerBottom = document.createElement('tr');
  spacerBottom.id = 'ss-spacer-bottom';
  spacerBottom.style.height = totalH + 'px';
  const spacerBTd = document.createElement('td');
  spacerBTd.colSpan = _ssColCount + 1;
  spacerBTd.style.padding = '0';
  spacerBTd.style.border = 'none';
  spacerBottom.appendChild(spacerBTd);
  tbody.appendChild(spacerBottom);

  _ssRenderedFirst = -1;
  _ssRenderedLast = -1;

  // Status bar
  const statusRows = document.getElementById('ss-status-rows');
  if (statusRows) statusRows.textContent = `${dataRowCount} × ${_ssColCount}`;
  const some = _ssCols.length < _ssColCount;
  _ssEl('cols-btn').textContent = some ? `Стовпці ${_ssCols.length}/${_ssColCount}` : 'Стовпці';
  _ssEl('cols-btn').classList.toggle('active', some);
  _ssRenderCount();

  const scrollEl = document.querySelector('.ss-scroll');
  if (!keepScroll) { scrollEl.scrollTop = 0; scrollEl.scrollLeft = 0; }

  // Initial render
  _ssVirtualRender();
  _ssShowCell();

  // Add resize handles
  _initSsResizeHandles();
}

function _ssVirtualRender() {
  const scrollEl = document.querySelector('.ss-scroll');
  if (!scrollEl) return;
  const scrollTop = scrollEl.scrollTop;
  const viewH = scrollEl.clientHeight;
  const dataRowCount = _ssRows.length - _ssStartRow;

  // Which data rows are visible?
  let firstVisible = Math.floor(scrollTop / _ssRowH);
  let lastVisible = Math.ceil((scrollTop + viewH) / _ssRowH);
  firstVisible = Math.max(0, firstVisible - _SS_BUFFER);
  lastVisible = Math.min(dataRowCount - 1, lastVisible + _SS_BUFFER);

  if (firstVisible === _ssRenderedFirst && lastVisible === _ssRenderedLast) return;

  const tbody = document.getElementById('ss-tbody');
  const spacerTop = document.getElementById('ss-spacer-top');
  const spacerBottom = document.getElementById('ss-spacer-bottom');

  // Commit any open edit before re-rendering
  _ssCommitEdit();

  // Remove old data rows (everything between spacers)
  while (spacerTop.nextSibling && spacerTop.nextSibling !== spacerBottom) {
    spacerTop.nextSibling.remove();
  }

  // Insert visible rows
  const frag = document.createDocumentFragment();
  for (let vi = firstVisible; vi <= lastVisible; vi++) {
    const r = vi + _ssStartRow; // actual row index in _ssRows
    const tr = document.createElement('tr');
    tr.style.height = _ssRowH + 'px';
    tr.dataset.row = r;

    const numTd = document.createElement('td');
    numTd.className = 'ss-row-num';
    numTd.textContent = _ssHasHeaders ? r : r + 1;
    tr.appendChild(numTd);

    const row = _ssRows[r] || [];
    for (const c of _ssCols) {
      const td = document.createElement('td');
      td.className = 'ss-cell-td';
      _ssFillCell(td, row[c] || '');
      td.dataset.row = r;
      td.dataset.col = c;
      tr.appendChild(td);
    }
    frag.appendChild(tr);
  }
  tbody.insertBefore(frag, spacerBottom);

  // Adjust spacers
  spacerTop.style.height = (firstVisible * _ssRowH) + 'px';
  const bottomH = (dataRowCount - lastVisible - 1) * _ssRowH;
  spacerBottom.style.height = Math.max(0, bottomH) + 'px';

  _ssRenderedFirst = firstVisible;
  _ssRenderedLast = lastVisible;
  _ssMarkSelected();
}

// ── Click-to-edit on cells ─────────────────────────────────
// Слухачі навішує setupSpreadsheet (21-table.js), один раз на всю таблицю.

function _onSsTbodyClick(e) {
  const td = e.target.closest('td.ss-cell-td');
  if (!td || e.target.closest('textarea')) return;
  document.querySelector('.ss-scroll').focus({ preventScroll: true });
  _ssSelect(Number(td.dataset.row), Number(td.dataset.col));
}

function _onSsTbodyDblClick(e) {
  const td = e.target.closest('td.ss-cell-td');
  if (!td || e.target.closest('textarea')) return;
  _ssStartEditing(td);
}

function _ssStartEditing(td) {
  _ssCommitEdit(); // commit previous
  const row = Number(td.dataset.row), col = Number(td.dataset.col);
  if (_ssSel?.row !== row || _ssSel?.col !== col) _ssSelect(row, col);
  // textarea, а не input: input мовчки викидає переноси рядків
  const input = document.createElement('textarea');
  input.className = 'ss-cell';
  input.value = (_ssRows[row] || [])[col] || '';
  input.rows = 1;
  td.textContent = '';
  td.appendChild(input);
  input.focus();
  input.select();
  _ssEditingCell = { row, col, input, td };

  input.addEventListener('blur', () => { if (_ssEditingCell?.input === input) _ssCommitEdit(); });
  input.addEventListener('keydown', (e) => {
    const back = () => document.querySelector('.ss-scroll').focus({ preventScroll: true });
    if (e.key === 'Enter' && (e.shiftKey || e.altKey)) { // перенос усередині комірки
      e.preventDefault();
      input.setRangeText('\n', input.selectionStart, input.selectionEnd, 'end');
    } else if (e.key === 'Enter') { e.preventDefault(); _ssCommitEdit(); back(); }
    else if (e.key === 'Escape') { e.preventDefault(); e.stopPropagation(); _ssCancelEdit(); back(); }
    else if (e.key === 'Tab') {
      e.preventDefault();
      _ssCommitEdit();
      _ssMove(0, e.shiftKey ? -1 : 1);
      const next = _ssCellAt(_ssSel.row, _ssSel.col);
      if (next && _ssSel.col !== col) _ssStartEditing(next);
    }
  });
}

function _ssCommitEdit() {
  if (!_ssEditingCell) return;
  const { row, col, input, td } = _ssEditingCell;
  _ssEditingCell = null;
  _ssFillCell(td, input.value);
  _ssWriteCell(row, col, input.value);
  _ssShowCell();
}

function _ssCancelEdit() {
  if (!_ssEditingCell) return;
  const { td, row, col } = _ssEditingCell;
  _ssEditingCell = null;
  _ssFillCell(td, (_ssRows[row] || [])[col] || '');
}

// ── Column width computation (canvas-based, no DOM queries) ────────

function _computeColWidths(rows, cols, hasHeaders) {
  const ctx = document.createElement('canvas').getContext('2d');
  const MIN = 60, MAX = 560, PAD = 30, ROW_NUM_W = 50;
  const family = getComputedStyle(document.getElementById('ss-table')).fontFamily;
  const widths = [];

  ctx.font = `600 12px ${family}`;
  for (const c of cols) widths[c] = Math.max(MIN, ctx.measureText(_ssColName(c)).width + PAD);

  // Sample data (up to 200 rows, evenly spaced for large files)
  ctx.font = `13px ${family}`;
  const start = hasHeaders ? 1 : 0;
  const step = Math.max(1, Math.floor((rows.length - start) / 200));
  for (let r = start; r < rows.length; r += step) {
    for (const c of cols) {
      const text = rows[r][c];
      if (!text || widths[c] >= MAX) continue;
      for (const line of text.split('\n')) widths[c] = Math.max(widths[c], ctx.measureText(line.slice(0, 400)).width + PAD);
    }
  }
  for (const c of cols) widths[c] = Math.min(Math.ceil(widths[c]), MAX);

  // Fill viewport
  const viewW = document.querySelector('.ss-scroll').clientWidth;
  const total = cols.reduce((sum, c) => sum + widths[c], 0);
  const extra = viewW - ROW_NUM_W - total - 2;
  if (extra > 0) for (const c of cols) widths[c] += Math.floor(extra * widths[c] / total);
  return widths;
}

function _applyColWidths() {
  const table = document.getElementById('ss-table');
  const ROW_NUM_W = 50;

  let colgroup = table.querySelector('colgroup');
  if (colgroup) colgroup.remove();
  colgroup = document.createElement('colgroup');

  const colNum = document.createElement('col');
  colNum.style.width = ROW_NUM_W + 'px';
  colgroup.appendChild(colNum);

  for (const c of _ssCols) {
    const col = document.createElement('col');
    col.style.width = (_ssColWidths[c] || 60) + 'px';
    colgroup.appendChild(col);
  }
  table.insertBefore(colgroup, table.firstChild);

  const totalDataW = _ssCols.reduce((s, c) => s + _ssColWidths[c], 0);
  const scrollContainer = document.querySelector('.ss-scroll');
  const viewW = scrollContainer ? scrollContainer.clientWidth : 800;
  table.style.width = Math.max(ROW_NUM_W + totalDataW, viewW) + 'px';
}

// ── Drag-resize handles on spreadsheet column headers ──────────────

function _initSsResizeHandles() {
  const table = document.getElementById('ss-table');
  if (!table) return;
  const thead = document.getElementById('ss-thead');
  const ths = Array.from(thead.querySelectorAll('th'));
  table.querySelectorAll('.ss-resize-handle').forEach(h => h.remove());
  if (ths.length < 2) return;

  for (let i = 1; i < ths.length; i++) {
    const handle = document.createElement('div');
    handle.className = 'ss-resize-handle';
    ths[i].appendChild(handle);

    handle.addEventListener('mousedown', (e) => {
      e.preventDefault();
      e.stopPropagation();
      const colgroup = table.querySelector('colgroup');
      if (!colgroup) return;
      const cols = colgroup.querySelectorAll('col');
      const col = cols[i];
      if (!col) return;

      const startX = e.clientX;
      const startW = parseFloat(col.style.width) || ths[i].offsetWidth;

      handle.classList.add('ss-resizing');
      document.body.style.cursor = 'col-resize';
      document.body.style.userSelect = 'none';

      const onMove = (ev) => {
        const dx = ev.clientX - startX;
        const newW = Math.max(40, startW + dx);
        col.style.width = newW + 'px';
        _ssColWidths[_ssCols[i - 1]] = newW;
        // Recalc total width
        let total = 50; // ROW_NUM_W
        for (let c = 1; c < cols.length; c++) total += parseFloat(cols[c].style.width) || 0;
        table.style.width = total + 'px';
      };

      const onUp = () => {
        handle.classList.remove('ss-resizing');
        document.body.style.cursor = '';
        document.body.style.userSelect = '';
        document.removeEventListener('mousemove', onMove);
        document.removeEventListener('mouseup', onUp);
      };

      document.addEventListener('mousemove', onMove);
      document.addEventListener('mouseup', onUp);
    });
  }
}

function hideSpreadsheetView() {
  _ssCommitEdit(); // commit any open cell edit
  document.getElementById('spreadsheet-container').style.display = 'none';
  document.getElementById('flat-editor-container').style.display = '';
  const ssBar = document.getElementById('ss-sheet-tabs-bar');
  if (ssBar) { ssBar.style.display = 'none'; ssBar.innerHTML = ''; }
  _ssViewActive = false;
  // Restore left panel
  document.getElementById('left-panel').style.display = '';
  document.getElementById('split-handle').style.display = '';
}

function _colLetter(idx) {
  let s = '';
  idx++;
  while (idx > 0) {
    idx--;
    s = String.fromCharCode(65 + (idx % 26)) + s;
    idx = Math.floor(idx / 26);
  }
  return s;
}

// _onSsCellChange — removed, replaced by _ssCommitEdit() in virtual spreadsheet

async function openTxtFile(filePath) {
  if (isWelcomeVisible()) hideWelcomeScreen();

  // If switching from another mode, clear state
  if (state.appMode !== 'other') {
    if (!(await confirmDiscardAll())) return;
    state.appMode = 'other';
    state.filePath = '';
    state.txtDirPath = '';
    state.bookmarks = {};
    state.splitMode = false;
    dom.flatContainer.style.display = 'flex';
    dom.splitContainer.style.display = 'none';
    state.entries = [];
    state.currentIndex = -1;
    clearEntryTabs();
  }

  // Apply current editor changes before adding
  if (state.currentIndex >= 0 && editorDirty()) {
    await applyChanges();
  }

  // Check if this file is already open
  const normFilePath = nodePath.resolve(filePath);
  const existingIdx = state.entries.findIndex(e => e.filePath && nodePath.resolve(e.filePath) === normFilePath);
  if (existingIdx >= 0) {
    selectEntryByIndex(existingIdx);
    openEntryTab(existingIdx, true);
    setStatus(`Файл вже відкритий: ${nodePath.basename(filePath)}`);
    return;
  }

  let file;
  try {
    file = await host.readText(filePath, (_getCsvFormat({ file: nodePath.basename(filePath), filePath }) || {}).delimiter);
  } catch (e) {
    showInfo('Не вдалося прочитати файл', e.message);
    return;
  }
  const { lines } = file;

  const idx = state.entries.length;
  const entry = _makeTextEntry(filePath, file, idx);
  entry.file = nodePath.basename(filePath);
  entry.external = true;
  entry.externalDir = nodePath.basename(nodePath.dirname(filePath));

  state.entries.push(entry);

  refreshList();
  selectEntryByIndex(idx);
  openEntryTab(idx, true);
  updateProgress();

  setTitle(`LB \u2014 ${nodePath.basename(filePath)}`);
  setStatus(`Відкрито: ${nodePath.basename(filePath)} (${plural(lines.length, 'рядок', 'рядки', 'рядків')})`);
}

async function loadJson(filePath) {
  if (isWelcomeVisible()) hideWelcomeScreen();
  setStatus('Завантаження...');
  let data;
  try {
    data = JSON.parse(await host.call('read_raw', { path: filePath }));
  } catch (e) {
    showInfo('Не вдалося прочитати файл', e.message);
    return;
  }

  if (!Array.isArray(data)) {
    showInfo('Цей JSON не підходить', 'Потрібен список об’єктів із полями text і speakers.');
    return;
  }

  state.appMode = 'ishin';
  state.filePath = filePath;
  state.txtDirPath = '';
  state.bookmarks = {};

  // Chunked entry creation to avoid blocking UI on large files
  const validItems = data.filter(item => item && typeof item === 'object' && !Array.isArray(item));
  state.entries = [];
  const CHUNK = 5000;
  for (let i = 0; i < validItems.length; i += CHUNK) {
    const end = Math.min(i + CHUNK, validItems.length);
    for (let j = i; j < end; j++) {
      state.entries.push(new Entry(validItems[j], j));
    }
    if (end < validItems.length) {
      setStatus(`Завантаження: ${end} / ${validItems.length}...`);
      await new Promise(r => setTimeout(r, 0));
    }
  }

  state.currentIndex = -1;
  clearEntryTabs();

  loadEntryTags();
  loadEntryBookmarks();
  loadEntryHistory();
  refreshList();
  updateProgress();

  const startIdx = restoreSessionIndex();
  if (state.entries.length > 0) selectEntryByIndex(startIdx);

  setupProjectDict(nodePath.basename(filePath, nodePath.extname(filePath)));
  requestNavPrecompute();

  setTitle(`LB \u2014 ${nodePath.basename(filePath)}`);
  setStatus(
    `Завантажено ${plural(state.entries.length, 'запис', 'записи', 'записів')}  [${filePath}]` +
    (startIdx > 0 ? `  (з #${startIdx})` : '')
  );
}

// Збереження ніколи не мовчить: або «Збережено», або «Змін немає», або вікно з причиною.
async function _reportSaveErrors(save) {
  try {
    await save();
  } catch (e) {
    logError('save', e);
    setStatus(`⚠ Не збережено  (${timeStr()})`);
    await showInfo('Не вдалося зберегти', _saveErrorText(e.message));
  }
}

const _saveErrorText = (details) =>
  `${details}\n\nЗміни лишилися в редакторі. Можливо, файл відкритий в іншій програмі або доступний лише для читання.`;

// Правки можуть лишитися в редакторі незастосованими: користувач відповів «Ні» на попередження
const _nothingSavedText = () => editorDirty() ? '⚠ Не збережено: правки не застосовано' : 'Змін немає';

/** Файл відновлення потрібен, доки є хоч одна незбережена правка. */
function _dropRecoveryIfSaved() {
  if (!state.entries.some(e => e.dirty)) deleteRecoveryFile();
}

const saveFile = () => _reportSaveErrors(_saveFile);
const saveAll = () => _reportSaveErrors(_saveAll);
const saveFileAs = () => _reportSaveErrors(_saveFileAs);

async function _saveFile() {
  // Auto-apply current editor changes before saving
  if (state.currentIndex >= 0 && editorDirty()) {
    await applyChanges();
  }
  if (state.appMode === 'other') {
    const entry = state.entries[state.currentIndex];
    if (!entry) {
      setStatus('Немає що зберігати: файл не вибрано');
    } else if (!entry.dirty) {
      setStatus(_nothingSavedText());
    } else {
      await saveTxtSingleEntry(entry);
      forceVirtualRender();
      updateMeta();
      updateProgress();
      saveSession();
      _dropRecoveryIfSaved();
      renderTabBar();
      if (_sidePanelIdx >= 0) refreshSidePanel();
      setStatus(`Збережено: ${entry.file}  (${timeStr()})`);
    }
    return;
  }
  if (state.appMode === 'jojo') { await saveJoJoJson(); return; }
  if (!state.filePath) { await saveFileAs(); return; }
  await writeJson(state.filePath);
  // Refresh side panel if open (so it reflects saved content)
  if (_sidePanelIdx >= 0) refreshSidePanel();
}

async function _saveAll() {
  if (!state.entries.length) { setStatus('Немає що зберігати: файл не відкрито'); return; }
  // Auto-apply current editor changes before saving
  if (state.currentIndex >= 0 && editorDirty()) {
    await applyChanges();
  }
  if (state.appMode === 'other') { await saveTxtFiles(); return; }
  if (state.appMode === 'jojo') { await saveJoJoJson(); return; }
  if (!state.filePath) { await saveFileAs(); return; }
  await writeJson(state.filePath);
  if (_sidePanelIdx >= 0) refreshSidePanel();
}

async function _saveFileAs() {
  if (_dialogBusy) return;
  if (!state.entries.length) { await showInfo('Нічого зберігати', 'Спершу відкрийте файл або теку.'); return; }
  _dialogBusy = true;
  try {
    // Auto-apply current editor changes before saving
    if (state.currentIndex >= 0 && editorDirty()) {
      await applyChanges();
    }
    if (state.appMode === 'other') {
      // Save current file to a new location
      const entry = state.entries[state.currentIndex];
      if (!entry) return;
      const filePath = await host.dialog('save-file', entry.filePath || entry.file);
      if (!filePath) return;
      backupBeforeSave([filePath]);
      if (_SPREADSHEET_EXTS.includes(nodePath.extname(filePath).toLowerCase())) {
        if (!entry._isSpreadsheet && !entry._isCsv) {
          await showInfo('Не збережено', 'Книгу Excel можна зробити лише з таблиці. Для цього файлу виберіть інше розширення, наприклад .txt.');
          return;
        }
        await host.writeWorkbook(await _entryWorkbook(entry), filePath);
      } else {
        await _writeEntryText(entry, filePath, entry.text.join('\n') + '\n');
        if ((entry._xlsxSheetNames || []).length > 1) {
          setStatus(`Збережено лише аркуш «${entry._xlsxCurrentSheet}»: ${filePath}  (${timeStr()})`);
          return;
        }
      }
      setStatus(`Збережено як: ${filePath}  (${timeStr()})`);
      return;
    }
    if (state.appMode === 'jojo') {
      const filePath = await host.dialog('save-file', state.filePath);
      if (filePath) { state.filePath = filePath; await saveJoJoJson(); }
      return;
    }
    const filePath = await host.dialog('save-file', state.filePath);
    if (filePath) {
      state.filePath = filePath;
      await writeJson(filePath);
    }
  } finally { _dialogBusy = false; }
}

async function writeJson(filePath, silent = false) {
  backupBeforeSave([filePath], silent);
  let blob;
  const saved = state.entries.map(e => [e, _snapshot(e.text), _snapshot(e.speakers)]);
  try {
    blob = JSON.stringify(state.entries.map(e => e.buildData()), null, 2) + '\n';
  } catch (e) {
    if (!silent) throw e;
    setStatus(`Автозбереження. ⚠ Не збережено: ${e.message}`);
    return;
  }

  logVersion(filePath);

  try {
    await host.writeText(filePath, blob);
  } catch (e) {
    if (!silent) throw e;
    setStatus(`Автозбереження. ⚠ Не збережено: ${e.message}`);
    return;
  }

  for (const [e, text, speakers] of saved) _markSaved(e, text, speakers);
  invalidateDupMap();
  forceVirtualRender();
  updateMeta();
  updateProgress();
  saveSession();
  deleteRecoveryFile();
  renderTabBar();

  const prefix = silent ? 'Автозбереження. ' : '';
  setTitle(`LB \u2014 ${nodePath.basename(filePath)}`);
  setStatus(`${prefix}Збережено: ${nodePath.basename(filePath)}  (${timeStr()})`);
}

// ═══════════════════════════════════════════════════════════
//  File I/O (TXT mode — "Інші")
// ═══════════════════════════════════════════════════════════

async function openTxtDirectory() {
  if (_dialogBusy) return;
  _dialogBusy = true;
  try {
    if (!(await confirmDiscardAll())) return;
    const folder = await host.dialog('open-folder');
    if (folder) loadTxtDirectory(folder);
  } finally { _dialogBusy = false; }
}

function getOtherExtensions() {
  const raw = (state.settings && state.settings.other_extensions) || '.txt .int';
  return raw.split(/[\s,;]+/).map(e => e.trim().toLowerCase()).filter(Boolean).map(e => e.startsWith('.') ? e : '.' + e);
}

async function loadTxtDirectory(dirPath) {
  if (isWelcomeVisible()) hideWelcomeScreen();
  setStatus('Завантаження...');
  const exts = getOtherExtensions();
  const delimiters = {};
  for (const [ext, fmt] of Object.entries(state.settings.csv_formats || {})) {
    if (fmt && fmt.delimiter) delimiters[ext] = fmt.delimiter;
  }
  let files;
  try {
    files = await host.call('load_dir', { req: { path: dirPath, exts, delimiters } });
  } catch (e) {
    showInfo('Не вдалося прочитати теку', e.message);
    return;
  }

  if (files.length === 0) {
    showInfo('Немає що відкрити', `У цій теці немає файлів ${exts.join(', ')}. Інші розширення можна додати в налаштуваннях, вкладка «Редактор».`);
    return;
  }

  state.appMode = 'other';
  state.filePath = '';
  state.txtDirPath = dirPath;
  state.bookmarks = {};
  state.splitMode = false;
  dom.flatContainer.style.display = 'flex';
  dom.splitContainer.style.display = 'none';
  state.entries = [];
  const failed = [];
  for (const file of files) {
    try {
      if (file.error) throw new Error(file.error);
      const idx = state.entries.length;
      const entry = file.spreadsheet
        ? await _makeSpreadsheetEntry(file.path, idx)
        : _makeTextEntry(file.path, file, idx);
      entry.file = file.rel;
      state.entries.push(entry);
    } catch (e) {
      failed.push(file.rel);
      logError('loadTxtDirectory:' + file.path, e);
    }
  }

  state.currentIndex = -1;
  clearEntryTabs();
  loadEntryTags();
  loadEntryBookmarks();
  loadEntryHistory();
  refreshList();
  updateProgress();

  const startIdx = restoreSessionIndex();
  if (state.entries.length > 0) selectEntryByIndex(startIdx);

  setupProjectDict(nodePath.basename(dirPath));
  requestNavPrecompute();

  setTitle(`LB \u2014 ${nodePath.basename(dirPath)}/`);
  setStatus(
    `Завантажено ${plural(state.entries.length, 'файл', 'файли', 'файлів')} з [${dirPath}]` +
    (startIdx > 0 ? `  (з #${startIdx})` : '') +
    (failed.length > 0 ? `  ⚠ не прочитано: ${failed.length}` : '')
  );
}

// Запис триває асинхронно. Якщо за цей час запис змінили ще раз, він лишається
// незбереженим — інакше нова правка тихо загубилася б.
const _snapshot = (v) => Array.isArray(v) ? [...v] : v;
const _sameText = (a, b) => Array.isArray(a) ? a.length === b.length && a.every((l, i) => l === b[i]) : a === b;

function _markSaved(entry, savedText, savedSpeakers) {
  if (_sameText(entry.text, savedText) && (!savedSpeakers || _sameText(entry.speakers, savedSpeakers))) {
    entry.markSaved();
    return;
  }
  entry.originalText = savedText;
  if (savedSpeakers) entry.originalSpeakers = savedSpeakers;
}

async function _writeEntryText(entry, filePath, content) {
  const wanted = entry._encoding || 'utf-8';
  const actual = await host.writeText(filePath, content, wanted);
  if (actual !== wanted) {
    entry._encoding = actual;
    showInfo('Кодування змінено',
      `${entry.file}\n\nКодування Latin-1 не вміщує українських літер, тому файл збережено в UTF-8.`);
  }
}

/** Книга з поточним текстом запису. Аркуші, яких редактор не чіпав, беруться з файлу. */
async function _entryWorkbook(entry) {
  // Нова книга — лише коли файлу немає: інакше помилка читання стерла б решту вмісту
  const wb = entry._xlsxSourcePath && fs.existsSync(entry._xlsxSourcePath)
    ? await host.readWorkbook(entry._xlsxSourcePath)
    : XLSX.utils.book_new();
  const delim = entry._xlsxDelim || entry._csvDelim || ',';

  if (entry._xlsxSheets && entry._xlsxCurrentSheet) {
    entry._xlsxSheets[entry._xlsxCurrentSheet] = [...entry.text];
  }

  if (entry._xlsxSheets) {
    for (const sn of (entry._xlsxSheetNames || [])) {
      const sheetLines = entry._xlsxSheets[sn];
      if (!sheetLines) continue;
      wb.Sheets[sn] = _linesToSheet(sheetLines, delim);
      if (!wb.SheetNames.includes(sn)) wb.SheetNames.push(sn);
    }
  } else {
    const sn = entry._xlsxCurrentSheet || (entry._xlsxSheetNames && entry._xlsxSheetNames[0]) || 'Sheet1';
    wb.Sheets[sn] = _linesToSheet(entry.text, delim);
    if (!wb.SheetNames.includes(sn)) wb.SheetNames.push(sn);
  }
  return wb;
}

async function saveTxtSingleEntry(entry, silent = false) {
  backupBeforeSave([entry.filePath], silent);
  if (entry._isSpreadsheet && entry._xlsxSourcePath) {
    const saved = _snapshot(entry.text);
    await host.writeWorkbook(await _entryWorkbook(entry), entry._xlsxSourcePath);
    _markSaved(entry, saved);
    return;
  }

  const content = entry.text.join('\n') + '\n';
  const saved = _snapshot(entry.text);
  await _writeEntryText(entry, entry.filePath, content);
  _markSaved(entry, saved);
  invalidateDupMap();
}

async function saveTxtFiles(silent = false) {
  if (!state.entries.some(e => e.dirty)) { if (!silent) setStatus(_nothingSavedText()); return; }
  let ok = 0;
  const errs = [];

  for (const entry of state.entries) {
    if (!entry.dirty) continue;
    try {
      await saveTxtSingleEntry(entry, silent);
      ok++;
    } catch (e) {
      errs.push(`${entry.file}: ${e.message}`);
    }
  }
  invalidateDupMap();

  forceVirtualRender();
  updateMeta();
  updateProgress();
  saveSession();
  _dropRecoveryIfSaved();
  renderTabBar();
  // Refresh side panel if open
  if (_sidePanelIdx >= 0) refreshSidePanel();

  const prefix = silent ? 'Автозбереження. ' : '';
  const failed = errs.length > 0 ? `  ⚠ не збережено: ${errs.length}` : '';
  setStatus(`${prefix}Збережено: ${plural(ok, 'файл', 'файли', 'файлів')}  (${timeStr()})${failed}`);
  if (errs.length > 0 && !silent) {
    await showInfo('Не вдалося зберегти', _saveErrorText(errs.join('\n')));
  }
}

// ═══════════════════════════════════════════════════════════
//  File I/O (JoJo mode — JSON string array)
// ═══════════════════════════════════════════════════════════

async function loadJoJoJson(filePath) {
  if (isWelcomeVisible()) hideWelcomeScreen();
  let data;
  try {
    data = JSON.parse(await host.call('read_raw', { path: filePath }));
  } catch (e) {
    showInfo('Не вдалося прочитати файл', e.message);
    return;
  }

  if (!Array.isArray(data)) {
    showInfo('Цей JSON не підходить', 'Для режиму JoJo потрібен список рядків.');
    return;
  }

  state.appMode = 'jojo';
  state.filePath = filePath;
  state.txtDirPath = '';
  state.bookmarks = {};
  state.splitMode = false;
  dom.flatContainer.style.display = 'flex';
  dom.splitContainer.style.display = 'none';

  const fullText = data.map(item => String(item).replace(/\n/g, '\\n').replace(/\r/g, '\\r')).join('\n');
  const entry = new JoJoEntry(0, fullText);
  entry.file = nodePath.basename(filePath);
  state.entries = [entry];
  state.currentIndex = -1;
  clearEntryTabs();

  loadEntryTags();
  loadEntryBookmarks();
  loadEntryHistory();
  refreshList();
  updateProgress();
  selectEntryByIndex(0);

  setupProjectDict(nodePath.basename(filePath, nodePath.extname(filePath)));
  requestNavPrecompute();

  const lineCount = data.length;
  setTitle(`LB \u2014 JoJo \u2014 ${nodePath.basename(filePath)}`);
  setStatus(`Завантажено ${plural(lineCount, 'рядок', 'рядки', 'рядків')}  [${filePath}]`);
}

async function saveJoJoJson(silent = false) {
  if (!state.filePath) {
    const filePath = await host.dialog('save-file', state.filePath);
    if (!filePath) return;
    state.filePath = filePath;
  }
  backupBeforeSave([state.filePath], silent);

  // Split single entry text back into array lines
  const text = state.entries.length > 0 ? state.entries[0].text : '';
  const arr = text.split('\n').map(line => line.replace(/\\r/g, '\r').replace(/\\n/g, '\n'));
  const blob = JSON.stringify(arr, null, 2);

  try {
    await host.writeText(state.filePath, blob + '\n');
  } catch (e) {
    if (!silent) throw e;
    setStatus(`Автозбереження. ⚠ Не збережено: ${e.message}`);
    return;
  }

  if (state.entries.length > 0) _markSaved(state.entries[0], text);
  invalidateDupMap();
  forceVirtualRender();
  updateMeta();
  updateProgress();
  saveSession();
  deleteRecoveryFile();
  renderTabBar();

  const prefix = silent ? 'Автозбереження. ' : '';
  setTitle(`LB \u2014 JoJo \u2014 ${nodePath.basename(state.filePath)}`);
  setStatus(`${prefix}Збережено: ${nodePath.basename(state.filePath)}  (${timeStr()})`);
}

// ═══════════════════════════════════════════════════════════
//  Project Save / Open (.lbproj)
// ═══════════════════════════════════════════════════════════

async function saveProject() {
  if (state.entries.length === 0) {
    showInfo('Проєкт', 'Немає відкритих файлів для збереження в проєкт.');
    return;
  }

  // Apply pending editor changes
  if (state.currentIndex >= 0 && editorDirty()) await applyChanges();

  // Build project descriptor
  const proj = {
    version: 1,
    appMode: state.appMode,
    currentIndex: state.currentIndex,
  };

  if (state.appMode === 'other') {
    // Save each file path individually (supports mixed sources)
    proj.files = state.entries.map(e => ({
      filePath: nodePath.resolve(e.filePath),
      displayName: e.file,
    }));
    proj.txtDirPath = state.txtDirPath || '';
  } else if (state.appMode === 'ishin') {
    proj.filePath = nodePath.resolve(state.filePath);
    // Save which entry indices are still in the list (user may have removed some)
    proj.entryIndices = state.entries.map(e => e.data && e.data._originalIndex != null ? e.data._originalIndex : e.index);
  } else if (state.appMode === 'jojo') {
    proj.filePath = nodePath.resolve(state.filePath);
  }

  const defaultName = state.appMode === 'other'
    ? (state.txtDirPath ? nodePath.basename(state.txtDirPath) : 'project') + '.lbproj'
    : nodePath.basename(state.filePath || 'project', nodePath.extname(state.filePath || '')) + '.lbproj';

  if (_dialogBusy) return;
  _dialogBusy = true;
  try {
    const savePath = await host.dialog('save-project', defaultName);
    if (!savePath) return;
    fs.writeFileSync(savePath, JSON.stringify(proj, null, 2), 'utf-8');
    setStatus(`Проєкт збережено: ${nodePath.basename(savePath)}`);
  } catch (e) {
    showInfo('Не вдалося зберегти проєкт', e.message);
  } finally { _dialogBusy = false; }
}

async function openProject() {
  if (_dialogBusy) return;
  _dialogBusy = true;
  let projPath;
  try {
    projPath = await host.dialog('open-project');
    if (!projPath) return;
  } finally { _dialogBusy = false; }
  await openProjectFromPath(projPath);
}

async function openProjectFromPath(projPath) {
  let proj;
  try {
    const raw = fs.readFileSync(projPath, 'utf-8');
    proj = JSON.parse(raw);
  } catch (e) {
    showInfo('Не вдалося прочитати проєкт', e.message);
    return;
  }

  if (!proj || !proj.appMode) {
    showInfo('Не вдалося відкрити проєкт', 'Файл пошкоджений або це не проєкт LB Editor.');
    return;
  }

  if (!(await confirmDiscardAll())) return;

  if (proj.appMode === 'other') {
    await loadProjectTxt(proj);
  } else if (proj.appMode === 'ishin') {
    await loadProjectIshin(proj);
  } else if (proj.appMode === 'jojo') {
    if (proj.filePath && fs.existsSync(proj.filePath)) {
      await loadJoJoJson(proj.filePath);
    } else {
      showInfo('Файл не знайдено', `${proj.filePath || '(пусто)'}`);
    }
  }

  setStatus(`Проєкт завантажено: ${nodePath.basename(projPath)}`);
}

async function loadProjectTxt(proj) {
  if (isWelcomeVisible()) hideWelcomeScreen();
  setStatus('Завантаження проєкту...');

  state.appMode = 'other';
  state.filePath = '';
  state.txtDirPath = proj.txtDirPath || '';
  state.bookmarks = {};
  state.splitMode = false;
  dom.flatContainer.style.display = 'flex';
  dom.splitContainer.style.display = 'none';
  state.entries = [];

  const files = proj.files || [];
  let loaded = 0;
  for (let f = 0; f < files.length; f++) {
    const item = files[f];
    const fullPath = item.filePath;
    if (!fs.existsSync(fullPath)) {
      console.warn(`Project: file not found, skipping: ${fullPath}`);
      continue;
    }
    try {
      const idx = state.entries.length;
      const isSheet = _SPREADSHEET_EXTS.includes(nodePath.extname(fullPath).toLowerCase());
      const entry = isSheet
        ? await _makeSpreadsheetEntry(fullPath, idx)
        : _makeTextEntry(fullPath, await host.readText(fullPath, (_getCsvFormat({ file: nodePath.basename(fullPath), filePath: fullPath }) || {}).delimiter), idx);
      entry.file = item.displayName || nodePath.basename(fullPath);
      entry.external = true;
      entry.externalDir = nodePath.basename(nodePath.dirname(fullPath));
      state.entries.push(entry);
      loaded++;
    } catch (e) {
      console.error(`Project: failed to read ${fullPath}:`, e);
    }
    if (f % 50 === 49) {
      setStatus(`Завантаження проєкту: ${f + 1} / ${files.length}...`);
      await new Promise(r => setTimeout(r, 0));
    }
  }

  state.currentIndex = -1;
  clearEntryTabs();
  loadEntryTags();
  loadEntryBookmarks();
  loadEntryHistory();
  refreshList();
  updateProgress();

  const startIdx = (proj.currentIndex >= 0 && proj.currentIndex < state.entries.length) ? proj.currentIndex : 0;
  if (state.entries.length > 0) selectEntryByIndex(startIdx);

  if (state.txtDirPath) setupProjectDict(nodePath.basename(state.txtDirPath));
  requestNavPrecompute();

  const dirName = state.txtDirPath ? nodePath.basename(state.txtDirPath) : 'Проєкт';
  setTitle(`LB \u2014 ${dirName}/`);

  if (loaded < files.length) {
    setStatus(`Проєкт: завантажено ${loaded} з ${files.length} файлів (${files.length - loaded} не знайдено)`);
  }
}

async function loadProjectIshin(proj) {
  if (!proj.filePath || !fs.existsSync(proj.filePath)) {
    showInfo('Файл не знайдено', `${proj.filePath || '(пусто)'}`);
    return;
  }

  // Load the full JSON first
  await loadJson(proj.filePath);

  // If the project saved specific entry indices, filter to only those
  if (proj.entryIndices && Array.isArray(proj.entryIndices) && proj.entryIndices.length < state.entries.length) {
    const keep = new Set(proj.entryIndices);
    state.entries = state.entries.filter((_, i) => keep.has(i));
    // Re-index
    for (let i = 0; i < state.entries.length; i++) state.entries[i].index = i;
    state.currentIndex = -1;
    clearEntryTabs();
    refreshList();
    updateProgress();
  }

  const startIdx = (proj.currentIndex >= 0 && proj.currentIndex < state.entries.length) ? proj.currentIndex : 0;
  if (state.entries.length > 0) selectEntryByIndex(startIdx);
}

// ═══════════════════════════════════════════════════════════
//  Export / Import
// ═══════════════════════════════════════════════════════════

function exportClipboard() {
  if (state.currentIndex < 0) return;
  const entry = state.entries[state.currentIndex];
  host.writeClipboard((state.appMode === 'other' || state.appMode === 'jojo') ? entry.toFlat() : entry.toFlat(state.useSeparator));
  setStatus('Скопійовано в буфер.');
}

async function importClipboard() {
  if (state.currentIndex < 0) return;
  const text = await host.readClipboard();
  if (!text) { setStatus('Буфер порожній.'); return; }
  if (state.splitMode && state.appMode === 'ishin') _monacoText.setValue(text);
  else _monacoFlat.setValue(text);
  setStatus('Вставлено з буфера.');
}

async function exportFile() {
  if (state.currentIndex < 0) return;
  const entry = state.entries[state.currentIndex];
  const defaultName = entry.file ? entry.file.replace(/\.[^.]+$/, '.txt') : 'export.txt';
  const filePath = await host.dialog('save-txt', defaultName);
  if (!filePath) return;
  try {
    fs.writeFileSync(filePath, (state.appMode === 'other' || state.appMode === 'jojo') ? entry.toFlat() : entry.toFlat(state.useSeparator), 'utf-8');
    setStatus(`Експортовано: ${filePath}`);
  } catch (e) { await showInfo('Не вдалося експортувати', e.message); }
}

async function importFile() {
  if (state.currentIndex < 0) return;
  const filePath = await host.dialog('open-txt');
  if (!filePath) return;
  try {
    const text = fs.readFileSync(filePath, 'utf-8');
    if (state.splitMode && state.appMode === 'ishin') _monacoText.setValue(text);
    else _monacoFlat.setValue(text);
    setStatus(`Імпортовано: ${filePath}`);
  } catch (e) { await showInfo('Не вдалося імпортувати', e.message); }
}

async function batchExport() {
  if (!state.entries.length) { await showInfo('Нічого не відкрито', 'Спершу відкрийте файл або теку.'); return; }

  const format = await ask('Пакетний експорт', 'У якому форматі зберегти записи?', [
    { label: 'TXT', value: 'txt', primary: true },
    { label: 'JSON', value: 'json' },
    { label: 'Скасувати', value: null },
  ]);
  if (!format) return;

  const folder = await host.dialog('open-folder');
  if (!folder) return;

  let ok = 0;
  const errs = [];
  for (const entry of state.entries) {
    const ext = format === 'json' ? '.json' : '.txt';
    const name = entry.file ? entry.file.replace(/\.[^.]+$/, ext) : `entry_${entry.index}${ext}`;
    try {
      let content;
      if (format === 'json') {
        const data = {};
        if (state.appMode === 'jojo') {
          data.text = entry.text;
        } else if (state.appMode === 'other') {
          data.text = Array.isArray(entry.text) ? entry.text : [entry.text];
        } else {
          data.text = entry.text;
          if (entry.speakers) data.speakers = entry.speakers;
        }
        content = JSON.stringify(data, null, 2);
      } else {
        content = (state.appMode === 'other' || state.appMode === 'jojo') ? entry.toFlat() : entry.toFlat(state.useSeparator);
      }
      const target = nodePath.join(folder, name);
      fs.mkdirSync(nodePath.dirname(target));
      fs.writeFileSync(target, content);
      ok++;
    } catch (e) { errs.push(`${name}: ${e.message}`); }
  }
  let msg = `Експортовано ${ok} / ${state.entries.length} (${format.toUpperCase()}).`;
  if (errs.length) msg += '\n\nПомилки:\n' + errs.slice(0, 20).join('\n');
  await showInfo('Пакетний експорт', msg);
  setStatus(`Експортовано ${plural(ok, 'файл', 'файли', 'файлів')} (${format.toUpperCase()})`);
}

async function batchImport() {
  if (!state.entries.length) { await showInfo('Нічого не відкрито', 'Спершу відкрийте файл або теку.'); return; }

  const format = await ask('Пакетний імпорт', 'У якому форматі файли?', [
    { label: 'TXT', value: 'txt', primary: true },
    { label: 'JSON', value: 'json' },
    { label: 'Скасувати', value: null },
  ]);
  if (!format) return;

  const folder = await host.dialog('open-folder');
  if (!folder) return;

  let ok = 0;
  const errs = [], warns = [];
  for (const entry of state.entries) {
    const ext = format === 'json' ? '.json' : '.txt';
    const name = entry.file ? entry.file.replace(/\.[^.]+$/, ext) : `entry_${entry.index}${ext}`;
    const fpath = nodePath.join(folder, name);
    if (!fs.existsSync(fpath)) continue;
    try {
      if (format === 'json') {
        const data = JSON.parse(fs.readFileSync(fpath, 'utf-8'));
        if (state.appMode === 'jojo') {
          const t = typeof data.text === 'string' ? data.text : (Array.isArray(data.text) ? data.text.join('\n') : '');
          recordHistory(entry, entry.text, t, undefined, undefined, 'import');
          entry.applyChanges(t);
        } else if (state.appMode === 'other') {
          const t = Array.isArray(data.text) ? data.text : [String(data.text || '')];
          recordHistory(entry, entry.text, t, undefined, undefined, 'import');
          entry.applyChanges(t);
        } else {
          const t = Array.isArray(data.text) ? data.text : [];
          const s = Array.isArray(data.speakers) ? data.speakers : entry.speakers;
          recordHistory(entry, entry.text, t, entry.speakers, s, 'import');
          entry.applyChanges(t, s);
        }
      } else {
        const flat = fs.readFileSync(fpath, 'utf-8');
        if (state.appMode === 'jojo') {
          recordHistory(entry, entry.text, flat, undefined, undefined, 'import');
          entry.applyChanges(flat);
        } else if (state.appMode === 'other') {
          recordHistory(entry, entry.text, flat.split('\n'), undefined, undefined, 'import');
          entry.applyChanges(flat.split('\n'));
        } else {
          const { text: newT, speakers: newS, warning: w } = entry.fromFlat(flat, state.useSeparator);
          recordHistory(entry, entry.text, newT, entry.speakers, newS, 'import');
          entry.applyChanges(newT, newS);
          if (w) warns.push(`${name}: ${w}`);
        }
      }
      ok++;
    } catch (e) { errs.push(`${name}: ${e.message}`); }
  }
  forceVirtualRender();
  updateProgress();
  if (state.currentIndex >= 0) loadEditor();

  let msg = `Імпортовано ${ok} / ${state.entries.length} (${format.toUpperCase()}).`;
  if (warns.length) msg += '\n\nПопередження:\n' + warns.slice(0, 20).join('\n');
  if (errs.length) msg += '\n\nПомилки:\n' + errs.slice(0, 20).join('\n');
  await showInfo('Пакетний імпорт', msg);
  setStatus(`Імпортовано ${plural(ok, 'файл', 'файли', 'файлів')} (${format.toUpperCase()})`);
}

// ═══════════════════════════════════════════════════════════
//  Diff
// ═══════════════════════════════════════════════════════════

function showDiff() {
  if (state.currentIndex < 0 || state.currentIndex >= state.entries.length) return;
  const entry = state.entries[state.currentIndex];

  let original, current;

  if (state.appMode === 'jojo') {
    original = entry.originalText;
    current = _monacoFlat.getValue();
  } else if (state.appMode === 'other') {
    original = entry.originalText.join('\n');
    current = _monacoFlat.getValue();
  } else {
    const visOrigSp = entry.visibleOriginalSpeakers();
