// ═══════════════════════════════════════════════════════════
//  Таблиця: видимі стовпці, підрахунок, комірка цілком
//  Малювання рядків — у 13-file-io.js.
// ═══════════════════════════════════════════════════════════

const isTableEntry = (entry) => !!entry && !!(entry._isSpreadsheet || entry._isCsv);
const tableDelim = (entry) => entry._xlsxDelim || entry._csvDelim || ',';
const _ssEl = (id) => document.getElementById('ss-' + id);

let _ssCols = [];                // номери видимих стовпців
let _ssSel = null;               // { row, col } — вибрана комірка
let _ssMetaTimer = null;
let _ssColsDraft = null;         // приховані стовпці, поки відкрито вікно

// ── Вигляд таблиці: свій для кожного файлу й аркуша, на сам файл не впливає ──

function tableView(entry) {
  const key = (entry._xlsxSourcePath || entry.filePath || entry.file || '') + (entry._xlsxCurrentSheet ? '#' + entry._xlsxCurrentSheet : '');
  return { key, ...((state.settings.table_views || {})[key] || {}) };
}

function setTableView(entry, patch) {
  const { key, ...view } = { ...tableView(entry), ...patch };
  if (!view.hidden?.length) delete view.hidden;
  if (view.count === 'visible') delete view.count;
  if (!state.settings.table_views) state.settings.table_views = {};
  if (Object.keys(view).length) state.settings.table_views[key] = view;
  else delete state.settings.table_views[key];
  saveSettings(state.settings);
  entry._tableLines = undefined;
  entry._progressCache = null;
}

function tableHasHeaders(entry, rows) {
  return tableView(entry).header ?? _getCsvFormat(entry)?.hasHeaders ?? _detectHasHeaders(rows);
}

const _ssColName = (c) => (_ssHasHeaders && _ssRows[0]?.[c]) || _colLetter(c);

// ── Підрахунок ──────────────────────────────────────────────

/** Непорожні комірки, які рахує статистика: видимі стовпці, увесь файл або один стовпець. */
function tableCountedLines(entry) {
  if (entry._tableLines) return entry._tableLines;
  const open = _ssViewActive && entry === _ssCurrentEntry;
  const delim = tableDelim(entry);
  const rows = open ? _ssRows : entry.text.map(l => _splitCsvLine(l, delim));
  const view = tableView(entry);
  const hidden = new Set(view.hidden);
  const count = view.count ?? 'visible';
  const only = count === 'selected' ? (open ? _ssSel?.col : undefined) : (typeof count === 'number' ? count : undefined);
  const out = [];
  for (let r = (open ? _ssHasHeaders : tableHasHeaders(entry, rows)) ? 1 : 0; r < rows.length; r++) {
    const row = rows[r];
    for (let c = 0; c < row.length; c++) {
      if (only !== undefined ? c !== only : count !== 'all' && hidden.has(c)) continue;
      if (row[c]) out.push(...row[c].split('\n'));
    }
  }
  return (entry._tableLines = out);
}

function _ssRenderCount() {
  const entry = _ssCurrentEntry;
  const select = _ssEl('count');
  const count = String(tableView(entry).count ?? 'visible');
  select.innerHTML = '';
  const option = (parent, value, text) => { const o = document.createElement('option'); o.value = value; o.textContent = text; parent.appendChild(o); };
  option(select, 'visible', 'видимі стовпці');
  option(select, 'all', 'увесь файл');
  option(select, 'selected', 'виділений стовпець');
  const group = document.createElement('optgroup');
  group.label = 'Стовпець';
  for (let c = 0; c < _ssColCount; c++) option(group, String(c), _ssColName(c).slice(0, 60));
  select.appendChild(group);
  select.value = count;
}

/** Викликає updateCharCount: та сама цифра в шапці редактора і під таблицею. */
function tableCountText(words, clean) {
  const col = tableView(_ssCurrentEntry).count === 'selected' ? (_ssSel ? ` (${_ssColName(_ssSel.col)})` : ' (клацніть комірку)') : '';
  _ssEl('count-result').textContent = `${words.toLocaleString('uk')} сл. · ${clean.toLocaleString('uk')} сим.${col}`;
}

// ── Запис у комірку ─────────────────────────────────────────

function _ssWriteCell(row, col, value) {
  const entry = _ssCurrentEntry;
  if (!entry) return;
  const delim = tableDelim(entry);
  const fields = _splitCsvLine(entry.text[row] || '', delim);
  while (fields.length <= col) fields.push('');
  if (fields[col] === value) return;
  fields[col] = value;
  entry.text[row] = _rowToLine(fields, delim);
  _ssRows[row] = fields;
  entry.dirty = true;
  entry._invalidateCaches();
  markRecoveryDirty();
  const td = _ssCellAt(row, col);
  if (td && !td.querySelector('textarea')) _ssFillCell(td, value);
  // Підрахунок іде по всьому файлу, тому не на кожну літеру
  clearTimeout(_ssMetaTimer);
  _ssMetaTimer = setTimeout(() => {
    if (!_ssViewActive || _ssCurrentEntry !== entry) return;
    updateMeta();
    updateEditorDirtyVisual();
    updateVisibleEntry(entry.index);
    updateProgress();
  }, 250);
}

const _ssCellAt = (row, col) => document.querySelector(`#ss-tbody td[data-row="${row}"][data-col="${col}"]`);

function _ssFillCell(td, value) {
  td.textContent = '';
  const clip = document.createElement('div');
  clip.className = 'ss-clip';
  clip.textContent = value;
  td.appendChild(clip);
}

// ── Вибрана комірка й панель під таблицею ───────────────────

function _ssSelect(row, col, { scroll = false } = {}) {
  const entry = _ssCurrentEntry;
  const columnChanged = _ssSel?.col !== col;
  _ssSel = { row, col };
  if (scroll) {
    const box = document.querySelector('.ss-scroll');
    const top = (row - _ssStartRow) * _ssRowH, head = _ssEl('thead').offsetHeight;
    if (top < box.scrollTop) box.scrollTop = top;
    else if (top + _ssRowH + head > box.scrollTop + box.clientHeight) box.scrollTop = top + _ssRowH + head - box.clientHeight;
    _ssVirtualRender();
    _ssCellAt(row, col)?.scrollIntoView({ block: 'nearest', inline: 'nearest' });
  }
  _ssMarkSelected();
  _ssShowCell();
  if (columnChanged && tableView(entry).count === 'selected') { entry._tableLines = undefined; updateCharCount(); }
}

function _ssMarkSelected() {
  const tbody = _ssEl('tbody');
  tbody.querySelectorAll('.ss-selected, .ss-current').forEach(el => el.classList.remove('ss-selected', 'ss-current'));
  const td = _ssSel && _ssCellAt(_ssSel.row, _ssSel.col);
  if (!td) return;
  td.classList.add('ss-current');
  td.parentElement.classList.add('ss-selected');
}

function _ssShowCell() {
  const text = _ssEl('cell-text'), where = _ssEl('cell-where');
  text.disabled = !_ssSel;
  text.value = _ssSel ? (_ssRows[_ssSel.row] || [])[_ssSel.col] || '' : '';
  text.dataset.before = text.value;
  where.textContent = _ssSel ? `Рядок ${_ssHasHeaders ? _ssSel.row : _ssSel.row + 1} · ${_ssColName(_ssSel.col)}` : 'Клацніть комірку, щоб побачити її текст цілком';
  _ssEl('cell-size').textContent = _ssSel ? `${text.value.length} сим.` : '';
}

function _ssMove(dRow, dCol) {
  if (!_ssSel) return;
  const at = _ssCols.indexOf(_ssSel.col);
  const col = _ssCols[Math.min(_ssCols.length - 1, Math.max(0, at + dCol))];
  const row = Math.min(_ssRows.length - 1, Math.max(_ssStartRow, _ssSel.row + dRow));
  _ssSelect(row, col, { scroll: true });
}

function _ssOnKey(e) {
  if (!_ssSel || e.target.closest('textarea') || e.ctrlKey || e.metaKey || e.altKey) return;
  const step = { ArrowUp: [-1, 0], ArrowDown: [1, 0], ArrowLeft: [0, -1], ArrowRight: [0, 1], Tab: [0, e.shiftKey ? -1 : 1] }[e.key];
  if (step) { e.preventDefault(); _ssMove(...step); return; }
  if (e.key === 'Enter' || e.key === 'F2') {
    e.preventDefault();
    const td = _ssCellAt(_ssSel.row, _ssSel.col);
    if (td) _ssStartEditing(td);
  }
}

function _ssApplyLook() {
  const lines = Number(state.settings.table_row_lines) || 1;
  _ssRowH = 28 + (lines - 1) * 18;
  const box = _ssEl('table').parentElement;
  box.classList.toggle('ss-pin', state.settings.table_pin_header !== false);
  box.classList.toggle('ss-tall', lines > 1);
  box.style.setProperty('--ss-lines', lines);
  _ssEl('pin-check').checked = state.settings.table_pin_header !== false;
  _ssEl('row-lines').value = String(lines);
  const open = state.settings.table_cell_open !== false;
  _ssEl('cell').classList.toggle('hidden', !open);
  _ssEl('cell-toggle').classList.toggle('active', open);
  _ssEl('cell').style.height = (Number(state.settings.table_cell_height) || 110) + 'px';
}

// ── Вікно «Стовпці» ─────────────────────────────────────────

function showColumnsModal() {
  if (!_ssViewActive) return;
  _ssCommitEdit();
  _ssColsDraft = new Set(tableView(_ssCurrentEntry).hidden);
  _ssEl('cols-search').value = '';
  _ssRenderColumns();
  _ssEl('cols-overlay').classList.remove('hidden');
}

const hideColumnsModal = () => _ssEl('cols-overlay').classList.add('hidden');

function _ssRenderColumns() {
  const list = _ssEl('cols-list');
  const query = _ssEl('cols-search').value.trim().toLowerCase();
  list.innerHTML = '';
  for (let c = 0; c < _ssColCount; c++) {
    if (query && !_ssColName(c).toLowerCase().includes(query)) continue;
    const row = document.createElement('label');
    row.className = 'ss-col-row' + (_ssColsDraft.has(c) ? ' off' : '');
    const check = document.createElement('input');
    check.type = 'checkbox';
    check.checked = !_ssColsDraft.has(c);
    check.dataset.col = c;
    const span = (cls, text) => { const el = document.createElement('span'); el.className = cls; el.textContent = text; return el; };
    let sample = '';
    for (let r = _ssStartRow; r < Math.min(_ssRows.length, _ssStartRow + 200) && !sample; r++) sample = _ssRows[r][c] || '';
    row.append(check, span('ss-col-letter', _colLetter(c)), span('ss-col-name', _ssColName(c)), span('ss-col-sample', sample.slice(0, 120)));
    list.appendChild(row);
  }
  const shown = _ssColCount - _ssColsDraft.size;
  _ssEl('cols-info').textContent = `Показано ${shown} з ${_ssColCount}. Приховані стовпці лишаються у файлі на своїх місцях.`;
  _ssEl('cols-apply').disabled = shown === 0;
}

function _ssApplyColumns() {
  setTableView(_ssCurrentEntry, { hidden: [..._ssColsDraft].sort((a, b) => a - b) });
  hideColumnsModal();
  _rebuildSpreadsheetTable(_ssCurrentEntry, true);
  updateMeta();
  updateProgress();
}

// ── Події ───────────────────────────────────────────────────

function setupSpreadsheet() {
  const saveLook = (patch) => { Object.assign(state.settings, patch); saveSettings(state.settings); _ssApplyLook(); };
  _ssEl('header-check').addEventListener('change', (e) => {
    _ssCommitEdit();
    setTableView(_ssCurrentEntry, { header: e.target.checked });
    _ssSel = null;
    showSpreadsheetView(_ssCurrentEntry);
    updateMeta();
  });
  _ssEl('pin-check').addEventListener('change', (e) => saveLook({ table_pin_header: e.target.checked }));
  _ssEl('row-lines').addEventListener('change', (e) => {
    _ssCommitEdit();
    saveLook({ table_row_lines: Number(e.target.value) });
    _rebuildSpreadsheetTable(_ssCurrentEntry, true);
    if (_ssSel) _ssSelect(_ssSel.row, _ssSel.col, { scroll: true });
  });
  _ssEl('cell-toggle').addEventListener('click', () => { saveLook({ table_cell_open: state.settings.table_cell_open === false }); _ssVirtualRender(); });
  _ssEl('count').addEventListener('change', (e) => {
    setTableView(_ssCurrentEntry, { count: /^\d+$/.test(e.target.value) ? Number(e.target.value) : e.target.value });
    updateMeta();
    updateProgress();
  });

  _ssEl('cols-btn').addEventListener('click', showColumnsModal);
  for (const id of ['cols-close', 'cols-cancel']) _ssEl(id).addEventListener('click', hideColumnsModal);
  _ssEl('cols-overlay').addEventListener('mousedown', (e) => { if (e.target === e.currentTarget) hideColumnsModal(); });
  _ssEl('cols-search').addEventListener('input', _ssRenderColumns);
  _ssEl('cols-all').addEventListener('click', () => { _ssColsDraft.clear(); _ssRenderColumns(); });
  _ssEl('cols-apply').addEventListener('click', _ssApplyColumns);
  _ssEl('cols-list').addEventListener('change', (e) => {
    const col = Number(e.target.dataset.col);
    if (e.target.checked) _ssColsDraft.delete(col); else _ssColsDraft.add(col);
    e.target.closest('.ss-col-row').classList.toggle('off', !e.target.checked);
    const shown = _ssColCount - _ssColsDraft.size;
    _ssEl('cols-info').textContent = `Показано ${shown} з ${_ssColCount}. Приховані стовпці лишаються у файлі на своїх місцях.`;
    _ssEl('cols-apply').disabled = shown === 0;
  });

  const box = _ssEl('table').parentElement;
  box.addEventListener('scroll', _ssVirtualRender);
  box.addEventListener('keydown', _ssOnKey);
  new ResizeObserver(() => { if (_ssViewActive) _ssVirtualRender(); }).observe(box);
  const tbody = _ssEl('tbody');
  tbody.addEventListener('click', _onSsTbodyClick);
  tbody.addEventListener('dblclick', _onSsTbodyDblClick);
  // Підказка з повним текстом — лише там, де він не вліз
  tbody.addEventListener('mouseover', (e) => {
    const clip = e.target.closest('.ss-clip');
    if (clip) clip.title = clip.scrollWidth > clip.clientWidth || clip.scrollHeight > clip.clientHeight + 1 ? clip.textContent.slice(0, 1500) : '';
  });

  const text = _ssEl('cell-text');
  text.addEventListener('input', () => {
    _ssWriteCell(_ssSel.row, _ssSel.col, text.value);
    _ssEl('cell-size').textContent = `${text.value.length} сим.`;
  });
  text.addEventListener('focus', () => { _ssCommitEdit(); text.dataset.before = text.value; });
  text.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      e.preventDefault();
      text.value = text.dataset.before;
      text.dispatchEvent(new Event('input'));
      box.focus();
    } else if (e.key === 'Enter' && (e.ctrlKey || e.metaKey)) {
      e.preventDefault();
      _ssMove(1, 0);
      text.focus();
    }
  });
  _ssEl('cell-grip').addEventListener('pointerdown', (e) => {
    e.preventDefault();
    const grip = e.currentTarget, cell = _ssEl('cell');
    const from = e.clientY, height = cell.offsetHeight, max = _ssEl('table').closest('#spreadsheet-container').offsetHeight * 0.6;
    grip.setPointerCapture(e.pointerId);
    const move = (ev) => { cell.style.height = Math.round(Math.min(max, Math.max(72, height + from - ev.clientY))) + 'px'; };
    grip.addEventListener('pointermove', move);
    grip.addEventListener('lostpointercapture', () => {
      grip.removeEventListener('pointermove', move);
      state.settings.table_cell_height = cell.offsetHeight;
      saveSettings(state.settings);
    }, { once: true });
  });
}
