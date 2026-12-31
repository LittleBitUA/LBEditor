// ═══════════════════════════════════════════════════════════
//  Повернення файлу з теки backup
// ═══════════════════════════════════════════════════════════

/** Файл на диску, якому належить поточний запис. */
function currentFilePath() {
  if (state.appMode !== 'other') return state.filePath;
  return state.entries[state.currentIndex]?.filePath || '';
}

function listBackups(filePath) {
  const dir = nodePath.join(nodePath.dirname(filePath), 'backup');
  if (!fs.existsSync(dir)) return [];
  const ext = nodePath.extname(filePath), base = nodePath.basename(filePath, ext);
  return backupsOf(dir, base, ext).reverse().map(name => ({ path: nodePath.join(dir, name), date: backupDate(name, base, ext) }));
}

function backupLabel(date) {
  return date.toLocaleString('uk-UA', { day: 'numeric', month: 'long', year: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

function showBackupsModal() {
  const filePath = currentFilePath();
  if (!filePath) { showInfo('Повернути з копії', 'Спершу відкрийте файл.'); return; }
  let copies;
  try { copies = listBackups(filePath); } catch (e) { showInfo('Не вдалося прочитати копії', e.message); return; }

  document.getElementById('backups-file').textContent = nodePath.basename(filePath);
  const list = document.getElementById('backups-list'), empty = document.getElementById('backups-empty');
  list.classList.toggle('hidden', !copies.length);
  empty.classList.toggle('hidden', !!copies.length);
  empty.textContent = state.settings.backup_on_save
    ? 'Копій цього файлу ще немає. Перша з’явиться, коли ви його збережете.'
    : 'Копій цього файлу немає. Увімкніть їх у «Налаштування → Збереження».';
  list.replaceChildren(...copies.map(copy => {
    const row = document.createElement('div');
    row.className = 'hist-row';
    row.innerHTML = '<span class="hist-preview"></span><span class="hist-actions"><button class="hist-btn">Порівняти</button><button class="hist-btn hist-rollback">Повернути</button></span>';
    row.firstChild.textContent = backupLabel(copy.date);
    const [compare, restore] = row.querySelectorAll('button');
    compare.onclick = () => compareBackup(filePath, copy);
    restore.onclick = () => restoreBackup(filePath, copy);
    return row;
  }));
  document.getElementById('backups-overlay').classList.remove('hidden');
  document.getElementById('backups-modal').classList.remove('hidden');
}

function hideBackupsModal() {
  document.getElementById('backups-overlay').classList.add('hidden');
  document.getElementById('backups-modal').classList.add('hidden');
}

async function fileAsText(path) {
  if (!_SPREADSHEET_EXTS.includes(nodePath.extname(path).toLowerCase())) return (await host.readText(path)).lines.join('\n');
  const book = await _makeSpreadsheetEntry(path, 0);
  return book._xlsxSheetNames.map(n => `[${n}]\n` + (book._xlsxSheets ? book._xlsxSheets[n] : book.text).join('\n')).join('\n');
}

async function compareBackup(filePath, copy) {
  try {
    const [now, then] = await Promise.all([fileAsText(filePath), fileAsText(copy.path)]);
    showDiffModal(now, then, 'Копія: ' + backupLabel(copy.date), { old: 'Зараз у файлі', new: 'У копії' });
  } catch (e) {
    showInfo('Не вдалося порівняти', e.message);
  }
}

async function restoreBackup(filePath, copy) {
  const whole = state.appMode !== 'other';
  const idx = state.currentIndex, entry = state.entries[idx];
  const unsaved = editorDirty() || (whole ? state.entries.some(e => e.dirty) : entry.dirty);
  if (unsaved && (await ask('Повернути копію?', 'Незбережені правки в цьому файлі зникнуть.', [
    { label: 'Скасувати', value: null, primary: true }, { label: 'Повернути копію', value: 'y' },
  ])) !== 'y') return;

  // Інакше автозбереження встигло б записати старий текст поверх поверненого
  stopAutosave();
  try {
    // Час у назві копії — до секунди: чекаємо вільної, щоб теперішній файл теж зберігся
    while (fs.existsSync(backupTarget(filePath))) await new Promise(r => setTimeout(r, 100));
    const keep = backupTarget(filePath), ext = nodePath.extname(filePath);
    await host.restoreFile(copy.path, filePath, keep);
    pruneBackups(nodePath.dirname(keep), nodePath.basename(filePath, ext), ext);

    if (whole) {
      state.entries.forEach(e => e.markSaved());
      saveSession();
      await (state.appMode === 'jojo' ? loadJoJoJson(filePath) : loadJson(filePath));
    } else {
      const fresh = entry._isSpreadsheet
        ? await _makeSpreadsheetEntry(filePath, idx)
        : _makeTextEntry(filePath, await host.readText(filePath, entry._csvDelim), idx);
      fresh.file = entry.file;
      state.entries[idx] = fresh;
      _navHintsCache.delete(idx);
      invalidateDupMap();
      refreshList();
      selectEntryByIndex(idx);
      updateProgress();
    }
    _dropRecoveryIfSaved();
    hideBackupsModal();
    setStatus(`Повернуто копію від ${backupLabel(copy.date)}. Попередній файл теж у копіях.`);
  } catch (e) {
    logError('restoreBackup:' + filePath, e);
    showInfo('Не вдалося повернути копію', e.message);
  } finally {
    if (state.settings.autosave_enabled) startAutosave(state.settings.autosave_interval);
  }
}

function setupBackupsPanel() {
  for (const id of ['backups-close', 'backups-close-btn']) document.getElementById(id).addEventListener('click', hideBackupsModal);
  document.getElementById('backups-overlay').addEventListener('click', (e) => { if (e.target.id === 'backups-overlay') hideBackupsModal(); });
}
