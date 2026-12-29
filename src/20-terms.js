// ═══════════════════════════════════════════════════════════
//  Аналіз перекладу → словник
//  Збирає пари «оригінал — переклад», рахує Rust (terms.rs).
// ═══════════════════════════════════════════════════════════

const termsUi = { terms: [], filter: 'all', original: '', running: false };
const TERMS_SHOWN = 400;
const termsEl = (id) => document.getElementById('terms-' + id);

function _originalPathFor() { return (state.settings.original_paths || {})[getTagsKey()] || ''; }

function showTermsModal() {
  if (!state.entries.length) { setStatus('Спершу відкрийте переклад'); return; }
  termsUi.original = _originalPathFor();
  termsUi.terms = [];
  const select = termsEl('dict');
  select.innerHTML = '';
  if (state.projectDictName) select.add(new Option(`Словник «${state.projectDictName}»`, 'project'));
  select.add(new Option('Глобальний словник', 'global'));
  termsEl('overlay').classList.remove('hidden');
  termsEl('modal').classList.remove('hidden');
  _renderTermsSource();
  _termsMessage('Програма порівняє оригінал із вашим перекладом і складе словник: як ви передаєте імена, назви й терміни. Усе рахується на цьому комп’ютері.');
}

function hideTermsModal() {
  termsEl('overlay').classList.add('hidden');
  termsEl('modal').classList.add('hidden');
}

function _termsMessage(text) {
  termsEl('results').classList.add('hidden');
  const el = termsEl('message');
  el.classList.remove('hidden');
  el.textContent = text;
  termsEl('add').disabled = true;
  termsEl('add').textContent = 'Додати до словника';
}

function _renderTermsSource() {
  termsEl('path').textContent = termsUi.original ? nodePath.basename(termsUi.original) : 'не вказано, беру з історії правок';
  termsEl('path').title = termsUi.original;
}

async function pickOriginal() {
  const start = termsUi.original || state.txtDirPath || state.filePath || state.entries[0]?.filePath || '';
  const path = await host.dialog(state.txtDirPath ? 'open-folder' : 'open-file', start);
  if (!path) return;
  if (normPath(path) === normPath(state.txtDirPath || state.filePath || state.entries[0].filePath || '')) {
    _termsMessage('Це сам переклад. Потрібна тека або файл з англійським оригіналом.');
    return;
  }
  termsUi.original = path;
  state.settings.original_paths = { ...state.settings.original_paths, [getTagsKey()]: path };
  saveSettings();
  _renderTermsSource();
  await runTermsAnalysis();
}

const _entryLines = (entry) => (Array.isArray(entry.text) ? entry.text : String(entry.text || '').split('\n'));

/** Рядки оригіналу за записами: { get(entry) → рядки або undefined }. */
async function _loadOriginalLines(path) {
  if (state.appMode === 'ishin') {
    const items = JSON.parse(await host.call('read_raw', { path }));
    if (!Array.isArray(items)) throw new Error('оригінал має бути таким самим JSON, як і переклад');
    const valid = items.filter(i => i && typeof i === 'object' && !Array.isArray(i));
    const byId = new Map(valid.filter(i => i.id != null).map(i => [String(i.id), i]));
    return (entry) => {
      const item = (entry.data.id != null && byId.get(String(entry.data.id))) || valid[entry.index];
      return item && [...toStrList(item.text), ...toStrList(item.speakers)];
    };
  }
  if (state.appMode === 'jojo') {
    const items = JSON.parse(await host.call('read_raw', { path }));
    if (!Array.isArray(items)) throw new Error('оригінал має бути таким самим JSON, як і переклад');
    const lines = items.map(i => String(i).replace(/\n/g, '\\n').replace(/\r/g, '\\r'));
    return () => lines;
  }
  const isBook = (p) => _SPREADSHEET_EXTS.includes(nodePath.extname(p).toLowerCase());
  const linesOf = async (file) => (isBook(file.path) ? (await _makeSpreadsheetEntry(file.path, 0)).text : file.lines);
  if (!fs.statSync(path).isDirectory()) {
    const file = isBook(path) ? { path } : { path, lines: (await host.readText(path)).lines };
    const lines = await linesOf(file);
    const name = nodePath.basename(path).toLowerCase();
    return (entry) => (state.entries.length === 1 || nodePath.basename(entry.file).toLowerCase() === name ? lines : undefined);
  }
  const files = await host.call('load_dir', { req: { path, exts: getOtherExtensions(), delimiters: {} } });
  const slash = (s) => s.replace(/\\/g, '/').toLowerCase();
  const byRel = new Map(), byName = new Map();
  for (const file of files) {
    if (file.error) continue;
    const lines = await linesOf(file);
    const name = nodePath.basename(file.rel).toLowerCase();
    byRel.set(slash(file.rel), lines);
    byName.set(name, byName.has(name) ? null : lines); // однакові імена в різних теках — не вгадуємо
  }
  return (entry) => byRel.get(slash(entry.file)) || byName.get(nodePath.basename(entry.file).toLowerCase()) || undefined;
}

async function collectTranslationPairs(originalPath) {
  const originalOf = originalPath ? await _loadOriginalLines(originalPath) : null;
  const pairs = [];
  const skipped = [];
  for (const entry of state.entries) {
    const target = [..._entryLines(entry), ...(entry.speakers || [])];
    const zip = (source) => { for (let i = 0; i < target.length; i++) if (source[i] && target[i]) pairs.push([source[i], target[i]]); };
    const source = originalOf?.(entry);
    if (source) {
      if (source.length === target.length) { zip(source); continue; }
      skipped.push(entry.file); // рядки зсунуті — пари були б хибні
    } else if (originalOf) skipped.push(entry.file);
    // Без оригіналу допомагає історія: там лежить текст до першої правки
    const first = getEntryHistory(entry)[0];
    const past = first ? [...(Array.isArray(first.oldText) ? first.oldText : String(first.oldText || '').split('\n')), ...(first.oldSp || entry.speakers || [])] : null;
    for (const lines of [past, [...(Array.isArray(entry.originalText) ? entry.originalText : String(entry.originalText || '').split('\n')), ...(entry.originalSpeakers || [])]]) {
      if (lines && lines.length === target.length) zip(lines);
    }
  }
  return { pairs, skipped };
}

async function runTermsAnalysis() {
  if (termsUi.running) return;
  termsUi.running = true;
  termsEl('run').disabled = true;
  _termsMessage('Аналізую…');
  try {
    if (state.currentIndex >= 0 && editorDirty()) await applyChanges();
    const { pairs, skipped } = await collectTranslationPairs(termsUi.original);
    const report = await host.call('analyze_translation', { pairs, minCount: 3 });
    const lost = skipped.length ? ` Пропущено файлів: ${skipped.length} (немає оригіналу або інша кількість рядків).` : '';
    if (report.terms.length === 0) {
      _termsMessage((report.pairs === 0
        ? (termsUi.original ? 'Не знайшов жодної пари рядків «оригінал — переклад». Перевірте, чи це оригінал саме цього перекладу.'
          : 'В історії правок ще немає перекладених рядків. Вкажіть теку або файл з англійським оригіналом.')
        : `Порівняв рядків: ${report.pairs}, але повторюваних імен і термінів ще замало.`) + lost);
      return;
    }
    termsUi.terms = report.terms.map(t => {
      const known = state.glossary[t.source] ?? state.glossary[t.source.toLowerCase()];
      const same = known !== undefined && known.toLowerCase() === t.target.toLowerCase();
      return { ...t, known, same, checked: t.sure && known === undefined };
    });
    termsUi.filter = 'all';
    termsEl('search').value = '';
    termsEl('summary').textContent = `Порівняно рядків: ${report.pairs.toLocaleString('uk')}.${lost}`;
    termsEl('summary').title = skipped.slice(0, 40).join('\n');
    termsEl('message').classList.add('hidden');
    termsEl('results').classList.remove('hidden');
    renderTerms();
  } catch (e) {
    logError('runTermsAnalysis', e);
    _termsMessage('Не вдалося проаналізувати: ' + e.message);
  } finally {
    termsUi.running = false;
    termsEl('run').disabled = false;
  }
}

const TERM_FILTERS = {
  all: () => true,
  names: (t) => t.name,
  terms: (t) => !t.name,
  mixed: (t) => t.variants.length > 0,
};

function renderTerms() {
  for (const btn of document.querySelectorAll('#terms-filters .sf-btn')) {
    const kind = btn.dataset.kind;
    btn.classList.toggle('active', kind === termsUi.filter);
    btn.querySelector('span').textContent = termsUi.terms.filter(TERM_FILTERS[kind]).length;
  }
  const query = termsEl('search').value.trim().toLowerCase();
  const list = termsUi.terms.filter(t => TERM_FILTERS[termsUi.filter](t) && (!query || (t.source + '\n' + t.target).toLowerCase().includes(query)));
  const box = termsEl('list');
  box.replaceChildren(...list.slice(0, TERMS_SHOWN).map(_termRow));
  if (list.length > TERMS_SHOWN) {
    const more = document.createElement('div');
    more.className = 'terms-more';
    more.textContent = `Показано ${TERMS_SHOWN} із ${list.length}. Скористайтеся пошуком, щоб побачити решту.`;
    box.appendChild(more);
  }
  _updateTermsCount();
}

function _updateTermsCount() {
  const n = termsUi.terms.filter(t => t.checked && t.target.trim()).length;
  termsEl('add').disabled = n === 0;
  termsEl('add').textContent = n ? `Додати до словника: ${n}` : 'Додати до словника';
}

function _termRow(term) {
  const row = document.createElement('div');
  row.className = 'term-row';
  row.innerHTML = '<input type="checkbox"><span class="term-source"></span><input type="text" spellcheck="false">' +
    '<span class="term-notes"></span><span class="term-count"></span><div class="term-example"></div>';
  const [check, source, target, notes, count, example] = row.children;
  check.checked = term.checked;
  check.setAttribute('aria-label', `Додати ${term.source}`);
  check.addEventListener('change', () => { term.checked = check.checked; _updateTermsCount(); });
  source.textContent = term.source;
  target.value = term.target;
  target.setAttribute('aria-label', `Переклад для ${term.source}`);
  const choose = (value) => { term.target = value; term.checked = check.checked = true; _updateTermsCount(); };
  target.addEventListener('input', () => choose(target.value));
  const chip = (text, cls, title, value) => {
    const el = document.createElement(value ? 'button' : 'span');
    el.className = 'term-chip ' + cls;
    el.textContent = text;
    el.title = title;
    if (value) el.addEventListener('click', () => { target.value = value; choose(value); });
    notes.appendChild(el);
  };
  for (const v of term.variants) chip(`${v.text} ×${v.count}`, 'term-variant', 'Ви перекладали й так. Натисніть, щоб узяти цей варіант', v.text);
  if (term.same) chip('уже в словнику', 'term-known', '');
  else if (term.known !== undefined) chip(`у словнику: ${term.known}`, 'term-conflict', 'Натисніть, щоб узяти переклад зі словника', term.known);
  count.textContent = `${term.hits} із ${term.count}`;
  count.title = `Перекладено так у ${term.hits} рядках із ${term.count}, де є «${term.source}»`;
  example.textContent = `${term.example[0]}  →  ${term.example[1]}`;
  example.title = example.textContent;
  return row;
}

function addTermsToGlossary() {
  const which = termsEl('dict').value;
  const dict = which === 'project' ? state.projectGlossary : state.globalGlossary;
  const chosen = termsUi.terms.filter(t => t.checked && t.target.trim());
  for (const t of chosen) dict[t.source] = t.target.trim();
  saveGlossary(which);
  updateHighlights();
  hideTermsModal();
  setStatus(`Додано до словника «${which === 'project' ? state.projectDictName : 'Глобальний'}»: ${chosen.length}`);
}

function setupTerms() {
  document.getElementById('tb-analyze').addEventListener('click', showTermsModal);
  document.getElementById('tb-glossary').addEventListener('click', () => showGlossaryModal());
  document.getElementById('gloss-analyze').addEventListener('click', () => { hideGlossaryModal(); showTermsModal(); });
  termsEl('close').addEventListener('click', hideTermsModal);
  termsEl('cancel').addEventListener('click', hideTermsModal);
  termsEl('pick').addEventListener('click', () => pickOriginal().catch(e => _termsMessage(e.message)));
  termsEl('run').addEventListener('click', runTermsAnalysis);
  termsEl('add').addEventListener('click', addTermsToGlossary);
  termsEl('search').addEventListener('input', renderTerms);
  termsEl('all').addEventListener('click', () => {
    const query = termsEl('search').value.trim().toLowerCase();
    const list = termsUi.terms.filter(t => !t.same && TERM_FILTERS[termsUi.filter](t) && (!query || (t.source + '\n' + t.target).toLowerCase().includes(query)));
    const on = list.some(t => !t.checked);
    for (const t of list) t.checked = on;
    renderTerms();
  });
  termsEl('filters').addEventListener('click', (e) => {
    const btn = e.target.closest('.sf-btn');
    if (btn) { termsUi.filter = btn.dataset.kind; renderTerms(); }
  });
}
