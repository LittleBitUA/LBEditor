'use strict';
// Наскрізний тест у справжньому вікні: node test/e2e.js
// Потрібна налагоджувальна збірка: cargo build --features custom-protocol
const fs = require('fs'), os = require('os'), path = require('path');
const { spawn } = require('child_process');
const XLSX = require(path.join(process.env.LB_NODE_MODULES || path.join(__dirname, '../node_modules'), 'xlsx'));

const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'lb-e2e-')));
const p = (...a) => path.join(dir, ...a);
fs.mkdirSync(p('тека/sub'), { recursive: true });
fs.writeFileSync(p('тека/a.txt'), 'Kiryu went home\r\nПривіт\r\n');
fs.writeFileSync(p('тека/sub/b.csv'), 'id;text\n1;"one;two"\n');
fs.writeFileSync(p('тека/l.txt'), Buffer.from('caf\xe9\n', 'latin1'));
fs.writeFileSync(p('тека/s.srt'), '1\n00:00:01,000 --> 00:00:02,000\nHello\n\n2\n00:00:03,000 --> 00:00:04,000\nBye\n');
fs.writeFileSync(p('dlg.json'), JSON.stringify([{ id: 1, file: 'x', text: ['Hello'], speakers: ['Kiryu'], n: 1.5 }, { id: 2, file: 'y', text: ['World', 'fight'], speakers: ['sys_a'] }], null, 2));
fs.writeFileSync(p('jojo.json'), JSON.stringify(['one\ntwo', 'three']));
fs.mkdirSync(p('ще'));
fs.writeFileSync(p('ще/t.csv'), 'id,en,ua,note\n1,Hello there,"Привіт\nусім",x\n2,"a, ""b""",Бувай,\n3,Bye,Па,z\n');
fs.writeFileSync(p('ще/m.json'), '{\n    "langs": ["PLAY", "\\u0050LAY", "GRAJ"],\n    "rows": [ {"t": "OK"}, {"t": "OK"} ]\n}\n');
fs.writeFileSync(p('ще/x.xml'), '<r><s>OK</s><s>OK</s></r>\n');
fs.writeFileSync(p('ще/r.txt'), 'id=1\r\ntext={перша\r\nдруга}\r\nid=2\r\ntext={третя}\r\n');
fs.mkdirSync(p('en')); fs.mkdirSync(p('ua'));
const talk = Array.from({ length: 12 }, (_, i) => [[`Where is Kiryu now, number ${i}?`, `Де зараз Кірю, номер ${i}?`], [`I saw Majima at door ${i}.`, `Я бачив Маджіму біля дверей ${i}.`], ['Kiryu and Majima left.', 'Кірю та Маджіма пішли.']][i % 3]);
fs.writeFileSync(p('en/a.txt'), talk.map(t => t[0]).join('\n')); fs.writeFileSync(p('ua/a.txt'), talk.map(t => t[1]).join('\n'));
const wb = XLSX.utils.book_new();
XLSX.utils.book_append_sheet(wb, XLSX.utils.aoa_to_sheet([['k', 'v'], ['a', 'text'], ['b', 'два\nрядки']]), 'Один');
XLSX.utils.book_append_sheet(wb, XLSX.utils.aoa_to_sheet([['z', 5]]), 'Два');
XLSX.writeFile(wb, p('книга.xlsx'));
fs.writeFileSync(p('p.lbproj'), JSON.stringify({ version: 1, appMode: 'other', files: [{ filePath: p('книга.xlsx') }], currentIndex: 0 }));

const body = async (T, dir) => {
  const p = (x) => nodePath.join(dir, x), wait = (ms) => new Promise(r => setTimeout(r, ms));
  const until = async (f, what) => { for (let i = 0; i < 100; i++) { if (f()) return; await wait(50); } throw new Error('не дочекались: ' + what); };
  const text = () => _monacoFlat.getValue();
  const { check, step, note } = T;

  await step('запуск', async () => {
    await until(() => state.spellCheckReady, 'словник');
    check(isWelcomeVisible(), 'вітальний екран видно');
  });
  await step('тека', async () => {
    await loadTxtDirectory(p('тека'));
    check(state.entries.map(e => e.file.replace(/\\/g, '/')).join() === 'a.txt,l.txt,s.srt,sub/b.csv', 'порядок: ' + state.entries.map(e => e.file));
    check(state.entries[1]._encoding === 'latin1' && state.entries[3]._csvDelim === ';', 'кодування й роздільник');
    await until(() => _navHintsCache.get(0)?.names.includes('Kiryu'), 'підказка глосарію');
  });
  await step('підсвітка', async () => {
    state.settings.spellcheck_enabled = true;
    selectEntryByIndex(0);
    _monacoFlat.setValue('Kiryu каже превіт');
    await until(() => _monaco.editor.getModelMarkers({ owner: 'spellcheck' }).length === 1, 'помилка орфографії');
    check(_glossRangesForHover[0]?.text === 'Kiryu', 'термін');
  });
  await step('правка й збереження', async () => {
    _monacoFlat.setValue('Кірю пішов\nПривіт 🦔');
    await saveFile();
    check(!state.entries[0].dirty, 'збережено');
    selectEntryByIndex(1);
    _monacoFlat.setValue('кава');
    await saveFile();
    check(state.entries[1]._encoding === 'utf-8', 'latin1 → utf-8');
    document.querySelectorAll('.modal-overlay:not(.hidden)').forEach(e => e.classList.add('hidden'));
  });
  await step('правка під час запису лишається незбереженою', async () => {
    const e = state.entries[0];
    e.applyChanges(['перша']);
    const saving = saveTxtSingleEntry(e);
    e.applyChanges(['друга']);
    await saving;
    check(e.dirty && e.originalText[0] === 'перша', 'стан ' + e.dirty);
    await saveTxtSingleEntry(e);
  });
  await step('резервна копія перед збереженням', async () => {
    const dir = p('тека/backup'), e = state.entries[0], ls = (re) => fs.readdirSync(dir).filter(n => re.test(n));
    check(state.settings.backup_on_save === true, 'типово вимкнено');
    for (const n of fs.readdirSync(dir)) fs.unlinkSync(nodePath.join(dir, n));
    const before = fs.readFileSync(e.filePath);
    selectEntryByIndex(0); _monacoFlat.setValue('нова версія'); await saveFile();
    const made = ls(/^a-/);
    check(made.length === 1 && fs.readFileSync(nodePath.join(dir, made[0])) === before, 'Ctrl+S: ' + made);
    await wait(1100); e.applyChanges(['авто']); await saveTxtFiles(true);
    check(!e.dirty && ls(/^a-/).length === 1, 'автозбереження витісняє копії: ' + ls(/^a-/));
    for (let i = 10; i < 25; i++) fs.writeFileSync(nodePath.join(dir, `a-2020-01-01-00-00-${i}.txt`), 'x');
    fs.writeFileSync(nodePath.join(dir, 'a-b-2020-01-01-00-00-00.txt'), 'чужа');
    e.applyChanges(['ще раз']); await saveAll();
    check(ls(/^a-2/).length === 10 && ls(/^a-b-/).length === 1, 'зайві копії: ' + fs.readdirSync(dir));

    const file = JSON.parse(JSON.stringify(state.settings));
    const load = (s) => { fs.writeFileSync(SETTINGS_FILE, JSON.stringify(s)); return loadSettings(); };
    const kept = fs.existsSync(SETTINGS_FILE) ? fs.readFileSync(SETTINGS_FILE) : null;
    check(load({ ...file, ui_version: 2, backup_on_save: false }).backup_on_save === true, 'старі налаштування');
    check(load({ ...file, backup_on_save: false }).backup_on_save === false, 'вимкнене вручну має лишитися');
    if (kept === null) fs.unlinkSync(SETTINGS_FILE); else fs.writeFileSync(SETTINGS_FILE, kept);
  });
  await step('повернення з копії', async () => {
    const shown = (id) => !document.getElementById(id).classList.contains('hidden');
    const rows = () => [...document.querySelectorAll('#backups-list .hist-row')];
    const press = (row, i) => row.querySelectorAll('button')[i].click();
    const esc = () => document.body.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
    const file = state.entries[0].filePath;
    selectEntryByIndex(0); _monacoFlat.setValue('добра версія'); await saveFile();
    await wait(1100); _monacoFlat.setValue('зіпсована'); await saveFile();
    showBackupsModal();
    check(shown('backups-overlay') && rows().length === 10, 'копій: ' + rows().length);
    press(rows()[0], 0); await until(() => shown('diff-overlay'), 'порівняння');
    const diff = document.getElementById('diff-content').textContent, box = document.getElementById('diff-modal').getBoundingClientRect();
    check(diff.includes('-зіпсована') && diff.includes('+добра версія'), 'порівняння: ' + diff);
    check(document.elementFromPoint(box.left + box.width / 2, box.top + 20).closest('#diff-modal'), 'порівняння під вікном копій');
    esc(); check(!shown('diff-overlay') && shown('backups-overlay'), 'Esc закрив не те');

    _monacoFlat.setValue('ще не збережене');
    press(rows()[0], 1); await until(() => shown('modal-overlay'), 'запитання'); esc(); await wait(50);
    check(text() === 'ще не збережене' && fs.readFileSync(file) === 'зіпсована\n', 'скасування змінило файл');
    press(rows()[0], 1); await until(() => shown('modal-overlay'), 'запитання');
    [...document.querySelectorAll('#modal-overlay button')].find(b => b.textContent === 'Повернути копію').click();
    await until(() => dom.statusText.textContent.startsWith('Повернуто копію'), 'повернення');
    check(fs.readFileSync(file) === 'добра версія\n' && text() === 'добра версія' && !state.entries[0].dirty && !editorDirty(), 'текст: ' + text());
    check(state.entries[0].file === 'a.txt' && !shown('backups-overlay'), 'запис після повернення');
    check(fs.readFileSync(listBackups(file)[0].path) === 'зіпсована\n', 'попередній файл не збережено');

    // Найстаріша копія повертається, хоча нова копія витісняє саме її
    await restoreBackup(file, listBackups(file).pop());
    check(text() === 'x' && listBackups(file).length === 10, 'найстаріша: ' + text());

    const failing = restoreBackup(file, { path: p('нема.txt'), date: new Date() });
    await until(() => shown('info-overlay'), 'помилка повернення');
    check(fs.readFileSync(file) === 'x', 'файл змінено після помилки'); _closeInfo(); await failing;
    const log = nodePath.join(host.env.dataDir, 'editor_errors.log'); if (fs.existsSync(log)) fs.unlinkSync(log);
  });
  await step('збереження не мовчить', async () => {
    const e = state.entries[0], real = e.filePath, status = () => dom.statusText.textContent;
    const shown = (id) => !document.getElementById(id).classList.contains('hidden');
    const esc = () => document.body.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
    const ctrlS = () => document.body.dispatchEvent(new KeyboardEvent('keydown', { key: 's', code: 'KeyS', ctrlKey: true, bubbles: true }));
    selectEntryByIndex(0);
    setStatus(''); ctrlS(); await until(() => status() === 'Змін немає', 'статус без змін');
    setStatus(''); await saveAll(); check(status() === 'Змін немає', 'зберегти все без змін: ' + status());

    e.filePath = p('нема такої теки/a.txt');
    _monacoFlat.setValue('незбережене'); writeRecoveryFile();
    for (const save of [saveFile, saveAll]) {
      const saving = save();
      await until(() => shown('info-overlay'), 'вікно з помилкою');
      const said = document.getElementById('info-text').textContent;
      check(said.includes('нема такої теки') && said.includes('Зміни лишилися'), 'текст помилки: ' + said);
      esc(); await saving;
      check(!shown('info-overlay') && e.dirty && text() === 'незбережене', 'правка загубилася');
      check(status().includes('збережено') && status().includes('⚠'), 'статус помилки: ' + status());
      check(fs.existsSync(RECOVERY_FILE), 'файл відновлення видалено');
    }
    await saveTxtFiles(true);
    check(!shown('info-overlay') && status().includes('не збережено: 1'), 'автозбереження: ' + status());

    // Esc на запитанні не блокує подальші «Відкрити» і «Зберегти як…»
    const opening = openTxtDirectory();
    await until(() => shown('modal-overlay'), 'запитання про незбережене');
    esc(); await opening;
    check(!_dialogBusy && e.dirty, 'вікна заблоковано після Esc');

    e.filePath = real; ctrlS();
    await until(() => !e.dirty, 'збереження після виправлення');
    await until(() => status().startsWith('Збережено: a.txt'), 'статус: ' + status());
    check(fs.readFileSync(real) === 'незбережене\n', 'файл на диску');
    const log = nodePath.join(host.env.dataDir, 'editor_errors.log');
    check(fs.readFileSync(log).includes('[save]'), 'помилки немає в журналі'); fs.unlinkSync(log);
  });
  await step('нижня смуга прокрутки', async () => {
    selectEntryByIndex(0);
    const before = text();
    _monacoFlat.setValue('довгий рядок '.repeat(300));
    await until(() => document.querySelector('#flat-monaco .scrollbar.horizontal.visible'), 'смуга прокрутки');
    for (const theme of ['glass', 'dark']) {
      applyTheme(theme); await wait(150);
      const box = document.getElementById('flat-monaco'), slider = box.querySelector('.scrollbar.horizontal > .slider');
      const b = box.getBoundingClientRect(), r = slider.getBoundingClientRect();
      check(r.height >= 10 && r.width >= 20 && r.bottom <= b.bottom, theme + ': смугу обрізано, ' + r.bottom + ' > ' + b.bottom);
      const top = document.elementFromPoint(r.left + r.width / 2, r.top + r.height / 2);
      check(top === slider, theme + ': смугу перекриває ' + (top && (top.id + '.' + top.className)));
      check(getComputedStyle(slider.parentElement).opacity === '1', theme + ': смуга прозора');
    }
    applyTheme('glass'); _monacoFlat.setValue(before);
  });
  await step('пошук, статистика, часті слова, порівняння', async () => {
    dom.searchInput.value = 'bye'; refreshList();
    check(_filteredEntries.length === 1, 'пошук'); dom.searchInput.value = ''; refreshList();
    check((await calculateExtendedStats()).totalEntries === 4, 'статистика');
    await scanFrequentWords();
    check(!document.getElementById('freq-result').textContent.includes('Помилка'), 'часті слова');
    await showCompareModal(0, 1);
    check(document.querySelectorAll('.compare-char-del').length > 0, 'порівняння'); hideCompareModal();
  });
  await step('теги пишуться', async () => {
    state.entryTags[getEntryTagKey(state.entries[0])] = { tag: 'edited' }; saveEntryTags();
    await host.flush(); loadEntryTags();
    check(getEntryTagData(state.entries[0]).tag === 'edited', 'тег');
  });
  await step('таблиця для .txt', async () => {
    state.settings.parse_keys = [{ name: 'k', pattern: '^(.+)$', textGroup: 1, color: '#fff' }];
    selectEntryByIndex(0); showTableView();
    check(_tableEntries.length === 1, 'рядки таблиці ' + _tableEntries.length);
    _tableEntries[0].translation = 'третя'; applyTableTranslationsToEntry(); hideTableView();
    check(text() === 'третя', 'редактор: ' + text());
    await saveFile();
  });
  await step('JSON', async () => {
    await loadJson(p('dlg.json'));
    check(state.appMode === 'ishin' && state.entries.length === 2, 'записи');
    selectEntryByIndex(1); _monacoFlat.setValue('Світ\nбій'); await saveFile();
    check(!state.entries[1].dirty, 'збережено');
    await restoreBackup(state.filePath, listBackups(state.filePath)[0]);
    check(state.entries.length === 2 && state.currentIndex === 1 && text().includes('World'), 'повернення JSON: ' + text());
    _monacoFlat.setValue('Світ\nбій'); await saveFile();
  });
  await step('JoJo', async () => { await loadJoJoJson(p('jojo.json')); _monacoFlat.setValue(text().replace('three', 'три')); await saveFile(); });
  await step('xlsx з проєкту', async () => {
    await openProjectFromPath(p('p.lbproj'));
    await until(() => state.entries[0]?._isSpreadsheet, 'книга');
    const e = state.entries[0];
    check(e.text.length === 3 && _ssRows[2][1] === 'два\nрядки', 'перенос у комірці: ' + JSON.stringify(e.text));
    selectEntryByIndex(0);
    _ssStartEditing(_ssCellAt(1, 1)); _ssEditingCell.input.value = 'текст';
    await saveFile();
    const saved = listBackups(p('книга.xlsx'))[0];
    await compareBackup(p('книга.xlsx'), saved);
    check(document.getElementById('diff-content').textContent.includes('-a,текст'), 'порівняння книг'); hideDiffModal();
    await restoreBackup(p('книга.xlsx'), saved);
    check(state.entries[0].text[1] === 'a,text', 'повернення книги: ' + state.entries[0].text);
    _ssStartEditing(_ssCellAt(1, 1)); _ssEditingCell.input.value = 'текст'; await saveFile();
    const back = await _makeSpreadsheetEntry(p('книга.xlsx'), 0);
    check(back.text.join('|') === 'k,v|a,текст|b,"два\nрядки"' && back._xlsxSheets['Два'][0] === 'z,5', 'книга після запису: ' + JSON.stringify(back.text));
  });
  await step('«Зберегти як…» пише справжню книгу', async () => {
    const e = state.entries[0], real = host.dialog, shown = (id) => !document.getElementById(id).classList.contains('hidden');
    const saveAs = (to) => { host.dialog = async () => to; return saveFileAs(); };
    try {
      await saveAs(p('копія.xlsx'));
      const copy = await _makeSpreadsheetEntry(p('копія.xlsx'), 0);
      check(copy.text.join('|') === e.text.join('|') && copy._xlsxSheets['Два'][0] === 'z,5', 'копія книги: ' + JSON.stringify(copy.text));
      await saveAs(p('аркуш.csv'));
      check(fs.readFileSync(p('аркуш.csv')).startsWith('k,v\na,текст'), 'csv з книги');
      check(dom.statusText.textContent.includes('лише аркуш «Один»'), 'статус: ' + dom.statusText.textContent);
      await loadTxtDirectory(p('тека'));
      selectEntryByIndex(0);
      const saving = saveAs(p('текст.xlsx'));
      await until(() => shown('info-overlay'), 'відмова для тексту'); _closeInfo(); await saving;
      check(!fs.existsSync(p('текст.xlsx')), 'текст записано в .xlsx');
    } finally { host.dialog = real; }
  });
  await step('закриття питає про надруковане', async () => {
    selectEntryByIndex(0);
    const e = state.entries[0], old = text(), asked = () => !document.getElementById('modal-overlay').classList.contains('hidden');
    const answer = async (label) => {
      const asking = confirmDiscardAll();
      await until(asked, 'запитання');
      const button = [...document.querySelectorAll('#modal-overlay button')].find(b => b.textContent === label);
      check(button, 'немає кнопки ' + label); button.click();
      return asking;
    };
    check(await confirmDiscardAll() === true && !asked(), 'питає без змін');
    _monacoFlat.setValue('надруковане');
    check(!e.dirty && await answer('Скасувати') === false && text() === 'надруковане', 'скасувати');
    check(await answer('Не зберігати') === true && fs.readFileSync(e.filePath) !== 'надруковане\n', 'не зберігати');
    check(await answer('Зберегти') === true && fs.readFileSync(e.filePath) === 'надруковане\n', 'зберегти');

    const real = e.filePath, said = () => document.getElementById('power-warning-saved').textContent;
    e.filePath = p('нема такої теки/a.txt'); _monacoFlat.setValue('ще');
    await triggerPowerWarning(new Date());
    check(said().startsWith('Не всі'), 'світло, не збережено: ' + said());
    const log = nodePath.join(host.env.dataDir, 'editor_errors.log');
    if (fs.existsSync(log)) fs.unlinkSync(log);
    e.filePath = real;
    await triggerPowerWarning(new Date());
    check(said().startsWith('Усе збережено') && fs.readFileSync(real) === 'ще\n', 'світло, збережено: ' + said());
    dismissPowerWarning();
    _monacoFlat.setValue(old); await saveFile();
  });
  await step('число й слово', async () => {
    const said = [0, 1, 2, 5, 11, 12, 21, 22, 111, 114].map(n => plural(n, 'файл', 'файли', 'файлів')).join();
    check(said === '0 файлів,1 файл,2 файли,5 файлів,11 файлів,12 файлів,21 файл,22 файли,111 файлів,114 файлів', said);
  });
  await step('таблиця: стовпці, закріплення, комірка, підрахунок', async () => {
    state.settings.other_extensions += ' .xml';
    await loadTxtDirectory(p('ще'));
    const i = state.entries.findIndex(e => e.file === 't.csv'), e = state.entries[i];
    selectEntryByIndex(i);
    const words = () => parseInt(document.getElementById('meta-words').textContent, 10);
    check(words() === 14, 'слів у всій таблиці: ' + words());
    showSchemaModal(); // для таблиці це вікно стовпців
    check(!document.getElementById('ss-cols-overlay').classList.contains('hidden'), 'вікно стовпців');
    for (const c of [0, 1]) document.querySelector(`#ss-cols-list [data-col="${c}"]`).click();
    document.getElementById('ss-cols-apply').click();
    check([...document.querySelectorAll('#ss-thead th')].map(t => t.textContent).join() === ',ua,note', 'видимі стовпці');
    check(words() === 6 && !e.dirty, 'слів у видимих: ' + words());
    const count = (v) => { const s = document.getElementById('ss-count'); s.value = v; s.dispatchEvent(new Event('change')); return words(); };
    check(count('all') === 14 && count('1') === 5, 'підрахунок усього файлу і стовпця');
    count('selected'); _ssCellAt(1, 2).click(); check(words() === 4, 'виділений стовпець: ' + words()); count('visible');
    const pane = document.getElementById('ss-cell-text');
    check(pane.value === 'Привіт\nусім', 'панель комірки: ' + pane.value);
    _ssStartEditing(_ssCellAt(1, 2)); _ssCommitEdit(); check(!e.dirty, 'перегляд комірки змінив файл');
    _monacoFlat.setValue('чужий текст');
    pane.value = 'Вітаю\nвас, усіх'; pane.dispatchEvent(new Event('input'));
    await saveFile();
    const disk = fs.readFileSync(p('ще/t.csv'), 'utf-8');
    check(disk === 'id,en,ua,note\n1,Hello there,"Вітаю\nвас, усіх",x\n2,"a, ""b""",Бувай,\n3,Bye,Па,z\n', 'файл: ' + disk);
    setTableView(e, { hidden: [] }); state.settings.table_row_lines = 3;
    for (let k = 0; k < 300; k++) e.text.push(`${k + 4},line,рядок,`);
    loadEditor();
    const box = document.querySelector('.ss-scroll');
    const at = () => Math.round(document.querySelector('#ss-thead th:nth-child(2)').getBoundingClientRect().top - box.getBoundingClientRect().top);
    box.scrollTop = 5000; await wait(60);
    check(Math.abs(at()) <= 1, 'заголовок поїхав: ' + at());
    const row = document.querySelector('#ss-tbody tr[data-row]'); check(row.offsetHeight === _ssRowH, 'висота рядка ' + row.offsetHeight + ' ≠ ' + _ssRowH);
    document.getElementById('ss-pin-check').click(); await wait(30); check(at() < -100, 'відкріплення: ' + at()); document.getElementById('ss-pin-check').click();
    e.revert(); state.settings.table_row_lines = 1; loadEditor();
  });
  await step('таблиця: список файлів і закриття вкладки', async () => {
    const visible = (id) => document.getElementById(id).offsetWidth > 0;
    const i = state.entries.findIndex(e => e.file === 't.csv'), j = state.entries.findIndex(e => !isTableEntry(e));
    selectEntryByIndex(i);
    check(visible('left-panel') && visible('spreadsheet-container'), 'таблиця сховала список');
    const toggle = document.getElementById('list-toggle');
    setLayout('list-right');
    toggle.click(); check(!visible('left-panel'), 'список не сховався');
    toggle.click(); check(visible('left-panel') && state.settings.layout === 'list-right', 'список не повернувся на своє місце');
    setLayout('list-left');
    const closeAll = async () => { for (const t of [..._openTabs]) await closeEntryTab(t); };
    await closeAll();
    check(state.currentIndex === -1 && !_ssViewActive && !visible('spreadsheet-container') && !visible('flat-editor-container'), 'таблиця лишилася після закриття вкладки');
    await onListItemClick(i); check(visible('spreadsheet-container'), 'таблиця не відкрилася знову');
    await onListItemClick(j); check(visible('flat-editor-container') && !visible('spreadsheet-container'), 'текст після таблиці');
    const e = state.entries[j], old = text();
    _monacoFlat.setValue(old + '\nнадруковане');
    await closeAll();
    check(state.currentIndex === -1 && e.dirty && e.toFlat().includes('надруковане'), 'закриття вкладки стерло надруковане');
    e.revert(); await onListItemClick(j); check(text() === old, 'повернення тексту');
  });
  await step('схема: елементи списків', async () => {
    selectEntryByIndex(state.entries.findIndex(e => e.file === 'm.json')); showSchemaModal();
    const box = (path) => document.querySelector(`#schema-tree [data-path="${path}"]`);
    box('langs').click(); check(box('langs.2').checked, 'усі елементи');
    box('langs.0').click(); check(box('langs').indeterminate && collectSchemaPaths().join() === 'langs.1,langs.2', 'вибір: ' + collectSchemaPaths());
    box('langs.2').click(); box('rows.*.t').click();
    document.getElementById('schema-save-btn').click();
    check(text() === 'PLAY\nOK\nOK', 'схема: ' + text());
    _monacoFlat.setValue('ГРАТИ\nOK\nГаразд'); await saveFile();
    const out = fs.readFileSync(p('ще/m.json'), 'utf-8');
    check(out.startsWith('{\n    "langs": ["PLAY", "\\u0413') && out.endsWith('"GRAJ"],\n    "rows": [ {"t": "OK"}, {"t": "Гаразд"} ]\n}\n'), 'JSON: ' + out);
  });
  await step('схема XML: однакові рядки не плутаються', async () => {
    selectEntryByIndex(state.entries.findIndex(e => e.file === 'x.xml')); showSchemaModal();
    document.querySelector('#schema-tree [data-path="s.1"]').click(); document.getElementById('schema-save-btn').click();
    _monacoFlat.setValue('Так'); await saveFile();
    const out = fs.readFileSync(p('ще/x.xml'), 'utf-8');
    check(out.startsWith('<r><s>OK</s><s>Так</s></r>'), 'XML: ' + out);
  });
  await step('regex через переноси: схема, ключі, пошук', async () => {
    const i = state.entries.findIndex(e => e.file === 'r.txt'), e = state.entries[i];
    selectEntryByIndex(i); showSchemaModal();
    document.getElementById('schema-custom-add').click();
    const set = (id, v) => { const el = document.getElementById(id); el.value = v; el.dispatchEvent(new Event('input')); };
    set('schema-custom-name', 'блоки'); set('schema-custom-regex', 'id=\\d+\\r\\ntext=\\{([^}]*)\\}');
    check(document.getElementById('schema-custom-multiline').checked, 'прапорець не ввімкнувся');
    document.getElementById('schema-custom-save-btn').click();
    document.getElementById('schema-custom-select').value = '0'; document.getElementById('schema-custom-apply-btn').click();
    check(text() === 'перша\nдруга\nтретя', 'витяг: ' + text());
    _monacoFlat.setValue('перша\nнова\nдруга\n3'); await saveFile();
    check(e.text.join('|') === 'id=1|text={перша|нова|друга}|id=2|text={3}', 'запис: ' + e.text.join('|'));
    const rows = parseFileWithKeys(e.text.join('\n'), [{ name: 'k', pattern: 'text=\\{([^}]*)\\}', textGroup: 1, multiline: true }]);
    check(rows.length === 2 && rows[0].original === 'перша\nнова\nдруга' && rows[1].lineNo === 6, 'ключі: ' + JSON.stringify(rows));
    rows[0].translation = 'A'; const once = reassembleFile(e.text.join('\n'), rows);
    check(once === 'id=1\ntext={A}\nid=2\ntext={3}' && reassembleFile(once, rows) === once, 'збирання: ' + once);
    check('a\nb'.replace(buildSearchRegex('^b$', false, true, true), 'c') === 'a\nc', '^ і $ у пошуку');
  });
  await step('аналіз перекладу', async () => {
    await loadTxtDirectory(p('ua'));
    showTermsModal(); termsUi.original = p('en'); await runTermsAnalysis();
    const got = Object.fromEntries(termsUi.terms.map(t => [t.source, t.target]));
    check(got.Kiryu === 'Кірю' && got.Majima === 'Маджіма', 'терміни: ' + JSON.stringify(got));
    hideTermsModal();
  });
  await step('міграція', async () => {
    const r = await host.call('migrate_file', { old: p('тека/s.srt'), new: p('тека/s.srt'), ua: p('тека/s.srt') });
    check(r.matched === r.total, 'збіги');
  });
  await step('скло', async () => {
    const root = document.documentElement;
    check(root.dataset.theme === 'glass', 'типова тема: ' + root.dataset.theme);
    check(getComputedStyle(document.querySelector('.editor-header'), '::after').position === 'absolute', 'немає грані');
    await document.fonts.load("500 13px 'Fixel Text'", 'Їжак');
    check([...document.fonts].some(f => f.family.includes('Fixel Text') && f.status === 'loaded'), 'шрифт не завантажився');
    for (const src of ['assets/logo.webp', 'assets/logo-winter.webp', 'assets/stitch.svg', 'assets/rushnyk.svg']) {
      const img = new Image(); img.src = src; await img.decode(); check(img.naturalWidth > 0, src);
    }
    const native = await host.call('native_glass');
    check(root.classList.contains('native-glass') === native, 'клас native-glass');
    if (native) check(getComputedStyle(root).backgroundColor === 'rgba(0, 0, 0, 0)', 'фон вікна непрозорий');
    applyTheme('dark'); check(getComputedStyle(document.body).backgroundColor === 'rgb(27, 27, 27)', 'фон темної теми: ' + getComputedStyle(document.body).backgroundColor + ', спокійний рух: ' + matchMedia('(prefers-reduced-motion: reduce)').matches);
    applyTheme('glass');
    note('системне скло macOS: ' + native);
  });
  await step('меню заголовка', async () => {
    // На Windows меню вже створив init()
    if (!host.env.customFrame) { host.env.customFrame = true; await setupTitlebar(); }
    check(appMenu.buttons.length === 7, 'меню: ' + appMenu.buttons.length);
    await openAppMenu(1);
    _monacoFlat.focus();
    [...appMenu.panels[0].children].find(el => el.textContent.startsWith('Виділити все')).click();
    check(appMenu.open === -1, 'меню не закрилося');
    const key = (type, k, o) => document.dispatchEvent(new KeyboardEvent(type, { key: k, bubbles: true, ...o }));
    key('keydown', 'Alt', { shiftKey: true }); key('keyup', 'Alt'); check(appMenu.open === -1, 'Alt+Shift відкрив меню');
    key('keydown', 'Alt'); key('keyup', 'Alt'); await until(() => appMenu.panels.length === 1, 'Alt');
    key('keydown', 'ArrowDown'); key('keydown', 'ArrowDown'); key('keydown', 'ArrowRight'); check(appMenu.panels.length === 2, 'немає підменю недавніх');
    key('keydown', 'Escape'); key('keydown', 'Escape'); check(appMenu.open === -1, 'Escape');
    await openAppMenu(4);
    appMenu.panels[0].children[0].click();
    await until(() => !document.getElementById('settings-overlay').classList.contains('hidden'), 'параметри з меню');
    document.getElementById('settings-close').click();
    document.getElementById('titlebar').remove();
    document.documentElement.classList.remove('custom-frame');
  });
  await step('палітра, буфер, шляхи', async () => {
    showCmdPalette(); hideCmdPalette();
    check(!fs.existsSync(p('нема')), 'exists');
    let threw = false; try { fs.readFileSync(p('нема')); } catch (e) { threw = e instanceof Error; } check(threw, 'помилка читання');
  });
};

const script = `(async () => {
  const out = [];
  const errors = [];
  window.addEventListener('error', e => errors.push(String(e.message)));
  window.addEventListener('unhandledrejection', e => e.reason?.name !== 'Canceled' && errors.push('rejection: ' + (e.reason && e.reason.stack || e.reason)));
  const T = {
    note(text) { out.push('✔ ' + text); },
    check(ok, msg) { if (!ok) throw new Error(msg); },
    async step(name, fn) { const t = performance.now(); try { await fn(); out.push('✔ ' + name + ' (' + (performance.now() - t).toFixed(0) + ' мс)'); } catch (e) { out.push('✖ ' + name + ': ' + ((e.message + ' ' + e.stack) || e)); } },
  };
  await (${body})(T, ${JSON.stringify(dir)}).catch(e => out.push('✖ ' + e));
  out.push(...errors.map(e => '✖ помилка сторінки: ' + e));
  host.sync({ op: 'write', path: ${JSON.stringify(p('result.txt'))}, data: out.join('\\n') });
  if (!${JSON.stringify(!!process.env.LB_KEEP)}) host.quit();
})()`;
fs.writeFileSync(p('script.js'), script);

const app = spawn(path.join(__dirname, '../src-tauri/target/debug/lb-editor'), [], {
  env: { ...process.env, LB_DATA_DIR: p('data'), LB_TEST_SCRIPT: p('script.js') }, stdio: 'inherit',
});
const timer = setTimeout(() => { console.log('✖ час вийшов'); process.exitCode = 1; app.kill(); }, 25000);
app.on('exit', () => {
  clearTimeout(timer);
  const read = (f, enc) => fs.existsSync(p(f)) ? fs.readFileSync(p(f), enc || 'utf-8') : '(немає)';
  if (!fs.existsSync(p('result.txt'))) {
    console.log('✖ сценарій не завершився. Журнал:\n' + read('data/editor_errors.log'));
    process.exitCode = 1;
    fs.rmSync(dir, { recursive: true, force: true });
    return;
  }
  const lines = read('result.txt').split('\n');
  const same = (name, got, want) => lines.push(JSON.stringify(got) === JSON.stringify(want) ? '✔ ' + name : `✖ ${name}: ${JSON.stringify(got)}`);
  same('на диску: txt', read('тека/a.txt'), 'третя\n');
  same('на диску: latin1 → utf-8', read('тека/l.txt'), 'кава\n');
  same('на диску: json', JSON.parse(read('dlg.json')), [{ id: 1, file: 'x', text: ['Hello'], speakers: ['Kiryu'], n: 1.5 }, { id: 2, file: 'y', text: ['Світ', 'бій'], speakers: ['sys_a'] }]);
  same('на диску: jojo', JSON.parse(read('jojo.json')), ['one\ntwo', 'три']);
  const book = XLSX.readFile(p('книга.xlsx'));
  same('на диску: xlsx', book.SheetNames.map(n => XLSX.utils.sheet_to_csv(book.Sheets[n]).trim()), ['k,v\na,текст\nb,"два\nрядки"', 'z,5']);
  same('сесії збережено', Object.keys(JSON.parse(read('data/editor_sessions.json'))).length > 0, true);
  same('тимчасових файлів немає', fs.readdirSync(dir, { recursive: true }).filter(f => f.endsWith('.tmp')), []);
  same('журнал помилок порожній', read('data/editor_errors.log'), '(немає)');
  console.log(lines.join('\n'));
  if (lines.some(l => !l.startsWith('✔'))) process.exitCode = 1;
  fs.rmSync(dir, { recursive: true, force: true });
});
