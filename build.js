// Збирає інтерфейс у ui-dist/ — звідти його вбудовує Tauri.
const fs = require('fs');
const path = require('path');

const at = (...p) => path.join(__dirname, ...p);
const OUT = at('ui-dist');
// Залежності можна взяти з іншої теки (LB_NODE_MODULES), напр. у CI-кеші
const MODULES = process.env.LB_NODE_MODULES || at('node_modules');
const LIBS = { srt: 'srt', csv: 'csv', kv: 'keyvalue', schemaPaths: 'schema-paths', jsonEdit: 'json-edit', xmlEdit: 'xml-edit', regexText: 'regex-text', paths: 'paths' };

const read = (...p) => fs.readFileSync(at(...p), 'utf-8').replace(/\r\n?/g, '\n');
function concat(dir, pattern) {
  const files = fs.readdirSync(at(dir)).filter(f => pattern.test(f)).sort();
  if (files.length === 0) throw new Error(`${dir}/: немає файлів`);
  return files.map(f => read(dir, f)).join('\n') + '\n';
}

fs.rmSync(OUT, { recursive: true, force: true });
fs.mkdirSync(OUT);
const write = (name, text) => fs.writeFileSync(path.join(OUT, name), text);

fs.cpSync(at('ui/assets'), path.join(OUT, 'assets'), { recursive: true });
write('index.html', read('index.html'));
write('styles.css', concat('styles', /^\d{2}-.*\.css$/));
write('renderer.js', concat('src', /^\d{2}-.*\.js$/));
write('host.js', read('ui/host.js'));
write('monaco.js', read('ui/monaco.js'));
write('lib.js', 'const LBLib = {};\n' + Object.entries(LIBS).map(([name, file]) =>
  `LBLib.${name} = (() => { const module = { exports: {} };\n${read('lib', file + '.js')}\nreturn module.exports; })();\n`).join('\n'));
fs.copyFileSync(path.join(MODULES, 'xlsx/dist/xlsx.full.min.js'), path.join(OUT, 'xlsx.js'));
fs.cpSync(path.join(MODULES, 'monaco-editor/min/vs'), path.join(OUT, 'monaco/vs'), { recursive: true });
// Ім'я воркера містить хеш версії, тож копіюємо під сталим іменем
const assets = path.join(OUT, 'monaco/vs/assets');
for (const kind of ['editor', 'json']) {
  const file = fs.readdirSync(assets).find(f => f.startsWith(kind + '.worker'));
  if (!file) throw new Error(`Monaco: немає воркера ${kind}`);
  fs.copyFileSync(path.join(assets, file), path.join(OUT, `monaco/${kind}.worker.js`));
}
console.log('ui-dist готово');
