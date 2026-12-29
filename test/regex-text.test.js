'use strict';
const { test } = require('node:test');
const assert = require('node:assert');
const r = require('../lib/regex-text');

test('вираз через перенос розпізнається сам', () => {
  assert.ok(r.spansLines('id\\r\\ntext=(.*)'));
  assert.ok(r.spansLines('a[\\n ]b'));
  assert.ok(!r.spansLines('"([^"\\n]*)"') && !r.spansLines('^(.*)\\r?$') && !r.spansLines('a\\\\nb'));
});

const FILE = 'id=1\ntext={перша\nдруга}\n\nid=2\ntext={третя}\n';
const RULE = { regex: 'id=\\d+\\r\\ntext=\\{([^}]*)\\}', group: 1 };

test('витяг і запис через кілька рядків', () => {
  assert.deepEqual(r.extract(FILE, RULE), ['перша', 'друга', 'третя']);
  assert.equal(r.apply(FILE, RULE, ['перша', 'друга', 'третя']), FILE);
  assert.equal(r.apply(FILE, RULE, ['A', 'B', 'C']), 'id=1\ntext={A\nB}\n\nid=2\ntext={C}\n');
});

test('доданий чи прибраний рядок лишається у своєму значенні', () => {
  assert.equal(r.apply(FILE, RULE, ['перша', 'нова', 'друга', 'третя']), 'id=1\ntext={перша\nнова\nдруга}\n\nid=2\ntext={третя}\n');
  assert.equal(r.apply(FILE, RULE, ['перша', 'третя']), 'id=1\ntext={перша}\n\nid=2\ntext={третя}\n');
  assert.equal(r.apply(FILE, RULE, ['x', 'y', 'z', 'w']), null); // не ясно, чий рядок
});

test('прапорець вмикає режим для виразу без \\n', () => {
  const rule = { regex: '"text": "([^"]*)"', multiline: true };
  assert.deepEqual(r.extract('"text": "a\nb"', rule), ['a', 'b']);
  assert.equal(r.extract('"text": "a\nb"', { ...rule, multiline: false }), null);
});

test('порядковий режим: перший збіг рядка, правка саме групи', () => {
  const rule = { regex: '^(\\w+)=(.*)$', group: 2 };
  assert.deepEqual(r.extract('a=a\n# x\nb=', rule), ['a', '']);
  assert.equal(r.apply('a=a\n# x\nb=', rule, ['Z', 'Y']), 'a=Z\n# x\nb=Y'); // не ключ a
  assert.equal(r.apply('a=a\nb=b', rule, ['1', '2', '3']), null);
});

test('номер рядка збігу', () => {
  assert.deepEqual(r.findMatches(FILE, RULE).map(m => m.line), [0, 4]);
  assert.deepEqual(r.findMatches('x\nid=5', { regex: 'id' }).map(m => [m.line, m.start, m.end]), [[1, 2, 4]]);
});
