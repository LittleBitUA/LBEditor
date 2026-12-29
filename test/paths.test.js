'use strict';
const { test } = require('node:test');
const assert = require('node:assert');
const path = require('path');
const { create } = require('../lib/paths');

const CASES = {
  posix: ['/a/b.txt', '/a/b/', 'a/../b.tar.gz', './x', '/', '/a', '.gitignore', '/a//b/./c.TXT', 'назва.srt', '../up/x', 'a.', '..'],
  win32: ['C:\\ігри\\a.txt', 'C:/a/b/../c.json', 'C:\\', 'C:\\a', '\\\\srv\\share\\t\\f.csv', 'rel\\x.txt', '..\\up\\x', 'D:\\a\\.b', 'C:\\a\\b\\'],
};
for (const kind of ['posix', 'win32']) {
  test(`збігається з path.${kind}`, () => {
    const cwd = kind === 'win32' ? 'C:\\робота\\тут' : '/робота/тут';
    const mine = create(kind === 'win32', cwd), ref = path[kind];
    for (const p of CASES[kind]) {
      for (const fn of ['basename', 'dirname', 'extname']) assert.strictEqual(mine[fn](p), ref[fn](p), `${fn}(${p})`);
      assert.strictEqual(mine.basename(p, '.txt'), ref.basename(p, '.txt'));
      assert.strictEqual(mine.resolve(p).replace(/[\\/]$/, ''), ref.resolve(cwd, p).replace(/[\\/]$/, ''), `resolve(${p})`);
      assert.strictEqual(mine.join(p, 'x', '..', 'y.txt'), ref.join(p, 'x', '..', 'y.txt'), `join(${p})`);
    }
  });
}
