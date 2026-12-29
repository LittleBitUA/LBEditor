'use strict';
const { test } = require('node:test');
const assert = require('node:assert');
const { scan } = require('../lib/xml-edit');

const XML = `<?xml version="1.0"?>
<!DOCTYPE r [<!ENTITY x "y">]>
<r lang='en'>
  <s id="1">OK</s>
  <s id="2"> OK &amp; go </s>
  <t>one</t><u a="x>y"/><w><!-- c -->z</w>
</r>`;

test('адреси значень', () => {
  const m = scan(XML), get = (...p) => m.get(p.join('\0'));
  assert.equal(get('@lang').value, 'en');
  assert.equal(get('s', '0', '#text').value, 'OK');
  assert.equal(get('s', '1', '#text').value, 'OK & go');
  assert.equal(get('s', '1', '@id').value, '2');
  assert.equal(get('t').value, 'one');
  assert.equal(get('u', '@a').value, 'x>y');
  assert.equal(get('w'), undefined); // з коментарем усередині не чіпаємо
  const s = get('s', '1', '#text');
  assert.equal(XML.slice(s.start, s.end), 'OK &amp; go');
});
