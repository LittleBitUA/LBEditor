'use strict';
// Малює вишитий орнамент у ui/assets/: node design/ornament.js
const fs = require('fs'), path = require('path');
const svg = (name, cols, rows, cell, on, stitch) => {
  let d = '';
  for (let y = 0; y < rows; y++) for (let x = 0; x < cols; x++) if (on(x, y)) d += stitch(x * cell, y * cell, cell);
  const w = cols * cell, h = rows * cell;
  fs.writeFileSync(path.join(__dirname, '../ui/assets', name), `<svg xmlns="http://www.w3.org/2000/svg" width="${w}" height="${h}" viewBox="0 0 ${w} ${h}"><path d="${d}" fill="none" stroke="#000" stroke-width="${cell > 4 ? 1.7 : 1.6}" stroke-linecap="${cell > 4 ? 'round' : 'butt'}"/></svg>\n`);
};
const cross = (x, y, c) => `M${x + 1.2} ${y + 1.2}l${c - 2.4} ${c - 2.4}M${x + c - 1.2} ${y + 1.2}l${2.4 - c} ${c - 2.4}`;
const dot = (x, y, c) => `M${x + .2} ${y + c / 2}h${c - .4}`;

// Смуга поступу: ромб і хрестик
const STRIP = ['...x........', '..x.x.......', '.x.x.x...x..', 'x.xxx.x.xxx.', '.x.x.x...x..', '..x.x.......', '...x........'];
svg('stitch.svg', 12, 7, 2, (x, y) => STRIP[y][x] === 'x', dot);

// Рушникова смуга: восьмипелюсткова ружа, між ружами ромб
const ROWS = 30, C = 12;
svg('rushnyk.svg', C * 2 + 1, ROWS, 7, (x, y) => {
  const dx = Math.abs(x - C), star = Math.abs(y - 10), a = Math.max(dx, star), b = Math.min(dx, star);
  if (b >= 1 && b <= 4 && a - b >= 1 && a - b <= 4) return true;
  if (dx === 0 && star === 0) return true;
  const r = dx + Math.abs(y - 25);
  if (r === 4 || r === 0 || r === 2) return true;
  const edge = dx + Math.min(Math.abs(y - 25), Math.abs(y + 5));   // бокові зубці, що обіймають ружу
  return edge === 12 && dx > 5;
}, cross);
