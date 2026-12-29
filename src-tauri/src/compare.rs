//! Порівняння двох текстів пліч-о-пліч: LCS по рядках, потім по символах.

use serde::Serialize;
use std::collections::HashMap;

#[derive(Clone, Copy, PartialEq)]
enum Op {
    Eq(usize, usize),
    Del(usize),
    Ins(usize),
}

/// `limit` обмежує розмір таблиці LCS; понад нього — просте «видалено/додано».
fn lcs<T: PartialEq>(a: &[T], b: &[T], limit: usize) -> Option<Vec<Op>> {
    // Спільний початок не впливає на результат, але часто це майже весь файл.
    let head = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    let mut ops: Vec<Op> = (0..head).map(|i| Op::Eq(i, i)).collect();
    let (ta, tb) = (&a[head..], &b[head..]);
    let (n, m) = (ta.len(), tb.len());
    if n * m > limit {
        return None;
    }
    let w = m + 1;
    let mut dp = vec![0u32; (n + 1) * w];
    for i in (0..n).rev() {
        for j in (0..m).rev() {
            dp[i * w + j] =
                if ta[i] == tb[j] { dp[(i + 1) * w + j + 1] + 1 } else { dp[(i + 1) * w + j].max(dp[i * w + j + 1]) };
        }
    }
    let (mut i, mut j) = (0, 0);
    while i < n && j < m {
        if ta[i] == tb[j] {
            ops.push(Op::Eq(head + i, head + j));
            i += 1;
            j += 1;
        } else if dp[(i + 1) * w + j] >= dp[i * w + j + 1] {
            ops.push(Op::Del(head + i));
            i += 1;
        } else {
            ops.push(Op::Ins(head + j));
            j += 1;
        }
    }
    ops.extend((i..n).map(|i| Op::Del(head + i)));
    ops.extend((j..m).map(|j| Op::Ins(head + j)));
    Some(ops)
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

fn mark(kind: &str, s: &str) -> String {
    format!("<mark class=\"compare-char-{kind}\">{}</mark>", escape(s))
}

fn char_diff(la: &str, lb: &str) -> (String, String) {
    let (a, b): (Vec<char>, Vec<char>) = (la.chars().collect(), lb.chars().collect());
    let ops = if a.len() * b.len() > 100_000 { None } else { lcs(&a, &b, usize::MAX) };
    let Some(ops) = ops else { return (mark("del", la), mark("add", lb)) };
    let (mut ha, mut hb, mut del, mut ins) = (String::new(), String::new(), String::new(), String::new());
    for op in ops.into_iter().map(Some).chain([None]) {
        match op {
            Some(Op::Del(i)) => del.push(a[i]),
            Some(Op::Ins(j)) => ins.push(b[j]),
            other => {
                if !del.is_empty() {
                    ha += &mark("del", &std::mem::take(&mut del));
                }
                if !ins.is_empty() {
                    hb += &mark("add", &std::mem::take(&mut ins));
                }
                if let Some(Op::Eq(i, _)) = other {
                    let c = escape(a[i].encode_utf8(&mut [0; 4]));
                    ha += &c;
                    hb += &c;
                }
            }
        }
    }
    (ha, hb)
}

/// Номер рядка або порожній рядок `""` — такий формат очікує інтерфейс.
#[derive(Serialize)]
#[serde(untagged)]
pub enum Num {
    Line(usize),
    None(&'static str),
}

#[derive(Serialize)]
pub struct Side {
    pub num: Num,
    pub html: String,
    #[serde(rename = "type")]
    pub kind: &'static str,
}

#[derive(Serialize)]
pub struct Row {
    pub left: Side,
    pub right: Side,
}

pub fn side_by_side(a: &[String], b: &[String]) -> Vec<Row> {
    // Рядки → номери: порівняння в таблиці LCS стає порівнянням чисел.
    let mut ids: HashMap<&str, u32> = HashMap::new();
    let mut id_of = Vec::with_capacity(a.len() + b.len());
    for l in a.iter().chain(b) {
        let next = ids.len() as u32;
        id_of.push(*ids.entry(l.as_str()).or_insert(next));
    }
    let (ia, ib) = id_of.split_at(a.len());
    let ops = lcs(ia, ib, 25_000_000)
        .unwrap_or_else(|| (0..a.len()).map(Op::Del).chain((0..b.len()).map(Op::Ins)).collect());

    let side = |i: usize, html: String, kind| Side { num: Num::Line(i + 1), html, kind };
    let empty = || Side { num: Num::None(""), html: String::new(), kind: "empty" };
    let mut rows = vec![];
    let mut k = 0;
    while k < ops.len() {
        rows.push(match (ops[k], ops.get(k + 1)) {
            (Op::Del(i), Some(&Op::Ins(j))) => {
                k += 1;
                let (ha, hb) = char_diff(&a[i], &b[j]);
                Row { left: side(i, ha, "changed"), right: side(j, hb, "changed") }
            }
            (Op::Eq(i, j), _) => Row { left: side(i, escape(&a[i]), "equal"), right: side(j, escape(&b[j]), "equal") },
            (Op::Del(i), _) => Row { left: side(i, escape(&a[i]), "delete"), right: empty() },
            (Op::Ins(j), _) => Row { left: empty(), right: side(j, escape(&b[j]), "insert") },
        });
        k += 1;
    }
    rows
}
