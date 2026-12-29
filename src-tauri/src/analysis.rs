//! Статистика перекладу й частотний аналіз.

use crate::jsstr::{count_words, is_cyrillic, len16, trim};
use rayon::prelude::*;
use regex::Regex;
use serde::Serialize;
use std::collections::{HashMap, HashSet};

#[derive(Serialize, Default, Debug)]
#[serde(rename_all = "camelCase")]
pub struct Stats {
    pub total_entries: usize,
    pub total_lines: usize,
    pub total_words: usize,
    pub total_chars: usize,
    pub neutral_lines: usize,
    pub ua_lines: usize,
    pub ua_words: usize,
    pub ua_chars: usize,
    pub ua_pct: f64,
    pub en_lines: usize,
    pub en_words: usize,
    pub en_chars: usize,
    pub en_pct: f64,
}

impl Stats {
    fn add(mut self, o: Self) -> Self {
        self.total_lines += o.total_lines;
        self.total_words += o.total_words;
        self.total_chars += o.total_chars;
        self.neutral_lines += o.neutral_lines;
        self.ua_lines += o.ua_lines;
        self.ua_words += o.ua_words;
        self.ua_chars += o.ua_chars;
        self.en_lines += o.en_lines;
        self.en_words += o.en_words;
        self.en_chars += o.en_chars;
        self
    }
}

fn entry_stats(lines: &[String]) -> Stats {
    let mut s = Stats::default();
    for line in lines {
        let t = trim(line);
        if t.is_empty() {
            continue;
        }
        let (words, chars) = (count_words(t), len16(t));
        s.total_lines += 1;
        s.total_words += words;
        s.total_chars += chars;
        let (mut cyr, mut lat) = (0, 0);
        for c in t.chars() {
            cyr += is_cyrillic(c) as usize;
            lat += c.is_ascii_alphabetic() as usize;
        }
        if cyr == 0 && lat == 0 {
            s.neutral_lines += 1;
        } else if cyr >= lat {
            s.ua_lines += 1;
            s.ua_words += words;
            s.ua_chars += chars;
        } else {
            s.en_lines += 1;
            s.en_words += words;
            s.en_chars += chars;
        }
    }
    s
}

pub fn stats(entries: &[Vec<String>]) -> Stats {
    let mut s = entries.par_iter().map(|e| entry_stats(e)).reduce(Stats::default, Stats::add);
    s.total_entries = entries.len();
    let translatable = s.total_lines - s.neutral_lines;
    if translatable > 0 {
        s.ua_pct = s.ua_lines as f64 / translatable as f64 * 100.0;
        s.en_pct = s.en_lines as f64 / translatable as f64 * 100.0;
    }
    s
}

#[derive(Serialize, Debug, PartialEq)]
pub struct Freq {
    pub original: String,
    pub count: usize,
}

pub fn frequent(entries: &[String], glossary: &HashSet<String>, min: usize, case: bool, whole_line: bool) -> Vec<Freq> {
    let mut index: HashMap<String, usize> = HashMap::new();
    let mut out: Vec<Freq> = vec![]; // порядок появи визначає порядок за рівної частоти
    let mut add = |s: &str| {
        let key = if case { s.to_string() } else { s.to_lowercase() };
        let i = *index.entry(key).or_insert_with(|| {
            out.push(Freq { original: s.to_string(), count: 0 });
            out.len() - 1
        });
        out[i].count += 1;
    };
    let phrase = Regex::new(r"[A-Za-z][0-9A-Za-z_'-]*(?:[\s\x{FEFF}]+[A-Za-z][0-9A-Za-z_'-]*)*").unwrap();
    for text in entries {
        if whole_line {
            text.split('\n').map(trim).filter(|l| !l.is_empty()).for_each(&mut add);
        } else {
            phrase.find_iter(text).map(|m| m.as_str()).filter(|w| w.len() >= 2 && !glossary.contains(*w)).for_each(&mut add);
        }
    }
    out.retain(|f| f.count >= min);
    out.sort_by_key(|f| std::cmp::Reverse(f.count));
    out.truncate(200);
    out
}
