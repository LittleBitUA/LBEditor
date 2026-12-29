//! Пошук термінів глосарію та перевірка орфографії.

use crate::jsstr::{is_cyrillic, len16, lower};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};

/// Терміни згруповано за першою літерою: у кожній позиції на початку слова
/// перевіряється лише кілька кандидатів, а не весь глосарій.
#[derive(Default)]
pub struct Matcher {
    keys: Vec<String>,
    by_first: HashMap<char, Vec<(Vec<char>, usize)>>,
}

impl Matcher {
    pub fn new(keys: Vec<String>) -> Self {
        let mut by_first: HashMap<char, Vec<(Vec<char>, usize)>> = HashMap::new();
        for (i, key) in keys.iter().enumerate() {
            let k: Vec<char> = key.chars().map(lower).collect();
            if let Some(&c) = k.first() {
                by_first.entry(c).or_default().push((k, i));
            }
        }
        for list in by_first.values_mut() {
            list.sort_by_key(|(k, _)| std::cmp::Reverse(k.len())); // найдовший збіг перший
        }
        Self { keys, by_first }
    }

    /// Терміни, що починаються в позиції `i` й закінчуються на межі слова.
    fn at<'a>(&'a self, text: &'a [char], i: usize) -> impl Iterator<Item = (usize, usize)> + 'a {
        let free = i == 0 || !text[i - 1].is_alphanumeric();
        let list = if free { self.by_first.get(&text[i]) } else { None };
        list.into_iter().flatten().filter_map(move |(k, idx)| {
            let end = i + k.len();
            let hit = text[i..].starts_with(k) && text.get(end).is_none_or(|c| !c.is_alphanumeric());
            hit.then_some((end, *idx))
        })
    }

    pub fn hint(&self, index: i64, text: &str) -> Hint {
        let chars: Vec<char> = text.chars().map(lower).collect();
        let found: BTreeSet<usize> = (0..chars.len()).flat_map(|i| self.at(&chars, i)).map(|(_, k)| k).collect();
        Hint {
            index,
            count: found.len().min(6),
            names: found.iter().take(4).map(|&k| self.keys[k].clone()).collect(),
        }
    }

    pub fn ranges(&self, text: &str) -> Vec<Range> {
        let orig: Vec<char> = text.chars().collect();
        let chars: Vec<char> = orig.iter().copied().map(lower).collect();
        let (mut out, mut i, mut pos) = (vec![], 0, 0);
        while i < chars.len() {
            if let Some((end, _)) = self.at(&chars, i).next() {
                let found: String = orig[i..end].iter().collect();
                let len = len16(&found);
                out.push(Range { start: pos, end: pos + len, text: Some(found) });
                pos += len;
                i = end;
            } else {
                pos += orig[i].len_utf16();
                i += 1;
            }
        }
        out
    }
}

#[derive(Serialize, Debug, PartialEq)]
pub struct Hint {
    pub index: i64,
    pub count: usize,
    pub names: Vec<String>,
}

/// Діапазон у одиницях UTF-16, як в `String` JavaScript.
#[derive(Serialize, Debug, PartialEq, Clone)]
pub struct Range {
    pub start: usize,
    pub end: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

#[derive(Deserialize)]
pub struct NavEntry {
    pub index: i64,
    pub text: String,
}

pub fn nav_hints(entries: &[NavEntry], keys: Vec<String>) -> Vec<Hint> {
    let m = Matcher::new(keys);
    entries.par_iter().map(|e| m.hint(e.index, &e.text)).collect()
}

#[derive(Default)]
pub struct Highlighter {
    pub dict: Option<spellbook::Dictionary>,
    matcher: Matcher,
    values: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Highlights {
    pub gloss_ranges: Vec<Range>,
    pub spell_ranges: Vec<Range>,
}

impl Highlighter {
    pub fn set_glossary(&mut self, keys: Vec<String>, values: Vec<String>) {
        self.matcher = Matcher::new(keys);
        self.values = values.join("\0");
    }

    fn is_error(&self, dict: &spellbook::Dictionary, word: &str) -> bool {
        len16(word) >= 2
            && word.chars().any(is_cyrillic)
            && !self.values.contains(word)
            && !dict.check(word)
            && !(word.contains('’') && dict.check(&word.replace('’', "'")))
    }

    pub fn run(&self, text: &str, spell: bool, gloss: bool) -> Highlights {
        let gloss_ranges = if gloss { self.matcher.ranges(text) } else { vec![] };
        let mut spell_ranges = vec![];
        if let (true, Some(dict)) = (spell, &self.dict) {
            let mut check = |word: &mut String, start: usize, end: usize| {
                if !word.is_empty()
                    && !gloss_ranges.iter().any(|g| start < g.end && end > g.start)
                    && self.is_error(dict, word)
                {
                    spell_ranges.push(Range { start, end, text: None });
                }
                word.clear();
            };
            let (mut word, mut start, mut pos) = (String::new(), 0, 0);
            for c in text.chars() {
                if is_cyrillic(c) || matches!(c, '\'' | '’' | '\u{301}') {
                    if word.is_empty() {
                        start = pos;
                    }
                    word.push(if c == '\'' { '’' } else { c });
                } else {
                    check(&mut word, start, pos);
                }
                pos += c.len_utf16();
            }
            check(&mut word, start, pos);
        }
        Highlights { gloss_ranges, spell_ranges }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(keys: &[&str]) -> Matcher {
        Matcher::new(keys.iter().map(|s| s.to_string()).collect())
    }

    #[test]
    fn finds_cyrillic_terms_on_word_boundaries_only() {
        let g = m(&["Мадзіма", "hit"]);
        assert_eq!(g.hint(0, "Це мадзіма. shit").names, ["Мадзіма"]);
        assert_eq!(g.hint(0, "Мадзімами").count, 0);
    }

    #[test]
    fn longest_term_wins_and_offsets_are_utf16() {
        let r = m(&["Tojo", "Tojo Clan"]).ranges("🦔 tojo clan, Tojo");
        assert_eq!((r[0].start, r[0].end, r[0].text.as_deref()), (3, 12, Some("tojo clan")));
        assert_eq!((r[1].start, r[1].end), (14, 18));
    }
}
