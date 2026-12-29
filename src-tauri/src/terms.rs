//! Аналіз готового перекладу: як перекладач передає імена й терміни.
//!
//! Є пари рядків «оригінал — переклад». Для кожного імені чи частого слова
//! оригіналу шукаємо українське слово, яке з'являється в тих самих рядках і
//! майже ніколи поза ними (коефіцієнт Дайса). Відмінки зводимо до основи,
//! іменам допомагає схожість звучання: Majima — Маджіма.

use crate::jsstr::is_cyrillic;
use rayon::prelude::*;
use regex::Regex;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

const MAX_WORDS: usize = 3;
/// Стільки рядків досить для статистики по одному слову.
const SAMPLE: usize = 500;
const MAX_TERMS: usize = 4000;
const SOUNDS_ALIKE: f64 = 0.62;

#[derive(Serialize, Debug, Clone)]
pub struct Variant {
    pub text: String,
    pub count: usize,
}

#[derive(Serialize, Debug)]
pub struct Term {
    pub source: String,
    pub target: String,
    pub name: bool,
    /// У скількох різних рядках є слово.
    pub count: usize,
    /// У скількох із них воно перекладене саме так.
    pub hits: usize,
    pub sure: bool,
    /// Інші переклади того самого слова.
    pub variants: Vec<Variant>,
    pub example: (String, String),
}

#[derive(Serialize)]
pub struct Report {
    pub pairs: usize,
    pub terms: Vec<Term>,
}

const STOP: &str = "a an the and or but nor so yet if then else than as at by for from in into of off on onto out over to up with without \
about above across after against along among around before behind below beneath beside between beyond down during except inside near \
since through throughout till toward towards under until upon via within i me my mine myself you your yours yourself he him his himself \
she her hers herself it its itself we us our ours ourselves they them their theirs themselves this that these those who whom whose which \
what when where why how all any both each few more most other others some such no not only own same too very just also ever never always \
again once here there now still even much many lot lots one ones two three first last next is am are was were be been being do does did \
done doing have has had having will would shall should can could may might must ought need dare let let's get gets got gotten getting go \
goes went gone going come comes came coming make makes made making take takes took taken taking give gives gave given giving know knows \
knew known see sees saw seen look looks looked looking say says said tell tells told ask asks asked think thinks thought want wants \
wanted like likes liked keep keeps kept put puts seem seems seemed feel feels felt find finds found try tries tried leave leaves left \
call calls called use uses used work works worked start started stop stopped help helps show shows bring brought hear heard mean means \
meant talk wait believe happen happened really maybe perhaps well yeah yes yep nope oh ah uh um hey hi hello okay ok right sure good bad \
great nice new old big small little long way thing things something anything nothing everything someone anyone everyone somebody nobody \
everybody back away because though although while whether already soon later today tomorrow yesterday i'm i've i'd i'll you're you've \
you'd you'll he's he'd he'll she's she'd she'll it's it'd it'll we're we've we'd we'll they're they've they'd they'll that's there's \
here's what's who's where's how's don't doesn't didn't isn't aren't wasn't weren't won't wouldn't can't cannot couldn't shouldn't \
haven't hasn't hadn't ain't gonna gotta wanna please thanks thank sorry course enough quite rather else mr mrs ms";

static STOPS: LazyLock<HashSet<&str>> = LazyLock::new(|| STOP.split_whitespace().collect());
static MARKUP: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<[^<>]*>|\{[^{}]*\}|\\[nrt]|%[-+0-9.]*[a-zA-Z]\b|\$\w+|\w+_\w+").unwrap());
static HONORIFIC: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)-(san|kun|chan|sama|senpai|sensei|dono|han|сан|кун|чян|чан|тян|сама|семпай|сенсей|доно|хан)$").unwrap());

struct Word<'a> {
    text: &'a str,
    /// Слово на початку речення: велика літера нічого не означає.
    starts: bool,
    /// Відділене від попереднього лише пробілом.
    joined: bool,
}

fn words(line: &str) -> Vec<Word<'_>> {
    let part = |c: char| c.is_alphabetic() || matches!(c, '\'' | '’' | 'ʼ' | '-');
    let (mut out, mut from, mut gap_from) = (vec![], None, 0);
    let mut push = |a: usize, b: usize, gap: &str| {
        let raw = line[a..b].trim_matches(|c: char| !c.is_alphabetic());
        let raw = raw.strip_suffix("'s").or_else(|| raw.strip_suffix("’s")).unwrap_or(raw);
        let text = HONORIFIC.find(raw).map_or(raw, |m| &raw[..m.start()]);
        if text.is_empty() {
            return;
        }
        let starts = out.is_empty() || gap.contains(['.', '!', '?', '…', ':', '"', '“', '«', '—', '\n', '(', '[']);
        let joined = !out.is_empty() && !gap.is_empty() && gap.chars().all(|c| c == ' ' || c == '\u{a0}');
        out.push(Word { text, starts, joined });
    };
    for (i, c) in line.char_indices() {
        match (part(c), from) {
            (true, None) => from = Some(i),
            (false, Some(a)) => {
                push(a, i, &line[gap_from..a]);
                gap_from = i;
                from = None;
            }
            _ => {}
        }
    }
    if let Some(a) = from {
        push(a, line.len(), &line[gap_from..a]);
    }
    out
}

fn capital(w: &str) -> bool {
    w.chars().next().is_some_and(char::is_uppercase)
}

fn shouting(w: &str) -> bool {
    w.chars().count() > 1 && !w.chars().any(char::is_lowercase)
}

/// Груба основа українського слова: відкидає відмінкове закінчення.
fn stem(word: &str) -> String {
    const ENDS: &[&str] = &[
        "ському", "ського", "ськими", "ською", "ських", "ському", "ськім", "ський", "ська", "ське", "ські", "ську", "ові", "еві", "єві", "ами",
        "ями", "ого", "ому", "ими", "іми", "ьою", "ою", "ею", "єю", "ів", "їв", "ах", "ях", "ам", "ям", "ом", "ем", "єм", "им", "ім", "ий", "ій",
        "їй", "их", "іх", "ьо", "ья", "ью", "а", "я", "у", "ю", "и", "і", "ї", "е", "є", "о", "й", "ь",
    ];
    let w = word.to_lowercase().replace(['’', 'ʼ'], "'");
    let n = w.chars().count();
    for (i, end) in ENDS.iter().enumerate() {
        let cut = end.chars().count();
        if n >= cut + 3 && w.ends_with(end) {
            let base = &w[..w.len() - end.len()];
            // «-ськ-» лишаємо: сибірський і Сибір — різні слова
            return if i < 14 { format!("{base}ськ") } else { base.to_string() };
        }
    }
    w
}

/// Спрощене звучання: однаковий запис для латиниці та кирилиці.
fn sound(phrase: &str) -> Vec<char> {
    let mut s = String::new();
    for c in phrase.to_lowercase().chars() {
        s.push_str(match c {
            'а' => "a", 'б' => "b", 'в' => "v", 'г' | 'ґ' => "g", 'д' => "d", 'е' => "e", 'є' => "ie", 'ж' => "zh", 'з' => "z",
            'и' | 'і' | 'й' | 'y' => "i", 'ї' => "ii", 'к' | 'q' => "k", 'л' => "l", 'м' => "m", 'н' => "n", 'о' => "o", 'п' => "p",
            'р' => "r", 'с' => "s", 'т' => "t", 'у' => "u", 'ф' => "f", 'х' => "h", 'ц' => "ts", 'ч' => "ch", 'ш' => "sh", 'щ' => "shch",
            'ю' => "iu", 'я' => "ia", 'w' => "v", 'x' => "ks",
            _ => { if c.is_ascii_lowercase() { s.push(c); } continue; }
        });
    }
    for (a, b) in [("dzh", "j"), ("zh", "j"), ("kh", "h"), ("ph", "f"), ("th", "t"), ("ck", "k"), ("sch", "sh"), ("ch", "4"), ("c", "k"), ("4", "ch"), ("h", "g"), ("ee", "i"), ("oo", "u")] {
        s = s.replace(a, b);
    }
    let mut v: Vec<char> = s.chars().collect();
    v.dedup();
    v
}

fn alike(a: &[char], b: &[char]) -> f64 {
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.iter().enumerate() {
        let mut prev = row[0];
        row[0] = i + 1;
        for (j, y) in b.iter().enumerate() {
            let cost = (prev + usize::from(x != y)).min(row[j] + 1).min(row[j + 1] + 1);
            prev = std::mem::replace(&mut row[j + 1], cost);
        }
    }
    1.0 - row[b.len()] as f64 / a.len().max(b.len()) as f64
}

struct Pair {
    source: String,
    target: String,
}

fn clean(pairs: Vec<(String, String)>) -> Vec<Pair> {
    let mut seen = HashSet::new();
    pairs
        .into_iter()
        .filter(|(s, t)| s.chars().any(|c| c.is_ascii_alphabetic()) && !s.chars().any(is_cyrillic) && t.chars().any(is_cyrillic))
        .map(|(s, t)| Pair { source: MARKUP.replace_all(&s, " ").trim().to_string(), target: MARKUP.replace_all(&t, " ").trim().to_string() })
        .filter(|p| !p.source.is_empty() && seen.insert((p.source.clone(), p.target.clone())))
        .collect()
}

struct Candidate {
    text: String,
    name: bool,
    lines: Vec<u32>,
}

/// Імена та часті словосполучення оригіналу.
fn candidates(pairs: &[Pair], min: usize) -> Vec<Candidate> {
    // Ім'я — слово, яке й посеред речення пишуть з великої і майже ніколи з малої
    let mut case: HashMap<String, (usize, usize)> = HashMap::new();
    for p in pairs {
        for w in words(&p.source) {
            if shouting(w.text) {
                continue;
            }
            let c = case.entry(w.text.to_lowercase()).or_default();
            if !capital(w.text) { c.1 += 1 } else if !w.starts { c.0 += 1 }
        }
    }
    // Рядок з одного-двох слів («Kiryu») — підпис мовця або назва
    let is_name = |w: &str| {
        let low = w.to_lowercase();
        capital(w) && !STOPS.contains(low.as_str()) && case.get(&low).is_some_and(|&(up, down)| up > 0 && up >= down * 4)
    };
    let mut found: HashMap<String, Candidate> = HashMap::new();
    for (i, p) in pairs.iter().enumerate() {
        let ws = words(&p.source);
        let mut add = |text: String, name: bool| {
            let key = text.to_lowercase();
            let c = found.entry(key).or_insert_with(|| Candidate { text, name, lines: vec![] });
            c.name |= name;
            if c.lines.last() != Some(&(i as u32)) {
                c.lines.push(i as u32);
            }
        };
        let label = ws.len() <= 3 && ws.iter().all(|w| capital(w.text) && !shouting(w.text) && !STOPS.contains(w.text.to_lowercase().as_str()));
        let mut a = 0;
        while a < ws.len() {
            let mut b = a;
            while b < ws.len() && (b == a || ws[b].joined) && (is_name(ws[b].text) || (label && !p.source.ends_with(['.', '!', '?', '…']))) {
                b += 1;
            }
            if b > a {
                add(ws[a..b].iter().map(|w| w.text).collect::<Vec<_>>().join(" "), true);
                if b - a > 1 {
                    ws[a..b].iter().filter(|w| is_name(w.text)).for_each(|w| add(w.text.to_string(), true));
                }
                a = b;
            } else {
                a += 1;
            }
        }
        for a in 0..ws.len() {
            for b in a + 1..=(a + MAX_WORDS).min(ws.len()) {
                if b - a > 1 && !ws[b - 1].joined {
                    break;
                }
                let edge = |w: &Word| STOPS.contains(w.text.to_lowercase().as_str()) || w.text.chars().count() < 3;
                if edge(&ws[a]) || edge(&ws[b - 1]) || ws[a..b].iter().any(|w| is_name(w.text)) {
                    continue;
                }
                add(ws[a..b].iter().map(|w| w.text.to_lowercase()).collect::<Vec<_>>().join(" "), false);
            }
        }
    }
    let (mut names, mut terms): (Vec<_>, Vec<_>) = found.into_values().partition(|c| c.name);
    names.retain(|c| c.text.chars().count() > 1);
    terms.retain(|c| c.lines.len() >= min.max(3));
    for list in [&mut names, &mut terms] {
        list.sort_by(|a, b| b.lines.len().cmp(&a.lines.len()).then_with(|| a.text.cmp(&b.text)));
        list.truncate(MAX_TERMS);
    }
    names.extend(terms);
    names
}

/// Усі словосполучення перекладу, зведені до основ.
#[derive(Default)]
struct Targets {
    /// Для кожної пари: (основа, форма), без повторів основ.
    lines: Vec<Vec<(u32, String)>>,
    total: Vec<usize>,
}

fn targets(pairs: &[Pair]) -> Targets {
    let parsed: Vec<Vec<(String, String)>> = pairs
        .par_iter()
        .map(|p| {
            let ws = words(&p.target);
            let stems: Vec<String> = ws.iter().map(|w| stem(w.text)).collect();
            let mut out: Vec<(String, String)> = vec![];
            for a in 0..ws.len() {
                for b in a + 1..=(a + MAX_WORDS).min(ws.len()) {
                    if b - a > 1 && !ws[b - 1].joined {
                        break;
                    }
                    if [a, b - 1].iter().any(|&i| ws[i].text.chars().count() < 3 || !ws[i].text.chars().any(is_cyrillic)) {
                        continue;
                    }
                    let key = stems[a..b].join(" ");
                    if !out.iter().any(|(k, _)| *k == key) {
                        let mut form = ws[a..b].iter().map(|w| w.text).collect::<Vec<_>>().join(" ");
                        // Велика літера на початку речення — не ознака імені
                        if ws[a].starts && ws.len() > MAX_WORDS {
                            form.insert(0, '^');
                        }
                        out.push((key, form));
                    }
                }
            }
            out
        })
        .collect();
    let (mut ids, mut t) = (HashMap::<String, u32>::new(), Targets::default());
    for line in parsed {
        let line = line
            .into_iter()
            .map(|(key, form)| {
                let next = ids.len() as u32;
                let id = *ids.entry(key).or_insert(next);
                if id == next {
                    t.total.push(0);
                }
                t.total[id as usize] += 1;
                (id, form)
            })
            .collect();
        t.lines.push(line);
    }
    t
}

struct Guess {
    id: u32,
    hits: usize,
    score: f64,
    text: String,
    alike: f64,
}

/// Найкращі відповідники слова серед рядків `lines`.
fn guesses(c: &Candidate, lines: &[u32], share: f64, t: &Targets) -> Vec<Guess> {
    let mut seen: HashMap<u32, (usize, HashMap<&str, usize>)> = HashMap::new();
    for &l in lines {
        for (id, form) in &t.lines[l as usize] {
            let e = seen.entry(*id).or_default();
            e.0 += 1;
            *e.1.entry(form).or_default() += 1;
        }
    }
    let heard = sound(&c.text);
    let width = c.text.split(' ').count();
    let mut out: Vec<Guess> = seen
        .into_iter()
        .filter_map(|(id, (hits, forms))| {
            // Слово трапляється й у рядках поза вибіркою — ділимо його частоту пропорційно
            let total = (t.total[id as usize] as f64 * share).max(hits as f64);
            let dice = 2.0 * hits as f64 / (lines.len() as f64 + total);
            if dice < 0.08 {
                return None;
            }
            let mut merged: HashMap<&str, usize> = HashMap::new();
            for (f, n) in &forms {
                *merged.entry(f.trim_start_matches('^')).or_default() += n;
            }
            let near = |f: &str| if c.name { alike(&heard, &sound(f)) } else { 0.0 };
            let (text, sim) = merged
                .iter()
                .map(|(f, n)| (*f, *n, near(f)))
                .max_by(|a, b| {
                    let weight = |x: &(&str, usize, f64)| x.1 as f64 / hits as f64 + if x.2 >= SOUNDS_ALIKE { x.2 * 4.0 } else { 0.0 };
                    weight(a).total_cmp(&weight(b)).then_with(|| b.0.chars().count().cmp(&a.0.chars().count())).then_with(|| b.0.cmp(a.0))
                })
                .map(|(f, _, s)| (f, s))?;
            let mid: usize = forms.iter().filter(|(f, _)| !f.starts_with('^')).map(|(_, n)| n).sum();
            let upper: usize = forms.iter().filter(|(f, _)| !f.starts_with('^') && capital(f)).map(|(_, n)| n).sum();
            let proper = mid > 0 && upper * 2 > mid;
            let mut score = dice - 0.06 * (text.split(' ').count() as f64 - width as f64).abs();
            if c.name {
                score += if proper { 0.12 } else { -0.05 } + if sim >= SOUNDS_ALIKE { 0.55 * sim } else { 0.0 };
            }
            let text = if proper || c.name && sim >= SOUNDS_ALIKE { text.to_string() } else { text.to_lowercase() };
            Some(Guess { id, hits, score, text, alike: sim })
        })
        .collect();
    out.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| b.hits.cmp(&a.hits)).then_with(|| a.text.cmp(&b.text)));
    out.truncate(8);
    out
}

fn enough(c: &Candidate, g: &Guess, lines: usize) -> bool {
    let part = g.hits as f64 / lines as f64;
    if c.name { g.alike >= SOUNDS_ALIKE || (g.hits >= 2 && part >= 0.5 && g.score >= 0.55) } else { g.hits >= 3 && part >= 0.45 && g.score >= 0.5 }
}

pub fn analyze(pairs: Vec<(String, String)>, min: usize) -> Report {
    let pairs = clean(pairs);
    let list = candidates(&pairs, min);
    let t = targets(&pairs);
    let ranked: Vec<(Vec<u32>, Vec<Guess>)> = list
        .par_iter()
        .map(|c| {
            let step = c.lines.len().div_ceil(SAMPLE);
            let lines: Vec<u32> = c.lines.iter().copied().step_by(step).collect();
            let found = guesses(c, &lines, lines.len() as f64 / c.lines.len() as f64, &t);
            (lines, found)
        })
        .collect();

    // Певніші слова обирають першими: якщо «клан» уже відповідник clan,
    // Tojo з «Tojo Clan» має взяти інше слово, хоч вони й завжди поруч
    let mut order: Vec<usize> = (0..list.len()).filter(|&i| !ranked[i].1.is_empty()).collect();
    order.sort_by(|&a, &b| ranked[b].1[0].score.total_cmp(&ranked[a].1[0].score).then(a.cmp(&b)));
    let mut taken: HashMap<u32, usize> = HashMap::new();
    let mut chosen: Vec<(usize, usize)> = vec![];
    for i in order {
        let rival = |g: &Guess| {
            taken.get(&g.id).is_some_and(|&o| {
                let other: HashSet<_> = list[o].lines.iter().collect();
                let shared = list[i].lines.iter().filter(|l| other.contains(l)).count();
                shared * 2 > list[i].lines.len()
            })
        };
        let best = ranked[i].1.iter().enumerate().map(|(k, g)| (k, if rival(g) { g.score * 0.55 } else { g.score })).max_by(|a, b| a.1.total_cmp(&b.1).then(b.0.cmp(&a.0)));
        let Some((k, score)) = best else { continue };
        let g = &ranked[i].1[k];
        if score == g.score && enough(&list[i], g, ranked[i].0.len()) {
            taken.entry(g.id).or_insert(i);
            chosen.push((i, k));
        }
    }

    let mut terms: Vec<Term> = chosen
        .par_iter()
        .filter_map(|&(i, k)| {
            let (c, (lines, found)) = (&list[i], &ranked[i]);
            let g = &found[k];
            let scale = c.lines.len() as f64 / lines.len() as f64;
            let has = |l: u32, id: u32| t.lines[l as usize].iter().any(|(x, _)| *x == id);
            let mut rest: Vec<u32> = lines.iter().copied().filter(|&l| !has(l, g.id)).collect();
            let mut variants = vec![];
            while variants.len() < 3 && !rest.is_empty() {
                let share = rest.len() as f64 / c.lines.len() as f64;
                // Слова, звичні й поруч із основним перекладом, — не його заміна
                let other = guesses(c, &rest, 1.0, &t).into_iter().find(|v| {
                    let beside = lines.iter().filter(|&&l| has(l, v.id) && has(l, g.id)).count();
                    let part = v.hits as f64 / rest.len() as f64;
                    beside * 3 <= v.hits
                        && if c.name { v.alike >= SOUNDS_ALIKE } else { v.hits >= 2 && part >= 0.5 && v.score >= 0.4 && share >= 0.05 }
                });
                let Some(v) = other else { break };
                rest.retain(|&l| !has(l, v.id));
                variants.push(Variant { text: v.text, count: (v.hits as f64 * scale).round() as usize });
            }
            // Найкоротший рядок із цим перекладом — найнаочніший приклад
            let sample = lines.iter().filter(|&&l| has(l, g.id)).min_by_key(|&&l| {
                let p = &pairs[l as usize];
                (p.source.eq_ignore_ascii_case(&c.text), p.source.len())
            })?;
            let p = &pairs[*sample as usize];
            Some(Term {
                source: c.text.clone(),
                target: g.text.clone(),
                name: c.name,
                count: c.lines.len(),
                hits: (g.hits as f64 * scale).round() as usize,
                sure: g.score >= if c.name { 0.9 } else { 0.72 } && g.hits >= 2,
                variants,
                example: (p.source.clone(), p.target.clone()),
            })
        })
        .collect();

    // «dragon» зайвий, якщо він буває лише в «dragon engine»
    let whole: Vec<(String, usize)> = terms.iter().filter(|t| t.source.contains(' ')).map(|t| (format!(" {} ", t.source.to_lowercase()), t.count)).collect();
    terms.retain(|t| t.name || !whole.iter().any(|(w, n)| w.len() > t.source.len() + 2 && *n == t.count && w.contains(&format!(" {} ", t.source.to_lowercase()))));
    terms.sort_by(|a, b| b.name.cmp(&a.name).then(b.count.cmp(&a.count)).then_with(|| a.source.cmp(&b.source)));
    Report { pairs: pairs.len(), terms }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(lines: &[(&str, &str)]) -> Report {
        analyze(lines.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect(), 3)
    }
    fn get<'a>(r: &'a Report, s: &str) -> &'a Term {
        r.terms.iter().find(|t| t.source == s).unwrap_or_else(|| panic!("немає {s}: {:#?}", r.terms))
    }

    const STORY: &[(&str, &str)] = &[
        ("I told Kiryu everything.", "Я все розповів Кірю."),
        ("Kiryu-san, the clan won't wait.", "Кірю-сан, клан не чекатиме."),
        ("Where is Majima now?", "Де зараз Маджіма?"),
        ("Tell Majima I'm coming.", "Скажи Маджімі, що я йду."),
        ("Nobody beats Majima here.", "Ніхто тут не здолає Маджіму."),
        ("The Tojo Clan pays its debts.", "Клан Тоджьо платить борги."),
        ("He left the Tojo Clan.", "Він пішов із клану Тоджьо."),
        ("Everyone fears the Tojo Clan.", "Усі бояться клану Тоджьо."),
        ("Our clan is finished.", "Нашому клану кінець."),
        ("This clan has no honor.", "Цей клан не має честі."),
        ("Bring me the sword.", "Принеси мені меч."),
        ("That sword is cursed.", "Той меч проклятий."),
        ("He drew his sword.", "Він вихопив меча."),
        ("A sword won't save you.", "Меч тебе не врятує."),
        ("The sword is broken.", "Клинок зламано."),
        ("Give back the sword!", "Поверни клинок!"),
        ("Welcome to Kamurocho.", "Вітаємо в Камуро-чьо."),
        ("Nothing changes in Kamurocho.", "У Камуро-чьо нічого не міняється."),
    ];

    #[test]
    fn names_survive_declension_and_neighbours() {
        let r = run(STORY);
        assert_eq!(get(&r, "Kiryu").target, "Кірю");
        assert_eq!(get(&r, "Majima").target, "Маджіма");
        assert_eq!(get(&r, "Majima").hits, 3);
        assert_eq!(get(&r, "Kamurocho").target, "Камуро-чьо");
        assert_eq!(get(&r, "Tojo").target, "Тоджьо");
        assert!(get(&r, "Majima").name);
    }

    #[test]
    fn inconsistent_term_is_reported() {
        let r = run(STORY);
        let sword = get(&r, "sword");
        assert_eq!((sword.target.as_str(), sword.count, sword.hits, sword.name), ("меч", 6, 4, false));
        assert_eq!(sword.variants.iter().map(|v| (v.text.as_str(), v.count)).collect::<Vec<_>>(), [("клинок", 2)]);
    }

    #[test]
    fn untranslated_and_markup_are_ignored() {
        let r = run(&[("Kiryu left.", "Kiryu left."), ("Привіт", "Привіт"), ("<b>Kiryu</b>", "<b>Кірю</b>"), ("I saw Kiryu", "Я бачив {name}Кірю"), ("", "")]);
        assert_eq!(r.pairs, 2);
        assert_eq!(r.terms.iter().map(|t| t.source.as_str()).collect::<Vec<_>>(), ["Kiryu"]);
    }

    #[test]
    fn different_spellings_of_a_name() {
        let r = run(&[("I know Dojima.", "Я знаю Доджіму."), ("It was Dojima.", "То був Доджіма."), ("Find Dojima!", "Знайди Доджіму!"), ("Kill Dojima.", "Убий Доїму.")]);
        let d = get(&r, "Dojima");
        assert_eq!(d.target, "Доджіма");
        assert_eq!(d.variants.len(), 1, "{d:?}");
    }

    #[test]
    fn sounds() {
        for (a, b) in [("Majima", "Маджіма"), ("Kiryu", "Кірю"), ("Nishikiyama", "Нішікіяма"), ("Haruka", "Харука"), ("Geralt", "Ґеральт"), ("John", "Джон")] {
            assert!(alike(&sound(a), &sound(b)) >= SOUNDS_ALIKE, "{a} {b} {}", alike(&sound(a), &sound(b)));
        }
        assert!(alike(&sound("Kiryu"), &sound("клан")) < SOUNDS_ALIKE);
    }
}
