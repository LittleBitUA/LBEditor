//! Рядкові операції з семантикою JavaScript: інтерфейс рахує позиції в UTF-16
//! й обрізає пробіли за правилами ECMAScript, тож ядро має робити так само.

pub fn is_space(c: char) -> bool {
    c == '\u{feff}' || (c.is_whitespace() && c != '\u{85}')
}

pub fn trim(s: &str) -> &str {
    s.trim_matches(is_space)
}

pub fn len16(s: &str) -> usize {
    s.chars().map(char::len_utf16).sum()
}

pub fn count_words(s: &str) -> usize {
    s.split(is_space).filter(|w| !w.is_empty()).count()
}

pub fn is_cyrillic(c: char) -> bool {
    ('\u{400}'..='\u{4ff}').contains(&c)
}

/// Нижній регістр один-до-одного, щоб індекси символів не зсувалися.
pub fn lower(c: char) -> char {
    let mut it = c.to_lowercase();
    match (it.next(), it.next()) {
        (Some(l), None) => l,
        _ => c,
    }
}
