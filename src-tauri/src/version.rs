//! Порівняння версій за правилами semver (порт lib/semver.js).

use std::cmp::Ordering;

fn ids(s: &str) -> Vec<Result<u64, String>> {
    s.split('.').filter(|p| !p.is_empty()).map(|p| p.parse::<u64>().map_err(|_| p.to_string())).collect()
}

fn parse(s: &str) -> (Vec<Result<u64, String>>, Vec<Result<u64, String>>) {
    let s = s.trim_start_matches(['v', 'V']).split('+').next().unwrap_or("");
    let (core, pre) = s.split_once('-').unwrap_or((s, ""));
    let mut core = ids(core);
    while core.last() == Some(&Ok(0)) {
        core.pop(); // 1.5 == 1.5.0
    }
    (core, ids(pre))
}

pub fn is_newer(latest: &str, current: &str) -> bool {
    if latest.trim().is_empty() {
        return false;
    }
    let ((ac, ap), (bc, bp)) = (parse(latest), parse(current));
    // Похідний порядок Result: Ok < Err, тобто число нижче за рядок, як у semver.
    let order = ac.cmp(&bc).then_with(|| match (ap.is_empty(), bp.is_empty()) {
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ => ap.cmp(&bp),
    });
    order == Ordering::Greater
}

#[cfg(test)]
mod tests {
    use super::is_newer;

    #[test]
    fn follows_semver() {
        for (a, b) in [("v1.7.1", "1.7.0"), ("1.10.0", "1.9.9"), ("1.5.0", "1.5.0-beta"), ("1.5.0-beta.10", "1.5.0-beta.2"), ("2.0.0-alpha.1", "1.7.0")] {
            assert!(is_newer(a, b), "{a} > {b}");
            assert!(!is_newer(b, a), "{b} < {a}");
        }
        assert!(!is_newer("", "1.0.0") && !is_newer("1.5", "1.5.0") && !is_newer("v1.7.0", "1.7.0"));
    }
}
