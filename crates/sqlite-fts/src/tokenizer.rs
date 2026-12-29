//! Unicode word boundaries and the original English Porter suffix rules.
use crate::{Error, invalid};

/// Normalization persisted with an index.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Tokenizer {
    /// Lowercase maximal Unicode alphanumeric runs.
    #[default]
    Standard,
    /// Apply English Porter stemming to ASCII words.
    Porter,
    /// Additionally split lower-to-uppercase boundaries.
    Code,
}
pub(crate) struct Token {
    pub start: usize,
    pub end: usize,
    pub term: String,
}
impl Tokenizer {
    pub(crate) fn parse(name: &str) -> Result<Self, Error> {
        match name {
            "Standard" => Ok(Self::Standard),
            "Porter" => Ok(Self::Porter),
            "Code" => Ok(Self::Code),
            _ => Err(invalid("unknown tokenizer")),
        }
    }
    /// Return normalized search terms in input order.
    #[must_use]
    pub fn tokenize(self, text: &str) -> Vec<String> {
        self.tokens(text).into_iter().map(|t| t.term).collect()
    }
    pub(crate) fn tokens(self, text: &str) -> Vec<Token> {
        let mut out = Vec::new();
        let mut start = None;
        let mut lower = false;
        for (i, ch) in text.char_indices().chain([(text.len(), ' ')]) {
            if (!ch.is_alphanumeric() || (self == Self::Code && lower && ch.is_uppercase()))
                && let Some(pos) = start.take()
            {
                let mut term = text[pos..i].to_lowercase();
                if self == Self::Porter
                    && term.len() > 2
                    && term.bytes().all(|b| b.is_ascii_lowercase())
                {
                    stem(&mut term);
                }
                out.push(Token {
                    start: pos,
                    end: i,
                    term,
                });
            }
            if ch.is_alphanumeric() {
                start.get_or_insert(i);
            }
            lower = ch.is_lowercase();
        }
        out
    }
}

fn vowels(word: &str) -> impl Iterator<Item = bool> + '_ {
    let mut last = true;
    word.bytes().map(move |ch| {
        last = matches!(ch, b'a' | b'e' | b'i' | b'o' | b'u') || (ch == b'y' && !last);
        last
    })
}
fn measure(word: &str) -> usize {
    let mut prev = false;
    vowels(word)
        .filter(|&v| {
            let count = prev && !v;
            prev = v;
            count
        })
        .count()
}
fn cvc(word: &str) -> bool {
    word.len() >= 3
        && !word.ends_with(['w', 'x', 'y'])
        && vowels(word).skip(word.len() - 3).eq([false, true, false])
}
fn replace(word: &mut String, rules: &[(&str, &str)], min: usize) {
    for &(suffix, new) in rules {
        if let Some(base) = word.strip_suffix(suffix) {
            if (suffix != "ion" || base.ends_with(['s', 't'])) && measure(base) >= min {
                word.truncate(base.len());
                word.push_str(new);
            }
            break;
        }
    }
}
fn inflections(word: &mut String) {
    if word.ends_with("sses") || word.ends_with("ies") {
        word.truncate(word.len() - 2);
    } else if !word.ends_with("ss") && word.ends_with('s') {
        word.pop();
    }
    if let Some(base) = word.strip_suffix("eed") {
        if measure(base) > 0 {
            word.pop();
        }
    } else if let Some(base) = word.strip_suffix("ed").or_else(|| word.strip_suffix("ing"))
        && vowels(base).any(|v| v)
    {
        word.truncate(base.len());
        let bytes = word.as_bytes();
        if ["at", "bl", "iz"].iter().any(|s| word.ends_with(s)) {
            word.push('e');
        } else if bytes.len() >= 2
            && bytes.last() == bytes.get(bytes.len() - 2)
            && vowels(word).last() == Some(false)
        {
            if !word.ends_with(['l', 's', 'z']) {
                word.pop();
            }
        } else if measure(word) == 1 && cvc(word) {
            word.push('e');
        }
    }
    if let Some(base) = word.strip_suffix('y')
        && vowels(base).any(|v| v)
    {
        word.pop();
        word.push('i');
    }
}
fn stem(word: &mut String) {
    inflections(word);
    replace(
        word,
        &[
            ("ational", "ate"),
            ("tional", "tion"),
            ("enci", "ence"),
            ("anci", "ance"),
            ("izer", "ize"),
            ("bli", "ble"),
            ("alli", "al"),
            ("entli", "ent"),
            ("eli", "e"),
            ("ousli", "ous"),
            ("ization", "ize"),
            ("ation", "ate"),
            ("ator", "ate"),
            ("alism", "al"),
            ("iveness", "ive"),
            ("fulness", "ful"),
            ("ousness", "ous"),
            ("aliti", "al"),
            ("iviti", "ive"),
            ("biliti", "ble"),
            ("logi", "log"),
        ],
        1,
    );
    replace(
        word,
        &[
            ("icate", "ic"),
            ("ative", ""),
            ("alize", "al"),
            ("iciti", "ic"),
            ("ical", "ic"),
            ("ful", ""),
            ("ness", ""),
        ],
        1,
    );
    replace(
        word,
        &[
            ("al", ""),
            ("ance", ""),
            ("ence", ""),
            ("er", ""),
            ("ic", ""),
            ("able", ""),
            ("ible", ""),
            ("ant", ""),
            ("ement", ""),
            ("ment", ""),
            ("ent", ""),
            ("ion", ""),
            ("ou", ""),
            ("ism", ""),
            ("ate", ""),
            ("iti", ""),
            ("ous", ""),
            ("ive", ""),
            ("ize", ""),
        ],
        2,
    );
    if let Some(base) = word.strip_suffix('e')
        && (measure(base) > 1 || (measure(base) == 1 && !cvc(base)))
    {
        word.pop();
    }
    if word.ends_with("ll") && measure(word) > 1 {
        word.pop();
    }
}
