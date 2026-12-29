//! Flat disjunction of conjunctions, with term, prefix and phrase atoms.
use crate::tokenizer::{Token, Tokenizer};
#[derive(Debug)]
pub(crate) struct Atom {
    pub words: Vec<String>,
    pub prefix: bool,
    pub negative: bool,
}
pub(crate) type Query = Vec<Vec<Atom>>;
pub(crate) fn parse(input: &str, tok: Tokenizer) -> Query {
    let mut groups: Query = vec![];
    let mut and = false;
    let mut negative = false;
    let mut rest = input.trim_start();
    while !rest.is_empty() {
        if let Some(tail) = rest.strip_prefix('-') {
            negative = true;
            and = true;
            rest = tail.trim_start();
            continue;
        }
        let phrase = rest.starts_with('"');
        let (part, tail) = if let Some(p) = rest.strip_prefix('"') {
            p.split_once('"').unwrap_or((p, ""))
        } else {
            rest.split_once(char::is_whitespace).unwrap_or((rest, ""))
        };
        rest = tail.trim_start();
        if !phrase {
            match part {
                "AND" => {
                    and = true;
                    continue;
                }
                "OR" => {
                    and = false;
                    continue;
                }
                "NOT" => {
                    negative = true;
                    and = true;
                    continue;
                }
                _ => (),
            }
        }
        let words = tok.tokenize(part);
        if words.is_empty() {
            continue;
        }
        let prefix = !phrase && part.ends_with('*');
        let mut add = |words| {
            if groups.is_empty() || !and {
                groups.push(vec![]);
            }
            if let Some(g) = groups.last_mut() {
                g.push(Atom {
                    words,
                    prefix,
                    negative,
                });
            }
            and = false;
        };
        if phrase {
            add(words);
        } else {
            for w in words {
                add(vec![w]);
            }
        }
        negative = false;
    }
    groups
}
fn marks(tokens: &[Token], query: &Query) -> Vec<bool> {
    let mut mask = vec![false; tokens.len()];
    for a in query.iter().flatten().filter(|a| !a.negative) {
        for (i, span) in tokens.windows(a.words.len()).enumerate() {
            if span.iter().zip(&a.words).all(|(t, w)| {
                if a.prefix {
                    t.term.starts_with(w)
                } else {
                    t.term == *w
                }
            }) {
                mask[i..i + span.len()].fill(true);
            }
        }
    }
    mask
}
pub(crate) fn preview(
    text: &str,
    query: &str,
    open: &str,
    close: &str,
    snippet: Option<(&str, usize)>,
) -> String {
    let tokens = Tokenizer::Standard.tokens(text);
    if tokens.is_empty() {
        return text.to_owned();
    }
    let mask = marks(&tokens, &parse(query, Tokenizer::Standard));
    let (ellipsis, count) = snippet.unwrap_or(("", tokens.len()));
    let n = count.min(tokens.len());
    if n == 0 {
        return String::new();
    }
    let focus = mask.iter().position(|&v| v).unwrap_or_default();
    let start = focus.saturating_sub(n / 3).min(tokens.len() - n);
    let end = start + n;
    let mut out = String::new();
    let mut cursor = if start > 0 {
        out.push_str(ellipsis);
        tokens[start].start
    } else {
        0
    };
    for i in start..end {
        if mask[i] {
            let token = &tokens[i];
            out.push_str(&text[cursor..token.start]);
            out.push_str(open);
            out.push_str(&text[token.start..token.end]);
            out.push_str(close);
            cursor = token.end;
        }
    }
    if end < tokens.len() {
        out.push_str(&text[cursor..tokens[end - 1].end]);
        out.push_str(ellipsis);
    } else {
        out.push_str(&text[cursor..]);
    }
    out
}
