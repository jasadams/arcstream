//! Splits a job's SQL into its transformation and its table setup, and colours it.

/// A job's SQL in the two parts the details show.
pub struct Parts {
    /// The file's opening comment, the views and the INSERT.
    pub transformation: Vec<&'static str>,
    /// The source, destination and state table declarations.
    pub setup: Vec<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Token {
    Plain,
    Keyword,
    Type,
    Function,
    Text,
    Number,
    Comment,
}

impl Token {
    pub fn class(self) -> Option<&'static str> {
        match self {
            Token::Plain => None,
            Token::Keyword => Some("sql-keyword"),
            Token::Type => Some("sql-type"),
            Token::Function => Some("sql-function"),
            Token::Text => Some("sql-string"),
            Token::Number => Some("sql-number"),
            Token::Comment => Some("sql-comment"),
        }
    }
}

const KEYWORDS: &[&str] = &[
    "ALWAYS", "AND", "ARRAY", "AS", "ASC", "BETWEEN", "BY", "CASE", "CREATE", "DAY", "DESC", "ELSE",
    "END", "FILTER", "FOR", "FROM", "GENERATED", "GROUP", "INSERT", "INTERVAL", "INTO", "IS", "JOIN",
    "KEY", "LEFT", "MATCHED", "MERGE", "NOT", "NULL", "ON", "OR", "ORDER", "PARTITION", "PRIMARY",
    "RETURNING", "SELECT", "SET", "STATE", "STORED", "TABLE", "THEN", "UPDATE", "USING", "VALUES",
    "VIEW", "WATERMARK", "WHEN", "WHERE", "WITH",
];
const TYPES: &[&str] = &["BIGINT", "DATE", "DOUBLE", "STRING", "TEXT", "TIMESTAMP", "VARCHAR"];

/// The SQL as coloured pieces which, joined, are the input unchanged.
pub fn tokens(sql: &str) -> Vec<(Token, &str)> {
    let bytes = sql.as_bytes();
    let mut tokens: Vec<(Token, &str)> = Vec::new();
    let mut at = 0;
    let word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    while at < bytes.len() {
        let start = at;
        let first = bytes[at];
        let token = if sql[at..].starts_with("--") {
            at = sql[at..].find('\n').map_or(bytes.len(), |end| at + end);
            Token::Comment
        } else if first == b'\'' {
            at += 1;
            // A doubled quote reads as two strings side by side, coloured alike.
            at = sql[at..].find('\'').map_or(bytes.len(), |end| at + end + 1);
            Token::Text
        } else if word(first) {
            while at < bytes.len() && word(bytes[at]) {
                at += 1;
            }
            let upper = sql[start..at].to_ascii_uppercase();
            if first.is_ascii_digit() {
                Token::Number
            } else if sql[..start].ends_with('.') {
                // A column or field, such as `window.end`, whatever it is called.
                Token::Plain
            } else if KEYWORDS.contains(&upper.as_str()) {
                Token::Keyword
            } else if TYPES.contains(&upper.as_str()) {
                Token::Type
            } else if bytes.get(at) == Some(&b'(') {
                Token::Function
            } else {
                Token::Plain
            }
        } else {
            // Everything else runs to the next thing that could be coloured.
            at += sql[at..].chars().next().map_or(1, char::len_utf8);
            while at < bytes.len()
                && !word(bytes[at])
                && bytes[at] != b'\''
                && !sql[at..].starts_with("--")
            {
                at += sql[at..].chars().next().map_or(1, char::len_utf8);
            }
            Token::Plain
        };
        tokens.push((token, &sql[start..at]));
    }
    tokens
}

/// The statements of a file, each with the comments above it and its semicolon. Comments
/// and strings may contain semicolons, which do not end a statement.
fn statements(sql: &str) -> Vec<&str> {
    let mut statements = Vec::new();
    let mut start = 0;
    let mut at = 0;
    for (token, text) in tokens(sql) {
        if token == Token::Plain {
            for (index, _) in text.match_indices(';') {
                statements.push(sql[start..at + index + 1].trim());
                start = at + index + 1;
            }
        }
        at += text.len();
    }
    let rest = sql[start..].trim();
    if !rest.is_empty() {
        statements.push(rest);
    }
    statements
}

/// The words of a statement, without its comments.
fn words(statement: &str) -> impl Iterator<Item = &str> {
    tokens(statement)
        .into_iter()
        .filter(|(token, _)| *token != Token::Comment)
        .flat_map(|(_, text)| text.split_whitespace())
}

fn declares_a_table(statement: &str) -> bool {
    let head: Vec<&str> = words(statement).take(3).collect();
    matches!(head.as_slice(), ["CREATE", "TABLE", ..] | ["CREATE", "STATE", "TABLE"])
}

/// The leading comment lines of a file, and what follows them.
fn split_opening_comment(sql: &str) -> (&str, &str) {
    let end: usize = sql
        .split_inclusive('\n')
        .take_while(|line| line.starts_with("--"))
        .map(str::len)
        .sum();
    (sql[..end].trim_end(), &sql[end..])
}

pub fn parts(sql: &'static str) -> Parts {
    let (opening, body) = split_opening_comment(sql);
    let (setup, views): (Vec<_>, Vec<_>) =
        statements(body).into_iter().partition(|s| declares_a_table(s));
    let transformation = [opening]
        .into_iter()
        .filter(|c| !c.is_empty())
        .chain(views)
        .collect();
    Parts { transformation, setup }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components::pipeline::model::{
        IDENTITY_SQL, MERGES_SQL, PROFILES_SQL, SESSIONS_SQL, UNIFIED_SQL,
    };

    const FILES: [&str; 5] = [IDENTITY_SQL, UNIFIED_SQL, MERGES_SQL, SESSIONS_SQL, PROFILES_SQL];

    #[test]
    fn colouring_keeps_the_sql_as_it_is() {
        for sql in FILES {
            assert_eq!(tokens(sql).iter().map(|(_, text)| *text).collect::<String>(), sql);
        }
    }

    #[test]
    fn semicolons_in_comments_and_strings_do_not_end_a_statement() {
        let sql = "-- a; b\nSELECT 'x;y' -- c;\nFROM t; SELECT 2;";
        assert_eq!(statements(sql), ["-- a; b\nSELECT 'x;y' -- c;\nFROM t;", "SELECT 2;"]);
        assert!(PROFILES_SQL.lines().any(|l| l.starts_with("--") && l.contains(';')));
    }

    #[test]
    fn every_statement_is_in_exactly_one_part() {
        for sql in FILES {
            let (opening, body) = split_opening_comment(sql);
            let all = statements(body);
            let parts = parts(sql);
            let views = &parts.transformation[usize::from(!opening.is_empty())..];
            assert_eq!(views.len() + parts.setup.len(), all.len());
            for statement in &all {
                let shown = views.iter().chain(&parts.setup).filter(|s| *s == statement).count();
                assert_eq!(shown, 1, "{statement}");
                assert!(statement.ends_with(';'), "{statement}");
            }
            // Nothing of the file is lost between the statements.
            let kept: String = [opening].iter().chain(&all).flat_map(|s| s.split_whitespace()).collect();
            assert_eq!(kept, sql.split_whitespace().collect::<String>());
            for statement in views {
                let head: Vec<&str> = words(statement).take(2).collect();
                assert!(
                    matches!(head.as_slice(), ["CREATE", "VIEW"] | ["INSERT", "INTO"]),
                    "{head:?}"
                );
            }
            assert!(!views.is_empty() && !parts.setup.is_empty());
        }
    }

    #[test]
    fn a_field_named_like_a_keyword_is_not_coloured() {
        assert!(tokens("window.end").iter().all(|(token, _)| *token == Token::Plain));
    }

    #[test]
    fn words_are_coloured_by_what_they_are() {
        let got = tokens("SELECT COUNT(*), 'a' FROM t -- n\nWHERE x > 30");
        let coloured: Vec<(Token, &str)> =
            got.into_iter().filter(|(t, _)| *t != Token::Plain).collect();
        assert_eq!(
            coloured,
            [
                (Token::Keyword, "SELECT"),
                (Token::Function, "COUNT"),
                (Token::Text, "'a'"),
                (Token::Keyword, "FROM"),
                (Token::Comment, "-- n"),
                (Token::Keyword, "WHERE"),
                (Token::Number, "30"),
            ]
        );
    }
}
