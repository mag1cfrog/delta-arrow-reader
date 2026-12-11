//! Restricted statement parsing for bare identifier projections.

use crate::ast::statement::Statement;
use crate::lexer::create_lexer;
use crate::options::ParserOptions;
use crate::parser::create_identifier_projection_parser;
use crate::token::{Keyword, Punctuation, Token};
use chumsky::Parser;
use chumsky::input::Input;

// The lexer also represents numeric literals as words. Require an identifier start.
fn is_identifier_projection<S>(tokens: &[(Token<'_>, S)]) -> bool {
    let mut tokens = tokens
        .iter()
        .map(|(token, _)| token)
        .filter(|t| !t.is_whitespace());
    let bare = |token: Option<&Token<'_>>| {
        matches!(token, Some(Token::Word { raw, keyword: None })
            if raw.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
                && raw.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
    };
    if !matches!(
        tokens.next(),
        Some(Token::Word {
            keyword: Some(Keyword::Select),
            ..
        })
    ) {
        return false;
    }
    loop {
        if !bare(tokens.next()) {
            return false;
        }
        match tokens.next() {
            Some(Token::Punctuation(Punctuation::Comma)) => continue,
            Some(Token::Word {
                keyword: Some(Keyword::From),
                ..
            }) => {
                return bare(tokens.next()) && tokens.next().is_none();
            }
            _ => return false,
        }
    }
}

// Reject a non-projection as soon as its first incompatible token appears.
fn has_identifier_projection_shape(s: &str) -> bool {
    fn word(s: &str) -> Option<(&str, &str)> {
        let s = s.trim_ascii_start();
        let len = s
            .bytes()
            .take_while(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
            .count();
        (len != 0).then(|| s.split_at(len))
    }

    fn bare(s: &str) -> bool {
        s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') && Keyword::get(s).is_none()
    }

    let Some((select, mut input)) = word(s) else {
        return false;
    };
    if !select.eq_ignore_ascii_case("select") {
        return false;
    }

    loop {
        let Some((column, rest)) = word(input) else {
            return false;
        };
        if !bare(column) {
            return false;
        }
        if let Some(rest) = rest.trim_ascii_start().strip_prefix(',') {
            input = rest;
            continue;
        }

        let Some((from, rest)) = word(rest) else {
            return false;
        };
        if !from.eq_ignore_ascii_case("from") {
            return false;
        }
        let Some((table, rest)) = word(rest) else {
            return false;
        };
        return bare(table) && rest.trim_ascii_start().is_empty();
    }
}

/// Parse a complete bare identifier projection when it matches the restricted grammar.
#[inline(never)]
pub fn try_parse_identifier_projection(s: &str) -> Option<Statement> {
    if !has_identifier_projection_shape(s) {
        return None;
    }
    let options = ParserOptions::default();
    let lexer = create_lexer::<_, chumsky::extra::Err<chumsky::error::EmptyErr>>(&options);
    let tokens = lexer.parse(s).into_result().ok()?;
    if !is_identifier_projection(&tokens) {
        return None;
    }
    let tokens = tokens
        .as_slice()
        .map((s.len()..s.len()).into(), |(token, span)| (token, span));
    let mut statements = create_identifier_projection_parser(&options)
        .parse(tokens)
        .into_result()
        .ok()?;
    let statement = statements.pop()?;
    statements.is_empty().then_some(statement)
}
