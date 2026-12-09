//! Restricted statement parsing for bare identifier projections.

use chumsky::Parser;
use chumsky::input::Input;
use sail_sql_parser::ast::statement::Statement;
use sail_sql_parser::lexer::create_lexer;
use sail_sql_parser::options::ParserOptions;
use sail_sql_parser::parser::create_identifier_projection_parser;
use sail_sql_parser::token::{Keyword, Punctuation, Token};

// The lexer also represents numeric literals as words. Require an identifier start.
pub(crate) fn is_identifier_projection<S>(tokens: &[(Token<'_>, S)]) -> bool {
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

// The token check remains authoritative. This probe only avoids running the
// restricted parser for statements outside its simple input form.
pub(crate) fn has_identifier_projection_shape(s: &str) -> bool {
    let whitespace = |c: char| c.is_ascii_whitespace();
    let Some((select, body)) = s.trim_ascii().split_once(whitespace) else {
        return false;
    };
    let Some((projection_and_from, table)) = body.rsplit_once(whitespace) else {
        return false;
    };
    let Some((projection, from)) = projection_and_from.trim_ascii_end().rsplit_once(whitespace)
    else {
        return false;
    };
    let bare = |name: &str| {
        let name = name.trim_ascii();
        name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            && Keyword::get(name).is_none()
    };
    select.eq_ignore_ascii_case("select")
        && from.eq_ignore_ascii_case("from")
        && bare(table)
        && projection.split(',').all(bare)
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
