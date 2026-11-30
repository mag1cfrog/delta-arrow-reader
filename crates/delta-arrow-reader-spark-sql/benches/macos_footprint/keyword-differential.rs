use std::collections::BTreeSet;
use std::io::{self, BufRead, BufWriter, Write};

use chumsky::Parser;
use chumsky::error::Rich;
use chumsky::extra::Err;
use sail_sql_parser::lexer::create_lexer;
use sail_sql_parser::options::ParserOptions;
use sail_sql_parser::token::Keyword;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut out = BufWriter::new(io::stdout().lock());
    let keywords: BTreeSet<_> = include_str!("../data/keywords.txt")
        .lines()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.starts_with('#'))
        .collect();

    let mut spellings = BTreeSet::from([
        String::new(),
        "ſelect".into(),
        "ın".into(),
        "İn".into(),
        "选择".into(),
    ]);
    for &word in &keywords {
        let mixed = word
            .chars()
            .enumerate()
            .map(|(i, ch)| {
                if i % 2 == 0 {
                    ch.to_ascii_lowercase()
                } else {
                    ch
                }
            })
            .collect::<String>();
        spellings.extend([
            word.to_owned(),
            word.to_ascii_lowercase(),
            mixed,
            format!("{word}_"),
            format!("_{word}"),
            word[1..].to_owned(),
        ]);
    }
    for spelling in spellings {
        let upper = spelling.to_uppercase();
        let token = Keyword::get(&spelling);
        assert_eq!(
            token.as_ref().map(Keyword::as_str),
            keywords.get(upper.as_str()).copied()
        );
        let flags = token.map(|k| {
            (
                k,
                k.is_reserved_in_ansi_mode(),
                k.is_reserved_for_column_alias(),
                k.is_reserved_for_table_alias(),
            )
        });
        writeln!(out, "keyword {spelling:?} {flags:?}")?;
    }

    for (index, line) in io::stdin().lock().lines().enumerate() {
        let sql: String = serde_json::from_str(&line?)?;
        for flags in 0..8 {
            let options = ParserOptions {
                allow_dual_quote_escape: flags & 1 != 0,
                allow_triple_quote_string: flags & 2 != 0,
                allow_double_quote_identifier: flags & 4 != 0,
            };
            let lexer = create_lexer::<_, Err<Rich<_, _>>>(&options);
            let (tokens, errors) = lexer.parse(sql.as_str()).into_output_errors();
            writeln!(out, "sql {index} {flags} {tokens:?} {errors:?}")?;
        }
    }
    out.flush()?;
    Ok(())
}
