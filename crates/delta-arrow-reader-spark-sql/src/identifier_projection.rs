//! Differential checks for the restricted identifier projection.

#[cfg(test)]
mod tests {
    use sail_sql_analyzer::parser::parse_statements;
    use sail_sql_parser::identifier_projection::try_parse_identifier_projection;

    fn check(sql: &str) {
        let actual = try_parse_identifier_projection(sql)
            .map(|statement| vec![statement])
            .map_or_else(|| parse_statements(sql), Ok);
        let expected = parse_statements(sql);
        assert_eq!(format!("{actual:?}"), format!("{expected:?}"), "{sql}");
    }

    #[test]
    fn bare_projection_uses_the_original_identifier_ast_and_spans() {
        for sql in [
            "SELECT k,n,label FROM left_inputs",
            " SeLeCt left_col, /* source */ right_col FrOm left_inputs ",
            "SELECT K FROM SomeTable",
            "SELECT k AS n FROM left_inputs",
            "SELECT * FROM left_inputs",
            "SELECT k FROM left_inputs WHERE k IS NULL",
            "SELECT 1 FROM left_inputs",
            "SELECT 1e3 FROM left_inputs",
            "SELECT 12L FROM left_inputs",
            "SELECT _x2 FROM left_inputs",
            "SELECT `k` FROM left_inputs",
            "SELECT NULL FROM left_inputs",
            "SELECT EXISTS (SELECT 1)",
            "SELECT k, FROM left_inputs",
            "SELECT k FROM left_inputs; SELECT n FROM left_inputs",
        ] {
            check(sql);
        }
    }

    #[test]
    fn scoped_parser_keeps_qualified_and_commented_queries() {
        for sql in [
            "SELECT /* keep the comment */ k FROM left_inputs",
            "SELECT l.k,l.n,(SELECT MAX(r.w) FROM right_inputs r WHERE r.k=l.k) AS largest FROM left_inputs l",
            "SELECT k FROM left_inputs WHERE n > 0",
            "SELECT 1 FROM left_inputs",
            "SELECT NULL FROM left_inputs",
            "SELECT DISTINCT k FROM left_inputs",
            "SELECT k FROM left_inputs UNION ALL SELECT k FROM right_inputs",
        ] {
            assert!(try_parse_identifier_projection(sql).is_none(), "{sql}");
            check(sql);
        }
        assert!(try_parse_identifier_projection("SELECT k, n FROM left_inputs").is_some());
    }
}
