"""Small ordinary calls for SQL operators, aliases, casts and additional documented forms."""


def forms(name, kind):
    if kind == "table" and name == "range":
        return ["SELECT * FROM range(0, 4, 2, 1)"]
    if kind == "scalar" and name == "overlay":
        return ["SELECT overlay('abc','x',2)", "SELECT overlay('abc','x',2,1)"]
    if kind not in ("scalar", "aggregate", "window"):
        return []
    if kind in ("aggregate", "window"):
        if name == "product":
            tail = " OVER ()" if kind == "window" else ""
            return [f"SELECT product(x){tail} FROM VALUES (2), (3) AS t(x)"]
        return []
    if name in {"bigint", "int", "tinyint", "smallint", "float", "double", "decimal"}:
        return [f"SELECT {name}('2')", f"SELECT {name}(2)"]
    if name in {"+", "-", "*", "/", "%", "div", "&", "|", "^", "<<", ">>", ">>>"}:
        exprs = [f"8 {name} 2"]
        if name in {"+", "-"}:
            exprs.append(f"{name} 2")
        return ["SELECT " + s for s in exprs]
    if name in {"=", "==", "!=", "<=>", "<", "<=", ">", ">="}:
        return [
            f"SELECT {left} {name} {right}"
            for left, right in (("'a'", "'b'"), ("X'61'", "X'62'"), ("1", "2"))
        ]
    if name in {"and", "or"}:
        return [f"SELECT TRUE {name} FALSE"]
    if name in {"not", "!"}:
        return [f"SELECT {name} FALSE"]
    if name in {"rand", "randn", "random"}:
        return [
            f"SELECT typeof({name}({seed})), {name}({seed}) IS NOT NULL"
            for seed in ("", "42")
        ]
    if name in {
        "curdate",
        "current_date",
        "current_timestamp",
        "localtimestamp",
        "now",
    }:
        return [f"SELECT typeof({name}()), {name}() IS NOT NULL"]
    if name in {"uuid", "spark_partition_id", "monotonically_increasing_id", "randstr"}:
        if name == "randstr":
            return [
                "SELECT typeof(randstr(4)), length(randstr(4))",
                "SELECT typeof(randstr(4,42)), length(randstr(4,42))",
            ]
        arg = ""
        return [f"SELECT typeof({name}({arg})), {name}({arg}) IS NOT NULL"]
    if name in {"instr", "contains", "startswith", "endswith", "locate", "find_in_set"}:
        calls = [f"{name}(left_s, 'a')", f"{name}('a', right_s)"]
        if name in {"contains", "startswith", "endswith"}:
            calls.extend(
                [
                    f"{name}(CAST(left_s AS BINARY), X'61')",
                    f"{name}(X'61', CAST(right_s AS BINARY))",
                ]
            )
        if name == "locate":
            calls.extend(["locate(left_s, 'aba', 2)", "locate('a', right_s, 2)"])
        return [
            "SELECT "
            + c
            + " FROM VALUES ('a', 'aba'), (NULL, NULL) AS t(left_s, right_s)"
            for c in calls
        ]
    if name in {
        "len",
        "length",
        "char_length",
        "character_length",
        "octet_length",
        "bit_length",
        "crc32",
    }:
        return [f"SELECT {name}('ab')", f"SELECT {name}(X'6162')"]
    if name in {
        "user",
        "session_user",
        "current_user",
        "version",
        "current_timezone",
        "current_catalog",
        "current_database",
        "current_schema",
        "input_file_block_length",
        "input_file_block_start",
        "input_file_name",
    }:
        return [f"SELECT typeof({name}())"]
    if name in {"aes_encrypt", "aes_decrypt", "try_aes_encrypt", "try_aes_decrypt"}:
        args = ["CAST(NULL AS BINARY)", "CAST(NULL AS BINARY)"]
        optional = ["'GCM'", "'DEFAULT'"]
        if name in {"aes_encrypt", "try_aes_encrypt"}:
            optional.append("CAST(NULL AS BINARY)")
        optional.append("CAST(NULL AS BINARY)")
        return [
            f"SELECT {name}(" + ", ".join(args + optional[:n]) + ")"
            for n in range(len(optional) + 1)
        ]
    if name in {"java_method", "reflect", "try_reflect"}:
        return [f"SELECT {name}('java.lang.Math','abs',-2)"]
    if name == "raise_error":
        return ["SELECT raise_error('ordinary example')"]
    by_name = {
        "~": ["~ 2"],
        "bitwise_not": ["bitwise_not(2)"],
        "binary": ["binary('ab')", "binary(X'6162')"],
        "boolean": ["boolean('true')", "boolean(1)"],
        "date": ["date('2020-01-02')"],
        "string": ["string(2)", "string(X'61')"],
        "timestamp": ["timestamp('2020-01-02 03:04:05')"],
        "time": ["time('03:04:05')"],
        "case": ["CASE 2 WHEN 2 THEN 'a' ELSE 'b' END"],
        "when": ["CASE WHEN TRUE THEN 'a' ELSE 'b' END"],
        "years": ["years(DATE '2020-01-02')"],
        "add_days": ["add_days(DATE '2020-01-02', 1)"],
        "add_years": ["add_years(DATE '2020-01-02', 1)"],
        "timestampdiff": [
            "timestampdiff(DAY, TIMESTAMP '2020-01-01', TIMESTAMP '2020-01-03')"
        ],
        "timestampadd": ["timestampadd(DAY, 2, TIMESTAMP '2020-01-01')"],
        "timediff": ["timediff(HOUR, TIMESTAMP '2020-01-01', TIMESTAMP '2020-01-02')"],
        "collate": ["collation(collate('ab', 'UTF8_BINARY'))"],
        "strpos": ["strpos('abc','b')"],
        "url_encode": ["url_encode('a b')"],
        "url_decode": ["url_decode('a+b')"],
        "try_url_decode": ["try_url_decode('a+b')"],
        "parse_url": [
            "parse_url('https://example.org/a','PATH')",
            "parse_url('https://example.org/?v=a','QUERY','v')",
        ],
        "session_window": ["session_window(TIMESTAMP '2020-01-01', '2 minutes')"],
        "shuffle": ["array_sort(shuffle(array('b','a')))"],
        "uniform": ["typeof(uniform(1, 4, 42)), uniform(1, 4, 42) BETWEEN 1 AND 4"],
        "random_poisson": ["typeof(random_poisson(2, 42))"],
        "deep_size": ["deep_size('ab')"],
        "array_contains_all": ["array_contains_all(array('a','b'),array('a'))"],
        "variant_to_json": ["variant_to_json(parse_json('42'))"],
        "assert_true": ["assert_true(TRUE)", "assert_true(TRUE, 'ordinary example')"],
        "schema_of_csv": ["schema_of_csv('a;b', map('sep',';'))"],
        "regexp_replace": ["regexp_replace('a-a','a','b',2)"],
        "window": [
            "window(TIMESTAMP '2020-01-01', '4 minutes', '2 minutes', '1 minute')"
        ],
        "try_parse_url": ["try_parse_url('https://example.org/?v=a','QUERY','v')"],
    }
    return ["SELECT " + expr for expr in by_name.get(name, [])]
