"""Record resolved Spark input types and directly literal arguments without rendering SQL values."""

ALIASES = {
    "&": "bitwiseand",
    "|": "bitwiseor",
    "^": "bitwisexor",
    "!": "not",
    "+": "add",
    "-": "subtract",
    "*": "multiply",
    "/": "divide",
    "%": "remainder",
    "=": "equalto",
    "==": "equalto",
    "<=>": "equalnullsafe",
    ">": "greaterthan",
    "<": "lessthan",
    "<=": "lessthanorequal",
    ">=": "greaterthanorequal",
    "!=": "equalto",
    "~": "bitwisenot",
    "when": "casewhen",
    "case": "casewhen",
    "<<": "shiftleft",
    ">>": "shiftright",
    ">>>": "shiftrightunsigned",
}


def seq(x):
    it = x.iterator()
    while it.hasNext():
        yield it.next()


def resolved(df, name, doc):
    result = []
    target = doc.get("expression_class", "")

    def expr(e):
        klass = e.getClass().getName()
        pretty = e.prettyName().lower()
        children = list(seq(e.children()))
        if (
            pretty == name
            or klass == target
            or klass.split(".")[-1].lower() == ALIASES.get(name)
            or (
                name
                in {
                    "int",
                    "bigint",
                    "binary",
                    "date",
                    "decimal",
                    "double",
                    "float",
                    "boolean",
                    "smallint",
                    "string",
                    "time",
                    "timestamp",
                    "tinyint",
                }
                and pretty == "cast"
            )
        ):
            inputs = [c.dataType().catalogString() for c in children]
            item = dict(
                inputs=inputs,
                literal_positions=[
                    i for i, c in enumerate(children, 1) if c.prettyName() == "literal"
                ],
                expression=klass.rsplit(".", 1)[-1],
            )
            if item not in result:
                result.append(item)
        for child in children:
            expr(child)

    def plan(node):
        for e in seq(node.expressions()):
            expr(e)
        for child in seq(node.children()):
            plan(child)

    plan(df._jdf.queryExecution().analyzed())
    return result
