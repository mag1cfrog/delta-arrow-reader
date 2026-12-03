"""Separate the three numeric-to-decimal casts in the frozen division statement."""

import numeric_profile

build = numeric_profile.build
PHASES = (*numeric_profile.PHASES, "WidenDecimalCast", "OtherDecimalCast")


def overlay(workspace, targets):
    original = numeric_profile.PHASES
    try:
        numeric_profile.PHASES = PHASES
        paths = numeric_profile.overlay(workspace, targets)
    finally:
        numeric_profile.PHASES = original

    cast = workspace / "vendor/sail/crates/sail-function/src/scalar/spark_decimal_cast.rs"
    paths[cast] = build.replace(
        paths[cast],
        "DataType::Decimal128(_, _) => Phase::FinalDecimalCast,",
        """DataType::Decimal128(15, 2) => Phase::WidenDecimalCast,
            DataType::Decimal128(21, 2) => Phase::FinalDecimalCast,
            DataType::Decimal128(_, _) => Phase::OtherDecimalCast,""",
    )
    return paths
