"""Attribute checked singleton-zone conversion phases on native macOS."""
from pathlib import Path
from statistics import median
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
import literal_utc_profile_1409 as literal
import time_conversion_pair_1409 as pair

profile = literal.profile
frozen = profile.frozen
EXTRA = {
    **literal.EXTRA,
    "fixed_zone_collect": "FixedZoneCollect",
    "named_zone_collect": "NamedZoneCollect",
    "calendar_project": "CalendarProject",
    "los_angeles_utc_lookup": "LosAngelesUtcLookup",
    "los_angeles_local_lookup": "LosAngelesLocalLookup",
    "empty_calendar_probe": "EmptyCalendarProbe",
}
MODES = ("spark-off", "spark-on")


def overlay(workspace, targets):
    paths, phases = literal.overlay(workspace, targets)
    sail = workspace / "vendor/sail/crates/sail-function/src/scalar/datetime/convert_tz.rs"
    source = paths[sail]
    replace = frozen.mac_build.replace
    marker = "impl ResolvedTimeZone {"
    helper = """fn calendar_probe<T>(phase: Phase, micros: i64, residue: i64, operation: impl FnOnce() -> T) -> T {
    if micros.rem_euclid(257) == residue {
        probe::time(Phase::EmptyCalendarProbe, 1, || std::hint::black_box(micros));
        probe::time(phase, 1, operation)
    } else {
        operation()
    }
}

"""
    source = replace(source, marker, helper + marker)
    project = "    fn project_local(&self, micros: i64) -> Result<Option<ProjectedLocalTime>> {\n"
    start = source.index(project) + len(project)
    stop = source.index("\n    }\n\n    fn check_boundary_zone", start)
    body = source[start:stop]
    body = replace(
        body, "        let offset = self.utc_offset(&utc);",
        """        let offset = if *self == Self::Region(Tz::America__Los_Angeles) {
            calendar_probe(Phase::LosAngelesUtcLookup, micros, 1, || self.utc_offset(&utc))
        } else {
            self.utc_offset(&utc)
        };""",
    )
    source = (
        source[:start] + "        calendar_probe(Phase::CalendarProject, micros, 0, || {\n"
        + "\n".join("    " + line if line else line for line in body.splitlines())
        + "\n        })" + source[stop:]
    )
    source = replace(
        source,
        "                disambiguate_local_datetime(local, zone).map(|dt| dt.fixed_offset())",
        """                let resolve = || disambiguate_local_datetime(local, zone).map(|dt| dt.fixed_offset());
                if *zone == Tz::America__Los_Angeles {
                    calendar_probe(Phase::LosAngelesLocalLookup, local.and_utc().timestamp_micros(), 1, resolve)
                } else {
                    resolve()
                }""",
    )
    start = source.index("fn convert_singleton_zones(")
    end = source.index("\n// TODO: Support Spark's full i64 microsecond range", start)
    singleton = source[start:end]
    first = singleton.index("            timestamps\n")
    last = singleton.index("\n        }\n", first)
    fixed = singleton[first:last]
    singleton = singleton[:first] + (
        "            probe::time(Phase::FixedZoneCollect, timestamps.len(), || {\n"
        + "\n".join("    " + line for line in fixed.splitlines()) + "\n            })"
    ) + singleton[last:]
    named = """        _ => timestamps
            .iter()
            .map(|value| match value {
                Some(value) => convert(value),
                None => Ok(None),
            })
            .collect(),"""
    singleton = replace(singleton, named, """        _ => probe::time(Phase::NamedZoneCollect, timestamps.len(), || {
            timestamps
                .iter()
                .map(|value| match value {
                    Some(value) => convert(value),
                    None => Ok(None),
                })
                .collect()
        }),""")
    paths[sail] = source[:start] + singleton + source[end:]
    return paths, phases


def preflight(args, protocol, receipt, cases):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    plain = frozen.REPO / Path(protocol["reference_proof"])
    assert frozen.mac_build.digest(plain) == protocol["reference_proof_sha256"]
    reference = frozen.cells.read(plain)["observations"]
    results = {}
    for case in cases:
        key = case["id"]
        observed = pair.observe(args.release / "functions", key, MODES, args.output / key,
                                deadline, protocol["preflight_process_seconds"])
        assert "reason" not in observed
        baseline = reference[key][protocol["reference_arm"]]
        assert baseline["input_rows"] == observed["input_rows"]
        for mode in MODES:
            assert all(observed["modes"][mode][field] == baseline["modes"][mode][field]
                       for field in ("types", "rows_sha256"))
        ansi_off, ansi_on = (observed["modes"][mode]["types"] for mode in MODES)
        assert ansi_off == ansi_on
        results[key] = {**observed, "status": "eligible", "types": ansi_off}
    frozen.cells.write(args.output / "proof.json", {
        "protocol_sha256": frozen.mac_build.digest(args.protocol), "release": receipt,
        "cases": results,
    })


def phase_result(records, rows):
    return {name: median(record[name][0] / rows for record in records) for name in records[0]}


if __name__ == "__main__":
    with (
        patch.multiple(profile, EXTRA=EXTRA, overlay=overlay, phase_result=phase_result, __file__=__file__, __doc__=__doc__),
        patch.multiple(frozen, MANIFEST=pair.MANIFEST, MODES=MODES, preflight=preflight),
    ):
        profile.main()
