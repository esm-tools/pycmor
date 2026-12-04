#!/usr/bin/env python3
"""
Repoint the 17 HR pycmor tier yamls at a different model run + year.

Reads each `awi-esm3-veg-hr-variables/<tier>/cmip7_awiesm3-veg-hr*.yaml`,
swaps the hard-coded HR_test_01 paths to the requested run, and adds a
year filter to the input regex `pattern:` entries:

  - FESOM patterns          \\.fesom\\..*\\.nc      ->  \\.fesom\\.<YEAR>\\.nc
  - OIFS  patterns          atm[...]_.*\\.nc        ->  atm[...]_<YEAR>-<YEAR>\\.nc
  - LPJ-GUESS patterns      */run1/*.out            ->  unchanged (per-var file
                                                       contains all years)

Outputs the modified yamls into <workdir>, leaving the source tree clean.

Usage:
  repoint_hr_year.py <RUN_NAME_OR_ABSPATH> <YEAR> <WORKDIR> [EXPERIMENT]

EXPERIMENT (or the EXPERIMENT env var) selects the metadata profile
written into `inherit:` — default piControl, which is what the source
yamls already carry. Use `historical` for a branch-off run.

MODEL (env var, default hr) selects the model: hr reads
awi-esm3-veg-hr-variables/, lr reads awi-esm3-lr-variables/ and fills in
its EMD placeholders. See MODELS.

Examples:
  repoint_hr_year.py Test_16n 1587 /scratch/$USER/cmorize_Test_16n_y1587
  MODEL=lr repoint_hr_year.py pi 1850 /scratch/$USER/pycmor_lr/pi_y1850/yamls
  repoint_hr_year.py /work/bb1469/.../runtime/awiesm3-develop/Test_16n 1587 ./out
"""
from __future__ import annotations

import json
import os
import pathlib
import re
import sys

REPO = pathlib.Path(__file__).resolve().parent.parent
SRC_DIR = REPO / "awi-esm3-veg-hr-variables"
# The token to swap in the source yamls' hardcoded data paths.
# Must match what's literally in awi-esm3-veg-hr-variables/<tier>/*.yaml today
# (current: ``Final_CMIP7_IO_Test_01``). If the hardcoded path drifts, update
# this string. Run ``grep -h 'data_path:' awi-esm3-veg-hr-variables/*/*.yaml |
# awk -F/ '{print $(NF-1)}' | sort -u`` to find the current value.
OLD_RUN_TOKEN = "Final_CMIP7_IO_Test_01"
RUNTIME_ROOT = "/work/bb1469/a270092/runtime/awiesm3-develop"

# Model profiles, selected with the MODEL env var (default hr).
#
# Each model has its own tier tree, whose yamls hardcode one template run
# (runtime_root/old_run_token) that repointing swaps for the requested run.
# runtime_root also resolves relative run names. ``hr`` is the values above,
# unchanged, so the HR output of this script stays byte-for-byte the same.
#
# ``placeholders`` is the one place where the LR identity waiting on the EMD
# is defined. The LR yamls carry the tokens on the left; repointing writes
# the values on the right. Swap a value here once the EMD has it:
#   - source_id: no LR model is registered yet (EMD decision D2 open);
#     AWI-ESM3-veg-LR is a placeholder name.
#   - native atmosphere, ocean nodes, ocean elements: g235 (TCO95, 40320
#     cells), g236 (CORE3, 220509 nodes) and g238 (CORE3, 426403 elements)
#     are registered horizontal_grid_cell entries (checked on EMD src-data
#     2026-10-19), but not yet linked to an LR source_id, so verify them
#     when the LR model record lands.
#   - regular atmosphere regrid (TCo95 -> 400 x 192, 0.9 x 0.9375 deg): no
#     grid cell is registered; g999 is a placeholder and QC flags it.
_LR_SOURCE_ID = "AWI-ESM3-veg-LR"  # TODO(EMD): placeholder
MODELS = {
    "hr": {
        "src_dir": SRC_DIR,
        "yaml_glob": "*/cmip7_awiesm3-veg-hr*.yaml",
        "runtime_root": RUNTIME_ROOT,
        "old_run_token": OLD_RUN_TOKEN,
        "source_id": "AWI-ESM3-4-2-veg-HR",
        "placeholders": {},
    },
    "lr": {
        "src_dir": REPO / "awi-esm3-lr-variables",
        "yaml_glob": "*/cmip7xml_awiesm3-lr*.yaml",
        # Template run: the v3.5.0-cc LR test run (pi, core3).
        "runtime_root": "/work/ab1095/a270073/out/awiesm3-v3.5.0-cc",
        "old_run_token": "pi",
        "source_id": _LR_SOURCE_ID,
        "placeholders": {
            "__LR_SOURCE_ID__": _LR_SOURCE_ID,
            "__LR_GRID_ATM__": "g235",  # TODO(EMD): verify
            "__LR_GRID_ATM_REGULAR__": "g271",  # TCO95 regular 400 x 192; Jan review 2026-11-04
            "__LR_GRID_OCEAN__": "g236",  # TODO(EMD): verify
            "__LR_GRID_OCEAN_ELEM__": "g238",  # TODO(EMD): verify
        },
    },
}
DEFAULT_MODEL = "hr"

# Experiment metadata profiles.
#
# The tier yamls were written for the piControl cmorization and hardcode its
# metadata in `inherit:`. Repointing at a different run swaps the data path
# and the year but knows nothing about which experiment produced that data --
# a path carries no such information -- so without this the output is filed
# and named as piControl whatever it actually is. experiment_id appears three
# times in the result: a DRS directory level, a filename field, and a global
# attribute.
#
# `piControl` is empty on purpose: it is what the source yamls already say,
# so the default remains a byte-for-byte no-op.
#
# historical, 1pctCO2 and abrupt-4xCO2 all branch off piControl at the same
# point, so they share one parent block. The `_1949` in each run directory is
# that branch year: they are initialised from the piControl restart
# fesom.1949, i.e. piControl 1950-01-01. piControl's own calendar starts 1850,
# putting the branch 36524 days in. All three children start their own
# calendars at 1850-01-01 (historical's runscript says so; confirmed for the
# other two), so each branches at its own origin -- branch_time_in_child 0.0.
#
# The experiment_id spellings are the CMIP7 CV validation-keys
# (CMIP7-CVs/experiment/*.json), which is why abrupt-4xCO2 is hyphenated
# although the run directory is not.
_BRANCHED_OFF_PICONTROL_1949 = {
    "parent_experiment_id": "piControl",
    "parent_activity_id": "CMIP",
    "parent_source_id": "AWI-ESM3-4-2-veg-HR",
    "parent_variant_label": "r1i1p1f1",
    "parent_time_units": '"days since 1850-01-01"',
    "branch_time_in_parent": "36524.0",
    "branch_time_in_child": "0.0",
}
#
# forcing_year and co2_scenario mirror how OpenIFS set the greenhouse gases
# in that run (namelist NAMECECMIP), for the GHG rules in cap7_aerosol.
# forcing_year is NCMIPFIXYR: the cap7_aerosol default 1850 holds every gas
# at 1850 (piControl, 1pctCO2, abrupt-4xCO2); historical leaves NCMIPFIXYR
# unset, so null there makes CH4, N2O, the CFCs and CO2 follow the model
# year. co2_scenario changes CO2 alone: 1pctCO2 grows it by 1%/yr
# (L1pctCO2), abrupt-4xCO2 holds it at 4x (LANxCO2, RNxCO2=4); the others
# keep the default, file.
EXPERIMENTS = {
    "piControl": {},
    "historical": {"experiment_id": "historical", **_BRANCHED_OFF_PICONTROL_1949, "forcing_year": "null"},
    "1pctCO2": {"experiment_id": "1pctCO2", **_BRANCHED_OFF_PICONTROL_1949, "co2_scenario": "1pct"},
    "abrupt-4xCO2": {"experiment_id": "abrupt-4xCO2", **_BRANCHED_OFF_PICONTROL_1949, "co2_scenario": "abrupt4x"},
}
DEFAULT_EXPERIMENT = "piControl"
# The time reference of every file; parent_time_units and the branch times
# above assume it.
TIME_UNITS = "days since 1850-01-01"


def experiment_profiles(model: str = DEFAULT_MODEL) -> dict:
    """EXPERIMENTS for ``model``: parent_source_id names that model.

    The branch attributes are the HR ones for every model. TODO(LR): the
    LR historical/1pctCO2/abrupt-4xCO2 runs do not exist yet; check their
    branch year and calendars against _BRANCHED_OFF_PICONTROL_1949 when
    they do.
    """
    source_id = MODELS[model]["source_id"]
    out = {}
    for name, profile in EXPERIMENTS.items():
        profile = dict(profile)
        if "parent_source_id" in profile:
            profile["parent_source_id"] = source_id
        out[name] = profile
    return out


# Run-directory spellings that differ from the CV experiment_id, for the
# mismatch guard only. Without this, `AWI-ESM3-VEG-HR-CMIP7-abrupt4xCO2_1949`
# would not be recognised as abrupt-4xCO2 and the guard would wave through a
# run cmorized as piControl.
RUN_NAME_ALIASES = {"abrupt4xco2": "abrupt-4xCO2"}


def resolve_run_dir(arg: str, model: str = DEFAULT_MODEL) -> str:
    return arg if arg.startswith("/") else f"{MODELS[model]['runtime_root']}/{arg}"


def check_run_matches_experiment(run_dir: str, experiment: str) -> None:
    """Abort when the run directory names a different experiment.

    Cheap guard against the mistake this whole feature exists to prevent:
    pointing at a historical run and cmorizing it as piControl. Only fires
    when the directory name mentions a known experiment, so runs named
    anything else (Test_16n, Final_CMIP7_IO_Test_01) pass through.
    """
    base = pathlib.Path(run_dir).name.lower()
    tokens = {e.lower(): e for e in EXPERIMENTS}
    tokens.update(RUN_NAME_ALIASES)
    # Longest token first: `abrupt4xco2` must win over any shorter token that
    # happens to be a substring of the same directory name.
    named = [exp for tok, exp in sorted(tokens.items(), key=lambda kv: -len(kv[0])) if tok in base]
    if named and experiment not in named:
        raise SystemExit(
            f"ERROR: run directory {pathlib.Path(run_dir).name!r} looks like "
            f"experiment {named[0]!r}, but {experiment!r} was requested.\n"
            f"       Output would be filed and named as {experiment!r} — wrong DRS\n"
            f"       path, wrong filenames, wrong global attributes.\n"
            f"       Pass EXPERIMENT={named[0]} (or a 4th argument) if that is what you mean."
        )


def apply_experiment(text: str, experiment: str, src_name: str, model: str = DEFAULT_MODEL) -> str:
    """Rewrite the inherit: metadata for `experiment`.

    Keys already present are replaced in place; keys the piControl yamls do
    not carry (parent_activity_id, branch_time_in_child, ...) are inserted
    after the experiment_id line. Line-based, like the rest of this script:
    the yamls stay human-authored text and are never round-tripped through
    a yaml dumper, which would reflow them and drop every comment.
    """
    profile = experiment_profiles(model)[experiment]
    if not profile:
        return text

    missing = []
    for key, value in profile.items():
        pattern = rf"^(\s*){re.escape(key)}:[ \t]*\S.*$"
        if re.search(pattern, text, flags=re.M):
            text = re.sub(pattern, lambda m, v=value, k=key: f"{m.group(1)}{k}: {v}", text, flags=re.M)
        else:
            missing.append((key, value))

    anchor = re.search(r"^(\s*)experiment_id:.*$", text, flags=re.M)
    if anchor is None:
        # Same philosophy as the template-path guard above: a drift in the
        # yamls must stop the run, not silently leave piControl metadata on
        # data from another experiment.
        raise SystemExit(
            f"ERROR: {src_name} has no 'experiment_id:' line to anchor the\n"
            f"       {experiment!r} metadata on. The inherit: block has probably\n"
            f"       changed shape. Refusing to continue: the output would keep\n"
            f"       whatever experiment metadata the yaml still carries."
        )
    if missing:
        indent = anchor.group(1)
        block = "".join(f"\n{indent}{k}: {v}" for k, v in missing)
        text = text[: anchor.end()] + block + text[anchor.end() :]
    return text


def add_year_to_pattern(pat: str, year: str) -> str:
    """Apply year filter to a single pattern/file string (yaml-as-written form).

    Accepts both unquoted (`pattern: foo_.*\\.nc`) and double-quoted
    (`pattern: "foo_.*\\\\.nc"`) yaml forms; the quoted form is unescaped to
    the canonical regex before pattern matching, then re-escaped on return.
    Without this, double-quoted second_input_pattern values silently bypass
    the year-lock.
    """
    quote = ""
    canonical = pat
    if len(pat) >= 2 and pat[0] == pat[-1] and pat[0] in ('"', "'"):
        quote = pat[0]
        inner = pat[1:-1]
        # YAML double-quote semantics: \\ -> \. Single-quoted strings are literal.
        canonical = inner.replace("\\\\", "\\") if quote == '"' else inner

    # FESOM regex form: <var>\.fesom\..*\.nc  OR  <var>\.fesom\.\d{4}\.nc
    # (used in `pattern:` lines). Two placeholder forms are accepted:
    #   `.*`     — legacy, matches any text between `.fesom.` and `.nc`
    #   `\d{4}`  — tightened (commit 4fdade1), matches the 4-digit year
    # Without the tightened branch the substitution silently no-ops, the
    # pattern keeps matching every year on disk, and cli51-style year
    # mixing happens. Also handles the gr-prefixed variant
    # `<var>\.fesom\.gr\.\d{4}\.nc` for symmetry with generate_gr_yaml.py.
    if r"\.fesom\." in canonical:
        out = re.sub(r"\\\.\.\*\\\.nc$", rf"\\.{year}\\.nc", canonical)
        out = out.replace(r"\d{4}", year)
    # FESOM glob form: <var>.fesom.*.nc  (used in `*_file:` lines, literal path)
    elif ".fesom." in canonical and canonical.endswith(".nc"):
        out = re.sub(r"\.\*\.nc$", rf".{year}.nc", canonical)
    # OIFS convention: atm[os|_remapped]_..._<year>-<year>.nc
    elif canonical.startswith("atmos_") or canonical.startswith("atm_remapped_"):
        out = re.sub(r"_\.\*\\\.nc$", rf"_{year}-{year}\\.nc", canonical)
    # LPJ-GUESS .out files contain all years inline
    else:
        out = canonical

    if quote == '"':
        return f'"{out.replace(chr(92), chr(92) * 2)}"'
    if quote == "'":
        return f"'{out}'"
    return out


def anchor_pattern(pat: str) -> str:
    """End a regex pattern that ends in ``\\.nc`` with ``$``, keeping its quotes.

    Globs (LPJ-GUESS ``*/run1/x.out``) and literal names (``mesh.nc``) are left
    as they are.
    """
    quote = pat[0] if len(pat) >= 2 and pat[0] == pat[-1] and pat[0] in ('"', "'") else ""
    inner = pat[1:-1] if quote else pat
    if not inner.endswith(r"\.nc"):
        return pat
    return f"{quote}{inner}${quote}"


def apply_placeholders(text: str, model: str, src_name: str) -> str:
    """Write the model's EMD placeholder values (MODELS[...]['placeholders'])."""
    placeholders = MODELS[model]["placeholders"]
    for token, value in placeholders.items():
        text = text.replace(token, value)
    left = sorted(set(re.findall(r"__LR_[A-Z_]+__", text)))
    if left:
        raise SystemExit(
            f"ERROR: {src_name} still contains {', '.join(left)} after repointing for\n"
            f"       MODEL={model}. Define them in MODELS[{model!r}]['placeholders'] in this script."
        )
    return text


def repoint_yaml(
    src: pathlib.Path, run_dir: str, year: str, experiment: str = DEFAULT_EXPERIMENT, model: str = DEFAULT_MODEL
) -> str:
    runtime_root = MODELS[model]["runtime_root"]
    old_run_token = MODELS[model]["old_run_token"]
    text = src.read_text()
    # Path swap: any HR_test_01 path -> the requested run dir.
    #
    # Guard: every tier yaml references the template run at least once
    # (checked 2026-07-29: all 17 do, between 1 and 27 times each). Without
    # this check, a drift in the hardcoded path would make the substitution
    # below silently match nothing -- re.sub returns the text unchanged and
    # raises nothing -- so this script would still report success while the
    # yamls kept pointing at the TEMPLATE run. The cmorization would then
    # process the wrong model run and the output would look entirely normal.
    # Fail loudly instead of producing plausible, wrong results.
    old_path = f"{runtime_root}/{old_run_token}"
    if old_path not in text:
        raise SystemExit(
            f"ERROR: {src.name} does not contain the expected template path:\n"
            f"           {old_path}\n"
            f"       The path hardcoded in the source yamls has probably changed.\n"
            f"       Fix RUNTIME_ROOT / OLD_RUN_TOKEN at the top of this script.\n"
            f"       Refusing to continue: otherwise the run would quietly use\n"
            f"       the template run's data instead of {run_dir}."
        )
    text = re.sub(
        rf"{re.escape(runtime_root)}/{old_run_token}",
        run_dir,
        text,
    )

    # Year filter on `pattern:` and `second_input_pattern:` lines, anchored at
    # the end: pycmor's gather_inputs matches only the start of a filename,
    # and runs keep siblings like temp.fesom.gr.1852.nc.damaged next to the
    # file, which would otherwise be merged in.
    def _repl(m: re.Match) -> str:
        prefix, pat = m.group(1), m.group(2)
        return f"{prefix}{anchor_pattern(add_year_to_pattern(pat, year))}"

    text = re.sub(
        r"(^\s*(?:pattern|second_input_pattern|hnode_pattern):\s*)(\S+)",
        _repl,
        text,
        flags=re.M,
    )

    # Year filter on absolute file specs (salt_file, mice_file, second_input_file, ...)
    # These look like "*_file: /abs/path/<var>\\.fesom\\..*\\.nc" — same FESOM rule.
    def _repl_file(m: re.Match) -> str:
        prefix, val = m.group(1), m.group(2)
        return f"{prefix}{add_year_to_pattern(val, year)}"

    # NB: variable names can contain digits (sgm22, sgm12, etc.). The
    # earlier ``[a-z_]+`` form silently skipped year-filtering for those
    # and left the regex-form pattern in the yaml, which pycmor's
    # ``*_file:`` resolver then tried to open as a literal filename.
    text = re.sub(
        r"(^\s*[a-z0-9_]+_file:\s*)(\S+)",
        _repl_file,
        text,
        flags=re.M,
    )

    # Inject `year:` into the inherit block so year-aware steps
    # (e.g. cap7_aerosol's select_year on centennial GHG forcing files)
    # know which run-year to slice. LPJ-GUESS / OIFS / FESOM patterns
    # already filter by year via the regex; this is for steps that
    # operate on data that the regex couldn't filter.
    #
    # Also two settings every year of every experiment needs, so the
    # campaign does not depend on each tier yaml carrying them:
    #
    # - time_units: one time reference for every file of a dataset. Without
    #   it pycmor keeps the reference of its input, which OpenIFS and FESOM
    #   change per leg (``days since 1852-01-01`` ...), so time:units changed
    #   from file to file and branch_time_in_child, which CMIP7 defines in
    #   the child's time units, only held where it happened to say 1850. All
    #   HR and LR experiments start their calendars at 1850-01-01.
    # - retain_year_end_point: tpt: point-in-time streams end at next
    #   Jan 1 00:00, and that sample belongs to this year; without it every
    #   1hr/3hr/6hr tpt dataset had a gap at each New Year.
    #
    # Both found by esgf-qa on HR 1pctCO2 (2026-11-26).
    #
    # A production campaign with a QC env (campaign.py, PYCMOR_QC_*) also
    # points the QC step at that env's checker and its own CV databases.
    extra = f"  year: {year}\n  time_units: {TIME_UNITS}\n  retain_year_end_point: tpt\n"
    for key, var in (("qc_binary", "PYCMOR_QC_BINARY"), ("qc_esgvoc_home", "PYCMOR_QC_ESGVOC_HOME")):
        if os.environ.get(var):
            extra += f"  {key}: {json.dumps(os.environ[var])}\n"
    text = re.sub(r"(^inherit:\s*\n)", lambda m: m.group(1) + extra, text, count=1, flags=re.M)

    text = apply_placeholders(text, model, src.name)
    text = apply_experiment(text, experiment, src.name, model)

    return text


def main() -> int:
    model = os.environ.get("MODEL", DEFAULT_MODEL)
    if model not in MODELS:
        print(f"ERROR: unknown MODEL {model!r}; known: {', '.join(sorted(MODELS))}", file=sys.stderr)
        return 1
    if sys.argv[1:] == ["--runtime-root"]:
        # For submit_hr_year_shards.sh, so relative run names resolve the same way.
        print(MODELS[model]["runtime_root"])
        return 0
    if len(sys.argv) not in (4, 5):
        print(__doc__.strip(), file=sys.stderr)
        return 2
    run_arg, year, workdir_arg = sys.argv[1], sys.argv[2], sys.argv[3]
    experiment = sys.argv[4] if len(sys.argv) == 5 else os.environ.get("EXPERIMENT", DEFAULT_EXPERIMENT)
    if experiment not in EXPERIMENTS:
        print(
            f"ERROR: unknown experiment {experiment!r}; known: {', '.join(sorted(EXPERIMENTS))}",
            file=sys.stderr,
        )
        return 1
    run_dir = resolve_run_dir(run_arg, model)
    workdir = pathlib.Path(workdir_arg).resolve()
    check_run_matches_experiment(run_dir, experiment)

    if not pathlib.Path(run_dir).is_dir():
        print(f"ERROR: run dir not found: {run_dir}", file=sys.stderr)
        return 1
    if not re.fullmatch(r"\d{4}", year):
        print(f"ERROR: year must be 4 digits, got {year!r}", file=sys.stderr)
        return 1

    workdir.mkdir(parents=True, exist_ok=True)

    src_dir = MODELS[model]["src_dir"]
    yamls = sorted(src_dir.glob(MODELS[model]["yaml_glob"]))
    if not yamls:
        print(f"ERROR: no {model.upper()} yamls under {src_dir}", file=sys.stderr)
        return 1

    for src in yamls:
        tier = src.parent.name
        dest = workdir / f"{tier}.yaml"
        dest.write_text(repoint_yaml(src, run_dir, year, experiment, model))
        print(f"  {tier:<14}  ->  {dest}")

    print(f"\nWrote {len(yamls)} repointed yamls into {workdir}")
    print(f"  source run: {run_dir}")
    print(f"  year filter: {year}")
    print(f"  experiment:  {experiment}")
    if model != DEFAULT_MODEL:
        print(f"  model:       {model}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
