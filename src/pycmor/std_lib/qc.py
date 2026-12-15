"""
Per-shard compliance-checker step.

Runs ``cchecker.py`` against every NetCDF file the current rule wrote into
``rule.output_directory`` and stores a JSON sidecar summary alongside them.

Opt-in: set ``qc_enabled: true`` on the rule (or in ``inherit:``). Off by
default so existing configs are unchanged.

Rule attributes consumed (all optional):

- ``qc_enabled`` (bool, default False) — master switch
- ``qc_tests`` (list[str], default ``["cf"]``) — checker suites; ``cf``,
  ``acdd``, ``wcrp_cmip7`` if the plugin is installed, ``aicc`` if
  ``cc-plugin-aicc`` is installed.

  ``aicc`` (DKRZ) validates coordinates against the CMIP7 CMOR tables and
  needs ``CMIP7_TABLES_PATH`` pointing at ``cmip7-cmor-tables/tables``.
  Note that it does not degrade gracefully: with the variable unset or
  wrong it raises ``FileNotFoundError`` out of
  ``ComplianceChecker.run_checker``, so the whole call fails and *no*
  report is written, losing the ``cf`` and ``wcrp_cmip7`` results for
  that file as well. Since a missing sidecar is not counted anywhere,
  the run looks clean rather than broken. ``submit_hr_year_shards.sh``
  pre-flights the path for this reason.
- ``qc_criteria`` (str, default ``"normal"``) — lenient | normal | strict
- ``qc_fail_on_mandatory`` (bool, default False) — raise on any Mandatory
  finding instead of just logging.
- ``qc_fail_on_checker_error`` (bool, default False) — raise when the checker
  crashes, omits its report, or reports an internal exception. Execution
  stdout/stderr and return codes are always retained separately from findings.
- ``qc_binary`` (str, default ``"cchecker.py"``) — override path.
- ``qc_esgvoc_home`` (str, optional) — ``ESGVOC_HOME`` for the checker only,
  so it can read newer CV databases than pycmor itself is pinned to.
- ``qc_checker_options`` (list[str], default ``[]``) — passed to cchecker as
  ``-O``, one per entry, e.g. ``aicc:grid_config:/path/grid_config.json``.
- ``qc_attempts`` (int, default 3) — how often to re-run the
  checker when it produced no report at all. Concurrent shards
  racing on the CF standard-name table cache can make it die at
  import time; that is transient and a retry clears it.
- ``qc_repack`` (bool, default False) — run ``cmip7repack -o`` in-place
  on each file before checking. Clears the wcrp_cmip7 FILE004a
  "missing consolidated internal metadata" finding.
- ``qc_repack_binary`` (str, default ``"cmip7repack"``) — override path.
- ``qc_nccopy_binary`` (str, optional) — nccopy for the one rewrite a
  repacked file gets when pyfive cannot parse it. Default: the nccopy next
  to ``$HDF5_PLUGIN_PATH``, else PATH.
- ``qc_ignore_codes`` (list[str], default ``[]``) — finding codes to
  mute. Matched against the leading ``[CODE]`` token in the finding's
  ``name`` field, or against the parenthesised section number for cf
  findings. Example: ``["VAR004"]`` to mute FESOM ``(N, 4)`` lat/lon
  bounds shape; ``["§7.1"]`` for cf bounds-attr findings.

Batched checking. With ``PYCMOR_QC_DEFER_DIR`` set in the environment the step
still repacks and strips the rule's files, but instead of calling the checker
it leaves a note in that directory. ``python -m pycmor.std_lib.qc flush <dir>``
then checks every noted file in a few checker processes and writes the same
``qc_<rule>.json`` and ``checker_execution_<rule>.json`` each rule would have
written. One checker call per file is expensive on Lustre: every call starts
Python from the env (about 13,000 open/stat) and reads the esgvoc SQLite
databases (about 3,000 open/stat and 9,000 small reads). Batching pays the
start once per process, and the flush reads esgvoc from a node-local copy.
A batched call that raises inside the checker or leaves a file without a
report falls back to the single call per rule, so the evidence of a failing
rule is the same as before.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

from ..core.logging import logger


class QCFailure(RuntimeError):
    """Raised for findings or checker execution failures when configured."""


DEFER_ENV = "PYCMOR_QC_DEFER_DIR"


def _write_atomic(target: Path, text: str) -> None:
    temporary = target.with_name(target.name + f".{os.getpid()}.tmp")
    temporary.write_text(text)
    temporary.replace(target)


def _execution_path(report: Path) -> Path:
    name = report.stem[3:] if report.stem.startswith("qc_") else report.stem
    return report.with_name(f"checker_execution_{name}.json")


def _checker_execution_failed(returncode: int, stderr: str) -> bool:
    return (
        returncode not in (0, 1)
        or "following exceptions occurred" in stderr
        or "Traceback (most recent call last)" in stderr
    )


def _rule_files(rule) -> list[Path]:
    """Find the .nc files this rule wrote.

    Walks ``rule.output_directory`` recursively so the CMIP7 DRS layout
    (``MIP-DRS7/CMIP7/.../<frequency>/<variable>/<branding>/<grid>/<version>/``)
    is covered. Filters by ``<cmor_variable>_`` filename prefix, which
    is the first token in both the CMIP6 and CMIP7 DRS filename specs.
    For CMIP7, also filters by the branding_suffix (parsed from
    ``rule.compound_name``) so two rules that share a variable but
    differ in branding (e.g. ``siconc`` mon vs day) don't pick up each
    other's files.
    """
    out_dir = getattr(rule, "output_directory", None)
    if not out_dir or not os.path.isdir(out_dir):
        return []
    cmor_var = getattr(rule, "cmor_variable", None) or getattr(rule, "name", None)
    if not cmor_var:
        return []
    # CMIP7 compound_name format: <realm>.<var>.<branding>.<frequency>.<region>
    # Include branding + frequency + region in the prefix so two rules
    # that share cmor_variable + branding + frequency but DIFFER in
    # region (e.g. rlds_1hr_south30 vs rlds_1hr glb) don't pick up each
    # other's files. The DRS filename layout is
    # <var>_<branding>_<freq>_<region>_<grid>_..., so anchoring on
    # ``..._<region>_`` is sufficient. Without this the south30 rule's
    # qc strip + cchecker race against the glb rule's concurrent
    # cmip7repack on the glb file and the sidecar records stale
    # pre-strip findings (cli72 §2.3 _QuantizeBitGroom* on rlds_1hr_glb).
    # The grid label goes in too: a native rule (g130) and its regridded
    # twin (g131) run in different shards at the same time, and each one
    # repacking the other's file in place truncated it (cli126 y1852: mlotst
    # g130 with 0 time steps, zos day g130 with an HDF error).
    compound = getattr(rule, "compound_name", "") or ""
    if compound.count(".") >= 4:
        parts = compound.split(".")
        prefix = f"{cmor_var}_{parts[2]}_{parts[3]}_{parts[4]}_"
        grid = getattr(rule, "grid_label", None)
        if grid:
            prefix += f"{grid}_"
    else:
        prefix = f"{cmor_var}_"
    matches: list[Path] = []
    for root, _dirs, files in os.walk(out_dir):
        for name in files:
            if name.endswith(".nc") and name.startswith(prefix):
                matches.append(Path(root) / name)
    return sorted(matches)


def _finding_codes(name: str | None) -> set[str]:
    """Extract identifying codes from a finding's ``name`` field.

    wcrp findings start with a bracketed code: ``[ATTR004] Global attr…``.
    cf findings start with a section number: ``§7.1 Cell Boundaries…``.
    """
    if not name:
        return set()
    codes: set[str] = set()
    if name.startswith("[") and "]" in name:
        codes.add(name[1 : name.index("]")])
    if "§" in name:
        for tok in name.split():
            if tok.startswith("§"):
                # Match "§7.1" and the looser "§7" prefix for allowlist convenience.
                codes.add(tok.rstrip(".,;:"))
                head = tok.split(".")[0].rstrip(".,;:")
                codes.add(head)
    return codes


def _count_findings(entries, ignore: set[str] | None = None) -> int:
    n = 0
    ignore = ignore or set()
    for f in entries or []:
        if f.get("msgs") and not (_finding_codes(f.get("name")) & ignore):
            n += 1
        n += _count_findings(f.get("children"), ignore)
    return n


def _suite_counts(suite_result: dict, ignore: set[str] | None = None) -> dict:
    """Prefer cchecker's pre-tallied counts when nothing is ignored;
    otherwise recompute from priorities so the allowlist actually lowers
    the totals."""
    if not ignore and all(k in suite_result for k in ("high_count", "medium_count", "low_count")):
        return {
            "high": int(suite_result["high_count"]),
            "medium": int(suite_result["medium_count"]),
            "low": int(suite_result["low_count"]),
        }
    return {
        "high": _count_findings(suite_result.get("high_priorities"), ignore),
        "medium": _count_findings(suite_result.get("medium_priorities"), ignore),
        "low": _count_findings(suite_result.get("low_priorities"), ignore),
    }


def _summarize(report: dict, ignore: set[str] | None = None) -> dict:
    totals = {"high": 0, "medium": 0, "low": 0}
    by_file: dict[str, dict] = {}
    for file_path, suites in report.items():
        file_counts: dict[str, dict] = {}
        for suite_name, suite_result in (suites or {}).items():
            c = _suite_counts(suite_result or {}, ignore)
            file_counts[suite_name] = c
            for k, v in c.items():
                totals[k] += v
        by_file[file_path] = file_counts
    return {"totals": totals, "by_file": by_file}


def _run_cchecker(
    binary: str,
    tests: Iterable[str],
    criteria: str,
    out_json: Path,
    files: list[Path],
    attempts: int = 3,
    options: Iterable[str] = (),
    esgvoc_home: str | None = None,
) -> tuple[int, str]:
    tests = list(tests)
    env = {**os.environ, "ESGVOC_HOME": str(esgvoc_home)} if esgvoc_home else None
    cmd = [binary, "-f", "json_new", "-o", str(out_json), "-c", criteria]
    for t in tests:
        cmd += ["-t", t]
    for o in options:
        cmd += ["-O", o]
    cmd += [str(p) for p in files]
    logger.info(f"qc: running {' '.join(cmd)}")
    attempts = max(1, int(attempts))
    rc, err = 1, ""
    executions = []
    for attempt in range(1, attempts + 1):
        started = datetime.now(timezone.utc).isoformat()
        previous = (out_json.stat().st_size, out_json.stat().st_mtime_ns) if out_json.exists() else None
        proc = subprocess.run(cmd, capture_output=True, text=True, env=env)
        rc, err = proc.returncode, (proc.stderr or proc.stdout or "")
        present = out_json.exists()
        current = (out_json.stat().st_size, out_json.stat().st_mtime_ns) if present else None
        refreshed = present and current != previous
        execution_error = _checker_execution_failed(rc, proc.stderr or "")
        status = (
            "NO_REPORT"
            if not present
            else (
                "STALE_REPORT"
                if not refreshed
                else "CHECKER_ERROR" if execution_error else "COMPLETED_WITH_FINDINGS" if rc == 1 else "COMPLETED"
            )
        )
        executions.append(
            dict(
                attempt=attempt,
                started=started,
                finished=datetime.now(timezone.utc).isoformat(),
                returncode=rc,
                stdout=proc.stdout or "",
                stderr=proc.stderr or "",
                report_present=present,
                report_refreshed=refreshed,
            )
        )
        evidence = dict(
            status=status,
            command=cmd,
            files=list(map(str, files)),
            requested_suites=list(tests),
            criteria=criteria,
            returncode=rc,
            checker_exception=execution_error,
            report=str(out_json),
            attempts=executions,
        )
        target = _execution_path(out_json)
        temporary = target.with_name(target.name + f".{os.getpid()}.tmp")
        temporary.write_text(json.dumps(evidence, indent=2) + "\n")
        temporary.replace(target)
        # A report can coexist with internal exceptions (cchecker exit 2).
        # Keep that evidence; deterministic checker errors are not retried.
        if out_json.exists():
            return rc, err
        if attempt < attempts:
            # Stagger, so shards that collided do not collide again.
            delay = 5 * attempt + (os.getpid() % 7)
            logger.warning(
                f"qc: cchecker.py rc={rc} and no report on attempt "
                f"{attempt}/{attempts}; retrying in {delay}s. stderr:\n{err}"
            )
            time.sleep(delay)
    return rc, err


def _clean_cmip7repack_orphans(files: list[Path]) -> None:
    """Remove ``<file>_cmip7repack`` intermediates next to each input.
    cmip7repack writes the rechunked output to that suffix and then
    renames it over the original. If the previous job was killed (SLURM
    walltime, OOM, ...) between "successfully created" and the rename,
    the partial intermediate stays on disk forever — corrupted (HDF
    error on open) and taking GB per file on large 3D atm fields.
    Sweep before and after each cmip7repack run so the next pass doesn't
    inherit zombies and the current pass doesn't leave them."""
    for fp in files:
        orphan = fp.with_suffix(fp.suffix + "_cmip7repack")
        if orphan.exists():
            try:
                size = orphan.stat().st_size
                orphan.unlink()
                logger.info(f"qc: removed stale cmip7repack orphan {orphan.name} " f"({size / 1024 / 1024:.0f} MB)")
            except Exception as exc:
                logger.warning(f"qc: could not remove cmip7repack orphan {orphan.name}: {exc}")


def _repack_one(binary: str, fp: Path) -> bool:
    cmd = [binary, "-o", str(fp)]
    logger.info(f"qc: running {' '.join(cmd)}")
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        logger.warning(
            f"qc: cmip7repack rc={proc.returncode} on {fp.name}\n"
            f"  stderr: {(proc.stderr or proc.stdout or '').strip()}"
        )
    return proc.returncode == 0


def _pyfive_overrun(fp: Path) -> bool:
    """True if pyfive cannot parse ``fp`` because of the Attribute Info overrun.

    pyfive (1.1.2 to at least 1.3.0) unpacks the Attribute Info message at its
    full 28 bytes whatever its flags say. A message without the optional
    fields is 18 bytes, so one that ends within 10 bytes of its header chunk
    reads past the chunk and raises. FILE004 and the official
    ``check_cmip7_packing`` read the file with pyfive and then reject it
    (cli127 y1852: difvho, difvso, rsdoabsorb yr g131). Anything else pyfive
    raises is left to the checker to report.
    """
    try:
        import pyfive
    except ImportError:
        return False
    try:
        with pyfive.File(str(fp)) as f:
            f.consolidated_metadata
    except Exception as exc:
        return "unpack_from requires a buffer" in str(exc)
    return False


def _nccopy_binary(override: str | None = None) -> str | None:
    """``qc_nccopy_binary``, else the nccopy of the netCDF-C whose plugins the
    environment loads (``HDF5_PLUGIN_PATH``, set by the production profile),
    else the first one on PATH."""
    if override:
        return override
    for plugins in filter(None, os.environ.get("HDF5_PLUGIN_PATH", "").split(":")):
        candidate = Path(plugins).parent / "bin" / "nccopy"
        if candidate.is_file():
            return str(candidate)
    return shutil.which("nccopy")


def _rewrite_header(binary: str, nccopy: str | None, fp: Path) -> None:
    """Rewrite ``fp`` with nccopy, which lays out the object headers anew, and
    repack it again. Replaces ``fp`` only if pyfive then parses the copy; the
    data and attributes are unchanged either way."""
    if not nccopy:
        logger.warning(f"qc: {fp.name} trips the pyfive Attribute Info overrun and no nccopy was found")
        return
    tmp = fp.with_name(fp.name + "_nccopy")
    try:
        proc = subprocess.run([nccopy, str(fp), str(tmp)], capture_output=True, text=True)
        if proc.returncode != 0:
            logger.warning(f"qc: nccopy rc={proc.returncode} on {fp.name}: {(proc.stderr or '').strip()}")
            return
        if _repack_one(binary, tmp) and not _pyfive_overrun(tmp):
            os.replace(tmp, fp)
            logger.info(f"qc: rewrote {fp.name} with nccopy; pyfive parses it now")
        else:
            logger.warning(f"qc: {fp.name} still trips the pyfive Attribute Info overrun after nccopy")
    finally:
        tmp.unlink(missing_ok=True)


def _run_cmip7repack(binary: str, files: list[Path], nccopy: str | None = None) -> None:
    """In-place ``cmip7repack -o`` over each file. Best-effort: per-file
    failures are logged but do not raise, so a single bad file doesn't
    block the rest of the QC pass.

    Sweeps stale ``_cmip7repack`` intermediates before AND after each
    invocation so a job that times out mid-repack doesn't leave 30 GB
    of corrupted zombies on /scratch (cli72 observed pfull/cl_day
    daily files at 137 levels — each repack takes well over an hour,
    and 3-hour SLURM walltimes kill them mid-rename).

    A file that pyfive cannot parse afterwards is rewritten once with
    nccopy (``_rewrite_header``)."""
    _clean_cmip7repack_orphans(files)
    for fp in files:
        if _repack_one(binary, fp) and _pyfive_overrun(fp):
            _rewrite_header(binary, _nccopy_binary(nccopy), fp)
    _clean_cmip7repack_orphans(files)


def _strip_leading_underscore_attrs(files: list[Path]) -> None:
    """CF §2.3 forbids leading-``_`` attribute names on data variables
    (the netCDF-reserved ``_FillValue`` is the one exception). netCDF4
    writes ``_QuantizeBitGroomNumberOfSignificantDigits`` (and similar)
    when ``significant_digits`` is set in encoding, and ``cmip7repack``
    preserves those attrs through its rewrite. Strip them here so the cf
    §2.3 finding clears without changing the lossy-compression behaviour.
    Operates in place via netCDF4 (re-opens each file ``r+``).

    Holds the lock xarray takes around every netCDF4 call. The netCDF-C
    library is not thread-safe, and in a parallel shard this runs in one
    rule's thread while other rules save or strip: test-1pctCO2 y1850
    cap7_land_shard_03 aborted in netCDF-C (``nc4_nc4f_list_add: Assertion``)
    with four rules in this QC step at once.
    """
    try:
        import netCDF4  # noqa: F401  (lazy import — qc.py shouldn't pull netCDF4 unless used)
    except ImportError:
        logger.warning("qc: netCDF4 not available; skipping leading-_ attr strip")
        return
    from xarray.backends.locks import HDF5_LOCK, NETCDFC_LOCK, combine_locks

    # Same locks, same order as xarray's NETCDF4_PYTHON_LOCK, so the two
    # cannot deadlock against each other.
    lock = combine_locks([NETCDFC_LOCK, HDF5_LOCK])
    for fp in files:
        try:
            with lock, netCDF4.Dataset(str(fp), "r+") as ds:
                stripped = []
                for vname, var in ds.variables.items():
                    if vname in ds.dimensions:
                        continue  # leave coords / coord-like vars alone
                    for attr in list(var.ncattrs()):
                        if attr.startswith("_") and attr != "_FillValue":
                            var.delncattr(attr)
                            stripped.append(f"{vname}:{attr}")
                if stripped:
                    logger.info(f"qc: stripped leading-_ attrs from {fp.name}: " f"{', '.join(stripped)}")
        except Exception as exc:
            logger.warning(f"qc: leading-_ attr strip failed for {fp.name}: {exc}")


def run_compliance_checker(data, rule):
    """Pipeline step: run ``cchecker.py`` against this rule's output files.

    Returns ``data`` unchanged so it can be appended after ``save_dataset``
    without altering the pipeline contract.
    """
    if not getattr(rule, "qc_enabled", False):
        return data

    binary = getattr(rule, "qc_binary", None) or "cchecker.py"
    if not shutil.which(binary):
        logger.warning(f"qc: {binary} not on PATH — skipping compliance check")
        return data

    files = _rule_files(rule)
    if not files:
        logger.warning(
            f"qc: no output files found for rule "
            f"{getattr(rule, 'cmor_variable', '?')} in "
            f"{getattr(rule, 'output_directory', '?')} — skipping"
        )
        return data

    # Opt-in pre-step: cmip7repack -o in place. Run BEFORE cchecker so
    # the FILE004a finding clears on this pass instead of the next.
    if getattr(rule, "qc_repack", False):
        repack_binary = getattr(rule, "qc_repack_binary", None) or "cmip7repack"
        if shutil.which(repack_binary):
            _run_cmip7repack(repack_binary, files, getattr(rule, "qc_nccopy_binary", None))
        else:
            logger.warning(f"qc: {repack_binary} not on PATH — skipping repack")

    # CF §2.3 cleanup: strip leading-_ attrs that the netCDF4 library and
    # cmip7repack both leave behind on data variables (chiefly
    # _QuantizeBitGroomNumberOfSignificantDigits).
    _strip_leading_underscore_attrs(files)

    tests = list(getattr(rule, "qc_tests", None) or ["cf"])
    criteria = getattr(rule, "qc_criteria", None) or "normal"
    ignore = set(getattr(rule, "qc_ignore_codes", None) or [])
    cmor_var = getattr(rule, "cmor_variable", "var")
    # Sidecar filename must uniquely identify the rule, or one rule's report
    # silently overwrites another's and its findings vanish from the run.
    #
    # rule.name is not enough. It collides two ways: a name can repeat across
    # tier yamls (``evspsbl`` exists as seaIce, atmos and ocean; ``areacella``
    # as native and regridded), and two rules can share name, realm and
    # grid_label while differing only in branding (``sbl_mon`` on hxy-u
    # against hxy-lnd). On the AWI-ESM3-veg-HR recipes that lost 8 of 540
    # reports.
    #
    # compound_name plus grid_label is unique, because it is exactly the DRS
    # identity of the output: no two rules may write the same path. Fall back
    # to rule.name when there is no compound_name (CMIP6-style rules).
    compound = getattr(rule, "compound_name", None)
    grid_label = getattr(rule, "grid_label", None)
    if compound:
        rule_id = f"{compound}_{grid_label}" if grid_label else str(compound)
    else:
        rule_id = getattr(rule, "name", None) or cmor_var
    report_dir = getattr(rule, "qc_report_directory", None)
    if not isinstance(report_dir, (str, os.PathLike)):
        report_dir = rule.output_directory
    out_json = Path(report_dir) / f"qc_{rule_id}.json"
    # Reflect the actual rule_id in the log header for grep-ability.
    table_id = rule_id

    job = dict(
        report=str(out_json),
        files=[str(p) for p in files],
        binary=binary,
        tests=tests,
        criteria=criteria,
        options=list(getattr(rule, "qc_checker_options", None) or []),
        esgvoc_home=getattr(rule, "qc_esgvoc_home", None),
        attempts=int(getattr(rule, "qc_attempts", 3) or 3),
        ignore=sorted(ignore),
        cmor_var=cmor_var,
        table_id=table_id,
        fail_on_mandatory=bool(getattr(rule, "qc_fail_on_mandatory", False)),
        fail_on_checker_error=bool(getattr(rule, "qc_fail_on_checker_error", False)),
    )
    defer_dir = os.environ.get(DEFER_ENV)
    if defer_dir:
        Path(defer_dir).mkdir(parents=True, exist_ok=True)
        # One note per report. A rule that runs again replaces its note, while
        # the same rule writing another report (the same product for another
        # year, in its own attempt directory) gets a note of its own.
        tag = hashlib.sha1(os.path.abspath(out_json).encode()).hexdigest()[:12]
        _write_atomic(Path(defer_dir) / f"{out_json.stem}_{tag}.json", json.dumps(job, indent=2) + "\n")
        logger.info(f"qc[{cmor_var}/{table_id}]: {len(files)} file(s) left for the batched check in {defer_dir}")
        return data

    rc, err = _run_cchecker(
        binary, tests, criteria, out_json, files, job["attempts"], job["options"], job["esgvoc_home"]
    )
    _evaluate(job, rc, err)
    return data


def _evaluate(job: dict, rc: int, err: str) -> None:
    """Log the totals of one rule's report and raise what the rule's flags ask for."""
    out_json = Path(job["report"])
    cmor_var, attempts = job["cmor_var"], job["attempts"]
    if not out_json.exists():
        logger.error(
            f"qc: cchecker.py rc={rc} after {attempts} attempt(s); no JSON "
            f"produced, so this rule has NO qc report. stderr:\n{err}"
        )
        if job["fail_on_mandatory"] or job["fail_on_checker_error"]:
            raise QCFailure(f"qc: cchecker.py produced no report for {cmor_var}")
        return

    try:
        report = json.loads(out_json.read_text())
    except json.JSONDecodeError as exc:
        logger.error(f"qc: failed to parse {out_json}: {exc}")
        if job["fail_on_checker_error"]:
            raise QCFailure(f"qc: invalid checker JSON: {out_json}") from exc
        return

    ignore = set(job["ignore"])
    summary = _summarize(report, ignore)
    totals = summary["totals"]
    ignored_note = f" (ignored: {sorted(ignore)})" if ignore else ""
    logger.info(
        f"qc[{cmor_var}/{job['table_id']}]: {len(job['files'])} file(s); "
        f"high={totals['high']} medium={totals['medium']} low={totals['low']}{ignored_note}; "
        f"report={out_json}"
    )
    for fp, suite_counts in summary["by_file"].items():
        for suite, fc in suite_counts.items():
            if any(fc.values()):
                logger.warning(
                    f"qc[{cmor_var}]: {Path(fp).name} {suite} "
                    f"high={fc['high']} medium={fc['medium']} low={fc['low']}"
                )

    execution = json.loads(_execution_path(out_json).read_text())
    if _checker_execution_failed(rc, err) or execution["status"] not in ("COMPLETED", "COMPLETED_WITH_FINDINGS"):
        logger.error(f"qc: checker execution failed (rc={rc}); see {_execution_path(out_json)}")
        if job["fail_on_checker_error"]:
            raise QCFailure(f"qc: checker execution failed (rc={rc}); see {_execution_path(out_json)}")
    if totals["high"] and job["fail_on_mandatory"]:
        raise QCFailure(f"qc[{cmor_var}]: {totals['high']} Mandatory finding(s) — see {out_json}")


def _local_esgvoc(source: str | None, root: Path, copies: dict) -> str | None:
    """A node-local copy of an esgvoc home, made once per flush."""
    if not source or not Path(source).is_dir():
        return source
    if source not in copies:
        target = root / f"esgvoc_{len(copies)}"
        shutil.copytree(source, target)
        copies[source] = str(target)
    return copies[source]


def _chunks(jobs: list[dict], n: int) -> list[list[dict]]:
    """Split jobs into ``n`` chunks with similar numbers of files.

    A rule's files stay in one chunk, so each rule has one checker command.
    Balanced by file count, not size: a recheck of a whole experiment holds
    tens of thousands of files, and a stat on each took 3.5 hours on
    /work/ik1017 (HR 1pctCO2, 2026-12-07).
    """
    bins: list[list] = [[0, []] for _ in range(max(1, min(n, len(jobs))))]
    order = sorted(range(len(jobs)), key=lambda i: (-len(jobs[i]["files"]), i))
    for i in order:
        smallest = min(bins, key=lambda b: b[0])
        smallest[0] += len(jobs[i]["files"])
        smallest[1].append(jobs[i])
    return [b[1] for b in bins if b[1]]


def _check_chunk(chunk: list[dict], workdir: Path, esgvoc_home: str | None) -> dict:
    """One checker process over every file of ``chunk``, one report per file."""
    common = chunk[0]
    files = list(dict.fromkeys(f for job in chunk for f in job["files"]))
    outputs = {f: workdir / f"{i:05d}.json" for i, f in enumerate(files)}
    cmd = [common["binary"], "-f", "json_new", "-c", common["criteria"]]
    for t in common["tests"]:
        cmd += ["-t", t]
    for o in common["options"]:
        cmd += ["-O", o]
    for f in files:
        cmd += ["-o", str(outputs[f])]
    cmd += files
    env = {**os.environ, "ESGVOC_HOME": esgvoc_home} if esgvoc_home else None
    logger.info(f"qc: batched check of {len(files)} file(s) for {len(chunk)} rule(s)")
    started = datetime.now(timezone.utc).isoformat()
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env)
    return dict(
        command=cmd,
        outputs=outputs,
        returncode=proc.returncode,
        stdout=proc.stdout or "",
        stderr=proc.stderr or "",
        started=started,
        finished=datetime.now(timezone.utc).isoformat(),
    )


def _write_batched(job: dict, run: dict) -> bool:
    """Write one rule's report and execution evidence from a batched call.

    Returns False when the batched call cannot stand for this rule: the
    checker raised somewhere in the call, or one of the rule's files has no
    report. The caller then checks the rule on its own.
    """
    if _checker_execution_failed(run["returncode"], run["stderr"]):
        return False
    report: dict = {}
    for f in job["files"]:
        out = run["outputs"][f]
        if not out.exists():
            return False
        try:
            report.update(json.loads(out.read_text()))
        except json.JSONDecodeError:
            return False
    out_json = Path(job["report"])
    _write_atomic(out_json, json.dumps(report, indent=2) + "\n")
    rc = run["returncode"]
    evidence = dict(
        status="COMPLETED_WITH_FINDINGS" if rc == 1 else "COMPLETED",
        command=run["command"],
        files=job["files"],
        requested_suites=list(job["tests"]),
        criteria=job["criteria"],
        returncode=rc,
        checker_exception=False,
        report=str(out_json),
        batched=True,
        attempts=[
            dict(
                attempt=1,
                started=run["started"],
                finished=run["finished"],
                returncode=rc,
                stdout=run["stdout"],
                stderr=run["stderr"],
                report_present=True,
                report_refreshed=True,
            )
        ],
    )
    _write_atomic(_execution_path(out_json), json.dumps(evidence, indent=2) + "\n")
    return True


def flush(defer_dir, parallel: int = 4, local_root: str | None = None, max_files: int = 200) -> int:
    """Check every rule noted in ``defer_dir`` and write its sidecars.

    Rules that share checker, suites, criteria, options and esgvoc home are
    checked together, ``parallel`` checker processes at a time, each with at
    most about ``max_files`` files (a rule's files stay in one call). Each
    call's rules get their reports, and lose their notes, as soon as it ends,
    so a flush killed half way keeps what it checked and a second one goes on
    with the rest. esgvoc is
    read from a copy under ``local_root`` (default ``/tmp``, which is
    node-local tmpfs on Levante compute nodes; ``TMPDIR`` is not used because
    the shard runners point it at Lustre). Returns the number of rules whose
    ``qc_fail_on_*`` flags tripped.
    """
    defer_dir = Path(defer_dir)
    notes = sorted(p for p in defer_dir.glob("*.json")) if defer_dir.is_dir() else []
    if not notes:
        logger.info(f"qc: nothing to check in {defer_dir}")
        return 0
    jobs = [dict(json.loads(p.read_text()), note=str(p)) for p in notes]
    groups: dict[tuple, list[dict]] = {}
    for job in jobs:
        key = (job["binary"], tuple(job["tests"]), job["criteria"], tuple(job["options"]), job["esgvoc_home"])
        groups.setdefault(key, []).append(job)

    failures = 0
    with tempfile.TemporaryDirectory(prefix="pycmor_qc_", dir=local_root or "/tmp") as tmp:
        copies: dict = {}
        for g, (key, members) in enumerate(groups.items()):
            esgvoc = _local_esgvoc(key[4] or os.environ.get("ESGVOC_HOME"), Path(tmp), copies)
            total = sum(len(job["files"]) for job in members)
            chunks = _chunks(members, max(parallel, -(-total // max(1, max_files))))
            workdirs = []
            for c in range(len(chunks)):
                workdirs.append(Path(tmp) / f"g{g}_c{c}")
                workdirs[-1].mkdir()
            with ThreadPoolExecutor(max(1, min(parallel, len(chunks)))) as pool:
                pending = {pool.submit(_check_chunk, ch, wd, esgvoc): (ch, wd) for ch, wd in zip(chunks, workdirs)}
                for done in as_completed(pending):
                    run = done.result()
                    chunk, workdir = pending[done]
                    for job in chunk:
                        try:
                            _finish_job(job, run, esgvoc)
                        except QCFailure as exc:
                            failures += 1
                            logger.error(str(exc))
                        except Exception as exc:
                            # Keep the note: the next flush, or the year driver's
                            # warning, shows that this rule has no QC.
                            failures += 1
                            logger.error(f"qc[{job['cmor_var']}/{job['table_id']}]: not checked: {exc!r}")
                            continue
                        Path(job["note"]).unlink(missing_ok=True)
                    # /tmp is RAM on the compute nodes; a whole experiment has ~10^5 reports.
                    shutil.rmtree(workdir, ignore_errors=True)
    return failures


def _finish_job(job: dict, run: dict, esgvoc: str | None) -> None:
    if _write_batched(job, run):
        rc, err = run["returncode"], run["stderr"]
    else:
        logger.warning(
            f"qc[{job['cmor_var']}/{job['table_id']}]: batched call rc={run['returncode']} "
            f"cannot stand for this rule; checking it on its own"
        )
        rc, err = _run_cchecker(
            job["binary"],
            job["tests"],
            job["criteria"],
            Path(job["report"]),
            [Path(f) for f in job["files"]],
            job["attempts"],
            job["options"],
            esgvoc,
        )
    _evaluate(job, rc, err)


def _main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m pycmor.std_lib.qc")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("flush", help="check the rules left in a PYCMOR_QC_DEFER_DIR")
    p.add_argument("defer_dir")
    p.add_argument("--parallel", type=int, default=4, help="checker processes at once (default 4)")
    p.add_argument("--local-root", default=None, help="where the esgvoc copy goes (default /tmp)")
    p.add_argument("--max-files", type=int, default=200, help="files per checker call, about (default 200)")
    args = parser.parse_args(argv)
    failures = flush(args.defer_dir, args.parallel, args.local_root, args.max_files)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(_main())
