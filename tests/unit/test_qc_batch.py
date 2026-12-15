"""Batched QC: the step leaves a note, ``flush`` checks all notes together and
writes the same per-rule sidecars the step would have written on its own."""

import json
import os
import stat
import sys
from types import SimpleNamespace

import pytest

from pycmor.std_lib import qc

TAIL = "AWI-ESM3-4-2-veg-HR_1pctCO2_r1i1p1f1_185001-185012.nc"

# Stands in for cchecker.py. Pairs each -o with its dataset like cchecker does,
# records how it was called, and exits 1 ("findings") like a normal run.
# FAKE_BATCH_FAILS makes any call with more than one dataset raise.
FAKE = """#!{python}
import json, os, sys
args = sys.argv[1:]
outs, files, i = [], [], 0
while i < len(args):
    if args[i] in ("-f", "-c", "-t", "-O"):
        i += 2
    elif args[i] == "-o":
        outs.append(args[i + 1]); i += 2
    else:
        files.append(args[i]); i += 1
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(json.dumps(dict(files=files, esgvoc=os.environ.get("ESGVOC_HOME"))) + "\\n")
if os.environ.get("FAKE_BATCH_FAILS") and len(files) > 1:
    print("Traceback (most recent call last):", file=sys.stderr)
    sys.exit(2)
def suites(f):
    return {{"cf": {{"high_count": 0, "medium_count": 1, "low_count": 0, "possible_points": 3,
                    "medium_priorities": [{{"name": "§2.3 names", "msgs": ["x in " + os.path.basename(f)]}}]}}}}
if len(outs) == 1:
    json.dump({{f: suites(f) for f in files}}, open(outs[0], "w"))
else:
    for o, f in zip(outs, files):
        json.dump({{f: suites(f)}}, open(o, "w"))
sys.exit(1)
"""


@pytest.fixture
def checker(tmp_path, monkeypatch):
    path = tmp_path / "cchecker.py"
    path.write_text(FAKE.format(python=sys.executable))
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setenv("FAKE_LOG", str(tmp_path / "calls.jsonl"))
    monkeypatch.setattr(qc, "_strip_leading_underscore_attrs", lambda files: None)
    return path


def calls(tmp_path):
    return [json.loads(line) for line in (tmp_path / "calls.jsonl").read_text().splitlines()]


def _rule(out_dir, var, binary, **kw):
    out_dir.mkdir(parents=True, exist_ok=True)
    for year in ("185001-185012", "185101-185112"):
        (out_dir / f"{var}_tavg-u-hxy-u_mon_glb_g122_{TAIL.replace('185001-185012', year)}").write_bytes(b"x" * 10)
    return SimpleNamespace(
        qc_enabled=True,
        qc_binary=str(binary),
        qc_tests=["cf"],
        output_directory=str(out_dir),
        cmor_variable=var,
        compound_name=f"atmos.{var}.tavg-u-hxy-u.mon.glb",
        grid_label="g122",
        **kw,
    )


def test_batched_reports_equal_the_single_ones(tmp_path, checker, monkeypatch):
    rules = [_rule(tmp_path / "out" / v, v, checker) for v in ("tas", "pr", "clt")]
    for r in rules:
        qc.run_compliance_checker(None, r)
    single = {
        r.cmor_variable: json.loads(next((tmp_path / "out" / r.cmor_variable).glob("qc_*.json")).read_text())
        for r in rules
    }
    assert len(calls(tmp_path)) == 3

    pending = tmp_path / "pending"
    monkeypatch.setenv(qc.DEFER_ENV, str(pending))
    for r in rules:
        for p in (tmp_path / "out" / r.cmor_variable).glob("*.json"):
            p.unlink()
        assert qc.run_compliance_checker("data", r) == "data"
    assert len(calls(tmp_path)) == 3, "deferred rules must not call the checker"
    assert len(list(pending.glob("*.json"))) == 3

    monkeypatch.delenv(qc.DEFER_ENV)
    assert qc.flush(pending, parallel=2, local_root=str(tmp_path)) == 0
    batched_calls = calls(tmp_path)[3:]
    assert len(batched_calls) == 2 and sum(len(c["files"]) for c in batched_calls) == 6
    assert not list(pending.glob("*.json")), "checked notes are removed"
    for r in rules:
        d = tmp_path / "out" / r.cmor_variable
        report = next(d.glob("qc_*.json"))
        assert json.loads(report.read_text()) == single[r.cmor_variable]
        evidence = json.loads(next(d.glob("checker_execution_*.json")).read_text())
        assert evidence["status"] == "COMPLETED_WITH_FINDINGS" and evidence["batched"]
        assert sorted(evidence["files"]) == sorted(str(p) for p in d.glob("*.nc"))


def test_a_rules_files_stay_in_one_checker_call(tmp_path, checker, monkeypatch):
    monkeypatch.setenv(qc.DEFER_ENV, str(tmp_path / "pending"))
    for v in ("tas", "pr", "clt", "hus"):
        qc.run_compliance_checker(None, _rule(tmp_path / "out" / v, v, checker))
    qc.flush(tmp_path / "pending", parallel=3, local_root=str(tmp_path))
    for call in calls(tmp_path):
        assert len(call["files"]) % 2 == 0
        assert len({os.path.basename(f).split("_")[0] for f in call["files"]}) == len(call["files"]) // 2


def test_esgvoc_is_read_from_a_local_copy(tmp_path, checker, monkeypatch):
    source = tmp_path / "esgvoc-qc"
    (source / "dbs").mkdir(parents=True)
    (source / "dbs" / "cmip7.active.json").write_text("{}")
    monkeypatch.setenv(qc.DEFER_ENV, str(tmp_path / "pending"))
    qc.run_compliance_checker(None, _rule(tmp_path / "out" / "tas", "tas", checker, qc_esgvoc_home=str(source)))
    local = tmp_path / "local"
    local.mkdir()
    qc.flush(tmp_path / "pending", local_root=str(local))
    (call,) = calls(tmp_path)
    assert call["esgvoc"].startswith(str(local)) and call["esgvoc"] != str(source)
    assert not list(local.iterdir()), "the local copy goes away with the flush"


def test_a_failing_batch_falls_back_to_one_call_per_rule(tmp_path, checker, monkeypatch):
    monkeypatch.setenv("FAKE_BATCH_FAILS", "1")
    monkeypatch.setenv(qc.DEFER_ENV, str(tmp_path / "pending"))
    rules = [_rule(tmp_path / "out" / v, v, checker) for v in ("tas", "pr")]
    for r in rules:
        qc.run_compliance_checker(None, r)
    monkeypatch.setenv("FAKE_BATCH_FAILS", "")
    # The rule's own two files in one call must still pass, so only fail batches of rules.
    monkeypatch.setattr(qc, "_check_chunk", _failing_chunk(qc._check_chunk))
    qc.flush(tmp_path / "pending", parallel=1, local_root=str(tmp_path))
    for r in rules:
        d = tmp_path / "out" / r.cmor_variable
        evidence = json.loads(next(d.glob("checker_execution_*.json")).read_text())
        assert "batched" not in evidence, "the rule was checked on its own"
        assert evidence["status"] == "COMPLETED_WITH_FINDINGS"
        assert len(json.loads(next(d.glob("qc_*.json")).read_text())) == 2


def _failing_chunk(real):
    def run(chunk, workdir, esgvoc):
        result = real(chunk, workdir, esgvoc)
        return dict(result, returncode=2, stderr="Traceback (most recent call last):\n")

    return run


def test_fail_flags_are_counted_not_raised(tmp_path, checker, monkeypatch):
    monkeypatch.setenv(qc.DEFER_ENV, str(tmp_path / "pending"))
    qc.run_compliance_checker(None, _rule(tmp_path / "out" / "tas", "tas", checker, qc_fail_on_checker_error=True))
    qc.run_compliance_checker(None, _rule(tmp_path / "out" / "pr", "pr", checker))
    monkeypatch.setattr(qc, "_check_chunk", _failing_chunk(qc._check_chunk))
    monkeypatch.setattr(qc, "_checker_execution_failed", lambda rc, err: True)
    assert qc.flush(tmp_path / "pending", local_root=str(tmp_path)) == 1
    assert not list((tmp_path / "pending").glob("*.json"))


def test_a_broken_note_does_not_stop_the_others(tmp_path, checker, monkeypatch):
    monkeypatch.setenv(qc.DEFER_ENV, str(tmp_path / "pending"))
    for v in ("tas", "pr"):
        qc.run_compliance_checker(None, _rule(tmp_path / "out" / v, v, checker))
    note = next((tmp_path / "pending").glob("*pr*.json"))
    note.write_text(json.dumps(dict(json.loads(note.read_text()), report=str(tmp_path / "gone" / "qc_pr.json"))))
    assert qc.flush(tmp_path / "pending", parallel=1, local_root=str(tmp_path)) == 1
    assert list((tmp_path / "out" / "tas").glob("qc_*.json")), "tas is still checked"
    assert [p.name for p in (tmp_path / "pending").glob("*.json")] == [note.name], "the broken note is kept"


def test_flush_of_an_empty_or_missing_directory(tmp_path):
    assert qc.flush(tmp_path / "nothing") == 0
    assert qc._main(["flush", str(tmp_path / "nothing")]) == 0


def test_max_files_makes_more_calls_than_processes(tmp_path, checker, monkeypatch):
    monkeypatch.setenv(qc.DEFER_ENV, str(tmp_path / "pending"))
    for v in ("tas", "pr", "clt", "hus", "ua", "va"):
        qc.run_compliance_checker(None, _rule(tmp_path / "out" / v, v, checker))
    assert qc.flush(tmp_path / "pending", parallel=2, local_root=str(tmp_path), max_files=4) == 0
    made = calls(tmp_path)
    assert len(made) == 3 and all(len(c["files"]) == 4 for c in made)
    assert not list((tmp_path / "pending").glob("*.json"))
    assert len(list((tmp_path / "out").glob("*/qc_*.json"))) == 6


def test_the_same_rule_for_several_years_keeps_every_note(tmp_path, checker, monkeypatch):
    # One worker converts the same product for several years, each into its own
    # attempt directory. Every year must be checked, not only the last one.
    monkeypatch.setenv(qc.DEFER_ENV, str(tmp_path / "pending"))
    years = [tmp_path / "attempts" / f"{year}__tas" for year in (1851, 1852, 1853)]
    for out in years:
        qc.run_compliance_checker(None, _rule(out, "tas", checker))
    assert len(list((tmp_path / "pending").glob("*.json"))) == 3
    qc.run_compliance_checker(None, _rule(years[0], "tas", checker))
    assert len(list((tmp_path / "pending").glob("*.json"))) == 3, "a rerun replaces its own note"
    assert qc.flush(tmp_path / "pending", local_root=str(tmp_path)) == 0
    for out in years:
        assert len(list(out.glob("qc_*.json"))) == 1
    assert not list((tmp_path / "pending").glob("*.json"))
