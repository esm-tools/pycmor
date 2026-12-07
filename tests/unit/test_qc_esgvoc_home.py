"""The QC step can give the checker its own ESGVOC_HOME (from the HR branch, 7e015786)."""

import os
from pathlib import Path
from types import SimpleNamespace

from pycmor.std_lib import qc


def test_qc_step_gives_the_checker_its_own_esgvoc_home(tmp_path, monkeypatch):
    seen = []

    def fake_run(cmd, **kw):
        seen.append(kw.get("env"))
        Path(cmd[cmd.index("-o") + 1]).write_text("{}")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(qc.subprocess, "run", fake_run)
    monkeypatch.setenv("ESGVOC_HOME", "/campaign/esgvoc")
    qc._run_cchecker("cchecker.py", ["cf"], "normal", tmp_path / "a.json", [tmp_path / "f.nc"], 1, (), "/c/esgvoc-qc")
    qc._run_cchecker("cchecker.py", ["cf"], "normal", tmp_path / "b.json", [tmp_path / "f.nc"], 1, ())
    assert seen[0]["ESGVOC_HOME"] == "/c/esgvoc-qc" and seen[0]["PATH"] == os.environ["PATH"]
    assert seen[1] is None, "without qc_esgvoc_home the checker inherits the shard's environment"
    assert os.environ["ESGVOC_HOME"] == "/campaign/esgvoc"
