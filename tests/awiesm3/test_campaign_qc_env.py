"""The QC checker env of a production campaign: built and checked by campaign.py, handed to the rules."""

import importlib.util
import json
import os
import stat
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
PROFILE = REPO / "examples" / "production" / "awiesm3-veg-hr-cmip7-1"


def _load(name):
    spec = importlib.util.spec_from_file_location(name, REPO / "examples" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def campaign():
    return _load("campaign")


@pytest.fixture(scope="module")
def repoint():
    return _load("repoint_hr_year")


def _profile(tmp_path, campaign):
    pdir = tmp_path / "profile"
    pdir.mkdir()
    for name in (*campaign.PRODUCTION_FILES, campaign.QC_LOCK):
        (pdir / name).write_text(name + "\n")
    return pdir


def _cfg(tmp_path):
    env = tmp_path / "envs" / "p1"
    (env / "bin").mkdir(parents=True)
    (env / "bin" / "cchecker.py").write_text("#!/old/python\nimport sys\n")
    return {"production": "p1", "_env": str(env), "_qc_env": str(env) + "-qc", "source_builds": None}


def test_qc_env_is_a_venv_over_production_with_its_own_cchecker(campaign, tmp_path, monkeypatch):
    pdir = _profile(tmp_path, campaign)
    cfg = _cfg(tmp_path)
    pins = {"qc": {"known_conflicts": ["cc-plugin-wcrp 2.4.0 has requirement compliance-checker==6.1.0"]}}
    lock = "cc-plugin-wcrp @ git+https://github.com/ESGF/cc-plugin-wcrp.git@" + "e" * 40 + "\npyfive==1.3.1\n"
    (pdir / campaign.QC_LOCK).write_text(lock)
    calls = []

    def run(cmd, **kw):
        calls.append(cmd)
        if cmd[1:3] == ["-m", "venv"]:
            (Path(cmd[-1]) / "bin").mkdir(parents=True)
        if cmd[-2:] == ["freeze", "--local"]:
            return lock
        return ""

    monkeypatch.setattr(campaign, "_run", run)

    class Check:
        returncode = 1
        stdout = "cc-plugin-wcrp 2.4.0 has requirement compliance-checker==6.1.0, but you have 6.1.1.dev124.\n"

    real_subprocess_run = campaign.subprocess.run
    monkeypatch.setattr(
        campaign.subprocess,
        "run",
        lambda cmd, **kw: Check() if cmd[1:4] == ["-m", "pip", "check"] else real_subprocess_run(cmd, **kw),
    )
    prefix = campaign._ensure_qc_env(cfg, pdir, pins)
    assert calls[0] == [str(Path(cfg["_env"]) / "bin" / "python"), "-m", "venv", "--system-site-packages", str(prefix)]
    assert ["--no-deps", "-r", str(pdir / campaign.QC_LOCK)] == calls[1][-3:]
    script = (prefix / "bin" / "cchecker.py").read_text()
    assert script.splitlines()[0] == f"#!{prefix / 'bin' / 'python'}" and "import sys" in script
    marker = json.loads((prefix / campaign.QC_ENV_MARKER).read_text())
    assert marker == campaign._qc_want(cfg, pdir, pins)
    assert not os.stat(prefix).st_mode & stat.S_IWUSR, "the QC env is made read-only like the production env"
    # Reused as long as nothing changed; a changed QC lock is refused.
    calls.clear()
    assert campaign._ensure_qc_env(cfg, pdir, pins) == prefix and calls == []
    (pdir / campaign.QC_LOCK).chmod(0o644)
    (pdir / campaign.QC_LOCK).write_text("pyfive==1.3.2\n")
    with pytest.raises(campaign.CampaignError, match="other lock files"):
        campaign._ensure_qc_env(cfg, pdir, pins)
    os.system(f"chmod -R u+w {prefix}")


def test_qc_env_refuses_unknown_pip_conflicts_and_half_builds(campaign, tmp_path, monkeypatch):
    pdir = _profile(tmp_path, campaign)
    cfg = _cfg(tmp_path)
    pins = {"qc": {"known_conflicts": []}}

    def run(cmd, **kw):
        if cmd[1:3] == ["-m", "venv"]:
            (Path(cmd[-1]) / "bin").mkdir(parents=True)
        return ""

    monkeypatch.setattr(campaign, "_run", run)
    real_subprocess_run = campaign.subprocess.run
    bad = SimpleNamespace(returncode=1, stdout="esgvoc 7.3.0 has requirement pydantic>=2.12, but you have 2.0.\n")
    monkeypatch.setattr(
        campaign.subprocess,
        "run",
        lambda cmd, **kw: bad if cmd[1:4] == ["-m", "pip", "check"] else real_subprocess_run(cmd, **kw),
    )
    with pytest.raises(campaign.CampaignError, match="pip check"):
        campaign._ensure_qc_env(cfg, pdir, pins)
    # What the failed build left behind has no marker and is refused next time.
    with pytest.raises(campaign.CampaignError, match="did not finish"):
        campaign._ensure_qc_env(cfg, pdir, pins)


def test_campaign_hands_the_qc_env_to_the_shards(campaign, tmp_path, monkeypatch):
    cdir = tmp_path / "root" / "c1"
    cdir.mkdir(parents=True)
    path = cdir / "campaign.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "name": "c1",
                "run_root": "/work/run",
                "first_year": 1850,
                "last_year": 1851,
                "output_root": str(tmp_path / "out"),
                "drs_version": "v20261001",
                "mail": "me@example.org",
                "code_ref": "main",
                "experiment": "1pctCO2",
            }
        )
    )
    cfg = campaign.load(path)
    assert cfg["_qc_env"] == cfg["_env"] + "-qc" and cfg["_qc_esgvoc"] == str(cdir / "esgvoc-qc")
    pins = yaml.safe_load((PROFILE / "pins.yaml").read_text())
    monkeypatch.setattr(campaign, "_production", lambda cfg: (PROFILE, pins))
    values = campaign._env_values(cfg)
    assert values["PYCMOR_QC_BINARY"] == cfg["_qc_env"] + "/bin/cchecker.py"
    assert values["PYCMOR_QC_ESGVOC_HOME"] == cfg["_qc_esgvoc"]
    assert values["ESGVOC_HOME"] == cfg["_esgvoc"], "pycmor itself keeps its pinned CVs"
    del pins["qc"]
    assert "PYCMOR_QC_BINARY" not in campaign._env_values(cfg)


def test_real_profile_pins_a_qc_env(campaign):
    pins = yaml.safe_load((PROFILE / "pins.yaml").read_text())
    assert pins["qc"]["esgvoc"] != pins["esgvoc"], "the checker reads newer CVs than pycmor"
    lines = [ln for ln in (PROFILE / campaign.QC_LOCK).read_text().splitlines() if ln and not ln.startswith("#")]
    for ln in lines:
        assert "==" in ln or ("@ git+" in ln and len(ln.rsplit("@", 1)[1]) == 40), f"not pinned exactly: {ln}"
    assert any(ln.startswith("cc-plugin-wcrp @") for ln in lines)


def test_repoint_puts_the_qc_env_on_every_rule(repoint, monkeypatch):
    src = next((REPO / "awi-esm3-veg-hr-variables").glob("core_atm/cmip7_awiesm3-veg-hr_atmos.yaml"))
    plain = yaml.safe_load(repoint.repoint_yaml(src, "/work/run", "1852", "1pctCO2"))
    assert "qc_binary" not in plain["inherit"] and "qc_esgvoc_home" not in plain["inherit"]
    monkeypatch.setenv("PYCMOR_QC_BINARY", "/envs/p1-qc/bin/cchecker.py")
    monkeypatch.setenv("PYCMOR_QC_ESGVOC_HOME", "/c1/esgvoc-qc")
    doc = yaml.safe_load(repoint.repoint_yaml(src, "/work/run", "1852", "1pctCO2"))
    assert doc["inherit"]["qc_binary"] == "/envs/p1-qc/bin/cchecker.py"
    assert doc["inherit"]["qc_esgvoc_home"] == "/c1/esgvoc-qc"
    assert doc["inherit"]["time_units"] == "days since 1850-01-01"


def test_qc_step_gives_the_checker_its_own_esgvoc_home(tmp_path, monkeypatch):
    sys.path.insert(0, str(REPO / "src"))
    from pycmor.std_lib import qc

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
