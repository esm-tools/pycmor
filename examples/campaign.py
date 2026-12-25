#!/usr/bin/env python3
"""One cmorization campaign per experiment, pinned to one version of the code.

A campaign is a directory holding a ``campaign.yaml``. Everything that differs
between experiments lives in that file; the tier yamls and scripts are never
copied or edited per experiment. ``setup`` clones pycmor into ``code/`` at
``code_ref`` and pins the resulting commit, so fixes pushed while a 150-year
chain is running do not change the code halfway through it. Every job checks
the pin before it starts (``verify``) and refuses to run if the code or the
data-defining part of the campaign has moved.

Subcommands
-----------
    campaign.py setup  <campaign.yaml> [--repin]   clone and pin, create dirs
    campaign.py env    <campaign.yaml>             shell exports for the chain
    campaign.py verify <campaign.yaml>             exit 1 if code or campaign moved
    campaign.py apply  <campaign.yaml> <yamls_dir> bind generated tier yamls
    campaign.py queued <campaign.yaml>             the campaign's jobs in the queue
    campaign.py stop   <campaign.yaml>             cancel the chain and its shards

Example ``campaign.yaml``::

    name: 1pctCO2                  # job names: pycmor-1pctCO2-y1850
    run_root: /work/bb1469/a270089/runtime/awiesm3-v3.4.2/AWI-ESM3-VEG-HR-CMIP7-1pctCO2_1949
    first_year: 1850
    last_year: 1999
    output_root: /work/<esgf-project>/CMIP7   # complete years are moved here
    drs_version: v20261001
    mail: jan.streffing@awi.de
    code_ref: feat/cmip7-awiesm3-veg-hr       # branch, tag or commit; pinned at setup
    experiment: 1pctCO2            # metadata profile in repoint_hr_year.EXPERIMENTS
    model: hr                      # optional, hr (default) or lr; repoint_hr_year.MODELS

The experiment metadata (experiment_id, parent and branch attributes) comes
from the named profile in ``repoint_hr_year.py``, so it is reviewed in git and
pinned with the code. ``inherit`` (optional) adds tier ``inherit`` values that
no profile covers; it may not repeat a key the profile already sets.

Optional: ``workroot`` (default ``<campaign>/work``; put it in the same
project as ``output_root`` so publishing is a rename, not a copy),
``account`` (bb1469), ``driver_attempts`` (3), ``first_year_attempts`` (2, for
the first year of every launch), ``max_consecutive_fails`` (2),
``conda_init``, ``conda_env``, ``code_repo`` (default: this checkout),
``with_gr`` (false; true also writes the regridded FESOM output, g131),
``overlap`` (false; true runs two years at once, see run_year_chain.sbatch; it
changes when years run, not what they write, so it is not pinned),
``rules`` (none; a list of rule names runs only those rules in every year, to
redo a few products over years that are already published. Pinned, and best
kept in a campaign of its own next to the one that wrote the years).

Where campaigns run: ``campaign_root`` (campaign.yaml, then
``$PYCMOR_CAMPAIGN_ROOT``, then ``/work/bb1469/$USER/cmor_campaigns``). Put
each campaign in ``<campaign_root>/<name>/``; the production envs are built in
``<campaign_root>/envs/``. Nothing here is the output, which goes to
``output_root``.

Production: ``production`` names a profile in ``examples/production/`` of the
pinned code (default ``awiesm3-veg-hr-cmip7-1`` for HR, none for LR;
``production: null`` keeps the shared ``conda_env``). Setup builds that
profile's env once per campaign_root from its lock files and gives the
campaign its own CMIP7 tables, CVs and Data Request at the pinned versions,
and checksums the static inputs. ``verify`` checks all of it again before
every year, so work elsewhere (LR, a pip install, a git pull, a CV refresh)
cannot reach a running campaign.
"""

import argparse
import copy
import datetime
import fcntl
import hashlib
import importlib.util
import json
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
# The tier yamls name this checkout by absolute path (aicc grid config,
# LPJ-GUESS custom steps). ``apply`` rebinds them to the campaign's code.
TEMPLATE_REPO = "/work/ab0246/a270092/software/pycmor"

REQUIRED = (
    "name",
    "run_root",
    "first_year",
    "last_year",
    "output_root",
    "drs_version",
    "mail",
    "code_ref",
    "experiment",
)
# What determines the content of the output. Changing any of these after
# setup would make one campaign's years disagree with each other.
PINNED_FIELDS = ("run_root", "output_root", "drs_version", "experiment", "inherit")
DEFAULTS = {
    "account": "bb1469",
    "driver_attempts": 3,
    "first_year_attempts": 2,
    "max_consecutive_fails": 2,
    "conda_init": "/work/ab0246/a270092/software/miniforge3/etc/profile.d/conda.sh",
    "conda_env": "pycmor_py312",
}
DEFAULT_CAMPAIGN_ROOT = "/work/bb1469/${USER}/cmor_campaigns"
# The production profile each model gets unless campaign.yaml names one.
DEFAULT_PRODUCTION = {"hr": "awiesm3-veg-hr-cmip7-1"}
PRODUCTION_FILES = ("conda-explicit.txt", "requirements.lock", "activate.sh", "pins.yaml")
# Written into a production env as the last step of a build that checked out.
ENV_MARKER = "pycmor-production.json"
# Same for the QC env next to it (a profile with a ``qc`` section in pins.yaml).
QC_ENV_MARKER = "pycmor-qc.json"
QC_LOCK = "qc-requirements.lock"


class CampaignError(Exception):
    pass


def _repoint_module():
    spec = importlib.util.spec_from_file_location("repoint_hr_year", HERE / "repoint_hr_year.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def experiment_profiles(model="hr"):
    """The metadata profiles repoint_hr_year.py applies, keyed by experiment."""
    return _repoint_module().experiment_profiles(model)


def load(path):
    path = Path(path).resolve()
    with open(path) as fh:
        cfg = yaml.safe_load(fh) or {}
    missing = [k for k in REQUIRED if k not in cfg]
    if missing:
        raise CampaignError(f"{path}: missing {', '.join(missing)}")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*", str(cfg["name"])):
        raise CampaignError(f"name {cfg['name']!r}: letters, digits and '-' only (it goes into job names)")
    if not re.fullmatch(r"v\d{8}", str(cfg["drs_version"])):
        raise CampaignError(f"drs_version {cfg['drs_version']!r} is not vYYYYMMDD")
    if int(cfg["first_year"]) > int(cfg["last_year"]):
        raise CampaignError("first_year is after last_year")
    cfg.setdefault("model", "hr")
    models = _repoint_module().MODELS
    if cfg["model"] not in models:
        raise CampaignError(f"model {cfg['model']!r} unknown; known: {', '.join(sorted(models))}")
    profiles = experiment_profiles(cfg["model"])
    if cfg["experiment"] not in profiles:
        raise CampaignError(f"experiment {cfg['experiment']!r} has no profile; known: {', '.join(sorted(profiles))}")
    cfg.setdefault("inherit", {})
    if not isinstance(cfg["inherit"], dict):
        raise CampaignError("inherit must be a mapping")
    clash = sorted(set(cfg["inherit"]) & (set(profiles[cfg["experiment"]]) | {"experiment_id"}))
    if clash:
        raise CampaignError(
            f"inherit sets {', '.join(clash)}, which the {cfg['experiment']!r} profile in repoint_hr_year.py "
            "owns. Change the profile there instead, so there is one source for experiment metadata."
        )
    for key in ("run_root", "output_root"):
        if not str(cfg[key]).startswith("/"):
            raise CampaignError(f"{key} must be an absolute path")
    for k, v in DEFAULTS.items():
        cfg.setdefault(k, v)
    cfg["first_year"], cfg["last_year"] = int(cfg["first_year"]), int(cfg["last_year"])
    cdir = path.parent
    if str(cdir).startswith(TEMPLATE_REPO + "/") or str(cdir) == TEMPLATE_REPO:
        raise CampaignError(f"keep campaigns outside the template checkout {TEMPLATE_REPO}")
    cfg.setdefault("workroot", str(cdir / "work"))
    cfg.setdefault("code_repo", str(HERE.parent))
    root = cfg.get("campaign_root") or os.environ.get("PYCMOR_CAMPAIGN_ROOT") or DEFAULT_CAMPAIGN_ROOT
    cfg["campaign_root"] = os.path.expandvars(str(root))
    if "$" in cfg["campaign_root"] or not cfg["campaign_root"].startswith("/"):
        raise CampaignError(f"campaign_root {root!r} does not resolve to an absolute path")
    cfg.setdefault("with_gr", False)
    if not isinstance(cfg["with_gr"], bool):
        raise CampaignError(f"with_gr must be true or false, not {cfg['with_gr']!r}")
    cfg.setdefault("overlap", False)
    if not isinstance(cfg["overlap"], bool):
        raise CampaignError(f"overlap must be true or false, not {cfg['overlap']!r}")
    cfg.setdefault("rules", None)
    rules = cfg["rules"]
    if rules is not None and (
        not isinstance(rules, list)
        or not rules
        or not all(isinstance(r, str) and re.fullmatch(r"[A-Za-z0-9_.-]+", r) for r in rules)
    ):
        raise CampaignError(f"rules must be a non-empty list of rule names, not {rules!r}")
    cfg.setdefault("production", DEFAULT_PRODUCTION.get(cfg["model"]))
    if cfg["production"] is not None and not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", str(cfg["production"])):
        raise CampaignError(f"production {cfg['production']!r} is not a profile name")
    cfg["_file"] = str(path)
    cfg["_dir"] = str(cdir)
    cfg["_code"] = str(cdir / "code")
    cfg["_logs"] = str(cdir / "logs")
    cfg["_pin"] = str(cdir / "pinned.json")
    if cfg["production"]:
        cfg["_env"] = str(Path(cfg["campaign_root"]) / "envs" / cfg["production"])
        cfg["_tables"] = str(cdir / "cmip7-cmor-tables")
        cfg["_esgvoc"] = str(cdir / "esgvoc")
        cfg["_qc_env"] = cfg["_env"] + "-qc"
        cfg["_qc_esgvoc"] = str(cdir / "esgvoc-qc")
        cfg["_dreq"] = str(cdir / "dreq")
    return cfg


def _git(*args, cwd=None, check=True):
    res = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True)
    if check and res.returncode != 0:
        raise CampaignError(f"git {' '.join(args)} failed: {res.stderr.strip()}")
    return res.stdout.strip()


def _resolve(code, ref):
    # origin/ first: a branch name must follow the branch as fetched, not the
    # local branch the clone happened to create.
    for cand in (f"origin/{ref}", ref):
        res = subprocess.run(
            ["git", "rev-parse", "--verify", "-q", f"{cand}^{{commit}}"], cwd=code, capture_output=True, text=True
        )
        if res.returncode == 0:
            return res.stdout.strip()
    raise CampaignError(f"code_ref {ref!r} not found in {code}")


def _pinned_view(cfg, sha):
    view = {"code_commit": sha, **{k: cfg[k] for k in PINNED_FIELDS}}
    # The model is pinned too, but only recorded when it is not the default,
    # so the pins of the HR campaigns started before the field existed still
    # verify.
    if cfg.get("model", "hr") != "hr":
        view["model"] = cfg["model"]
    if cfg.get("production"):
        view["production"] = cfg["production"]
    if cfg.get("with_gr"):
        view["with_gr"] = True
    if cfg.get("rules"):
        view["rules"] = list(cfg["rules"])
    return view


def _sha256(path, algo="sha256"):
    h = hashlib.new(algo)
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 24), b""):
            h.update(chunk)
    return h.hexdigest()


def _production(cfg):
    """The production profile of the pinned code: its directory and pins."""
    pdir = Path(cfg["_code"]) / "examples" / "production" / cfg["production"]
    missing = [f for f in PRODUCTION_FILES if not (pdir / f).is_file()]
    if missing:
        raise CampaignError(f"production {cfg['production']!r}: {pdir} lacks {', '.join(missing)}")
    pins = yaml.safe_load((pdir / "pins.yaml").read_text())
    return pdir, pins


def _env_want(cfg, pdir, pins):
    return {
        "production": cfg["production"],
        **{f: _sha256(pdir / f) for f in ("conda-explicit.txt", "requirements.lock", "activate.sh")},
        "source_builds": pins.get("source_builds"),
    }


def _run(cmd, env=None, what=None):
    res = subprocess.run(cmd, capture_output=True, text=True, env=env)
    if res.returncode != 0:
        tail = "\n".join((res.stderr or res.stdout).strip().splitlines()[-15:])
        raise CampaignError(f"{what or ' '.join(map(str, cmd))} failed:\n{tail}")
    return res.stdout


def _req_name(name):
    return re.sub(r"[-_.]+", "-", name.strip().lower())


def _normalized_requirements(lines):
    """pip requirement lines as a comparable set. Packages conda installed
    (``name @ file://...`` in pip freeze) belong to conda-explicit.txt."""
    out = set()
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, sep, rest = re.split(r"(==| @ )", line, maxsplit=1)
        if rest.startswith("file://"):
            continue
        out.add(_req_name(name) + sep + rest.strip())
    return out


# Run inside the env after its activate hook: the HDF5 and netCDF-C that h5py
# and netCDF4 actually loaded, and whether tripyview was installed with its
# package data (found without importing it, which warms up numba).
_LIBS_PROBE = """
import ctypes, importlib.util, json, os, h5py, netCDF4
ts = ctypes.c_bool()
ctypes.CDLL("libhdf5.so.310").H5is_library_threadsafe(ctypes.byref(ts))
tpv = importlib.util.find_spec("tripyview").submodule_search_locations[0]
print(json.dumps({"hdf5": h5py.version.hdf5_version, "hdf5_netcdf4": netCDF4.__hdf5libversion__,
                  "hdf5_threadsafe": ts.value, "netcdf": netCDF4.__netcdf4libversion__,
                  "tripyview_shapefiles": os.path.isfile(os.path.join(tpv, "shapefiles/moc_basins/Atlantic_MOC.shp"))}))
"""


def _check_libs(prefix, expect):
    hook = prefix / "etc" / "conda" / "activate.d" / "pycmor-production.sh"
    out = _run(
        [
            "bash",
            "-c",
            f"source {shlex.quote(str(hook))} && {shlex.quote(str(prefix / 'bin' / 'python'))} -c \"$0\"",
            _LIBS_PROBE,
        ],
        what="library check",
    )
    got = json.loads(out.strip().splitlines()[-1])
    want = {
        "hdf5": expect["hdf5"],
        "hdf5_netcdf4": expect["hdf5"],
        "hdf5_threadsafe": expect["hdf5_threadsafe"],
        "netcdf": expect["netcdf"],
        "tripyview_shapefiles": True,
    }
    if got != want:
        raise CampaignError(f"{prefix} reports {got}, the production expects {want}")


def _pip_install(prefix, pdir, builds):
    """The lock from wheels, except the packages built from source."""
    py = str(prefix / "bin" / "python")
    source = {_req_name(p) for p in builds.get("packages", [])}
    binary, from_source = [], []
    for line in (pdir / "requirements.lock").read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            name = re.split(r"(==| @ )", line, maxsplit=1)[0]
            (from_source if _req_name(name) in source else binary).append(line.strip())
    wheels = prefix / "pycmor-wheels.txt"
    wheels.write_text("\n".join(binary) + "\n")
    _run([py, "-m", "pip", "install", "-q", "--no-deps", "-r", str(wheels)], what="pip install")
    wheels.unlink()
    if from_source:
        _run(
            [
                py,
                "-m",
                "pip",
                "install",
                "-q",
                "--no-deps",
                "--no-build-isolation",
                "--no-cache-dir",
                "--no-binary",
                ",".join(builds["packages"]),
                *from_source,
            ],
            env={**os.environ, **{k: str(v) for k, v in builds.get("env", {}).items()}},
            what=f"building {', '.join(builds['packages'])}",
        )


def _ensure_env(cfg, pdir, pins):
    """Build the production env once per campaign_root, or check the one there.

    conda envs cannot be moved after they are built (scripts carry their own
    path), so the build happens in place and the marker file is written last:
    a prefix without it is an interrupted build and is refused."""
    prefix = Path(cfg["_env"])
    want = _env_want(cfg, pdir, pins)
    prefix.parent.mkdir(parents=True, exist_ok=True)
    with open(prefix.parent / f".{prefix.name}.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        marker = prefix / ENV_MARKER
        if marker.exists():
            have = json.loads(marker.read_text())
            if have != want:
                raise CampaignError(
                    f"{prefix} was built from other lock files than {pdir}. A profile's lock files must not "
                    "change once envs exist; make a new profile instead."
                )
            return prefix
        if prefix.exists():
            raise CampaignError(f"{prefix} has no {ENV_MARKER}: an earlier build did not finish. Remove it and rerun.")
        print(f"building production env {prefix} (about 15 minutes, once per campaign_root)", file=sys.stderr)
        _run(
            [
                "bash",
                "-c",
                f"source {shlex.quote(cfg['conda_init'])} && conda create -y -q -p {shlex.quote(str(prefix))} "
                f"--file {shlex.quote(str(pdir / 'conda-explicit.txt'))}",
            ],
            what="conda create",
        )
        py = str(prefix / "bin" / "python")
        builds = pins.get("source_builds") or {}
        _pip_install(prefix, pdir, builds)
        hooks = prefix / "etc" / "conda" / "activate.d"
        hooks.mkdir(parents=True, exist_ok=True)
        (hooks / "pycmor-production.sh").write_text((pdir / "activate.sh").read_text())
        _run([py, "-m", "pip", "check"], what="pip check")
        got = _normalized_requirements(_run([py, "-m", "pip", "freeze"]).splitlines())
        locked = _normalized_requirements((pdir / "requirements.lock").read_text().splitlines())
        if got != locked:
            extra, short = sorted(got - locked), sorted(locked - got)
            raise CampaignError(f"{prefix} does not match the lock: extra {extra[:10]}, missing {short[:10]}")
        if builds.get("expect"):
            _check_libs(prefix, builds["expect"])
        marker.write_text(json.dumps(want, indent=1) + "\n")
        subprocess.run(["chmod", "-R", "a-w", str(prefix)], check=True)
    return prefix


def _ensure_tables(cfg, pins):
    tables = Path(cfg["_tables"])
    if not tables.exists():
        _git("clone", "--quiet", pins["cmip7_tables"]["repo"], str(tables))
    if _git("rev-parse", "HEAD", cwd=tables) != pins["cmip7_tables"]["commit"]:
        _git("checkout", "--quiet", "--detach", pins["cmip7_tables"]["commit"], cwd=tables)


def _check_tables(cfg, pins):
    tables = Path(cfg["_tables"])
    head = _git("rev-parse", "HEAD", cwd=tables)
    if head != pins["cmip7_tables"]["commit"]:
        raise CampaignError(f"{tables} is at {head[:10]}, the production pins {pins['cmip7_tables']['commit'][:10]}")
    if _git("status", "--porcelain", "--untracked-files=no", cwd=tables):
        raise CampaignError(f"{tables} has local changes")


def _esgvoc_env(cfg, home=None):
    return {**os.environ, "ESGVOC_HOME": home or cfg["_esgvoc"]}


def _ensure_esgvoc(cfg, pins, home=None, want=None, env_prefix=None):
    """Install the pinned CV versions into the campaign's own ESGVOC_HOME
    (or, for the QC checker, ``home`` with ``want`` through that env's esgvoc)."""
    home = home or cfg["_esgvoc"]
    want = want or pins["esgvoc"]
    marker = Path(home) / "pycmor-pinned.json"
    if marker.exists():
        if json.loads(marker.read_text()) != want:
            raise CampaignError(f"{home} holds other CV versions than the production pins")
        return
    Path(home).mkdir(parents=True, exist_ok=True)
    esgvoc = str(Path(env_prefix or cfg["_env"]) / "bin" / "esgvoc")
    _run([esgvoc, "use", *(f"{p}@{v}" for p, v in want.items())], env=_esgvoc_env(cfg, home), what="esgvoc use")
    marker.write_text(json.dumps(want, indent=1) + "\n")


def _qc_want(cfg, pdir, pins):
    return {
        "production": cfg["production"],
        "base": _env_want(cfg, pdir, pins),
        QC_LOCK: _sha256(pdir / QC_LOCK),
        "known_conflicts": pins["qc"].get("known_conflicts", []),
    }


def _ensure_qc_env(cfg, pdir, pins):
    """Build the QC checker env once per campaign_root, or check the one there.

    A venv over the production env, so it sees exactly the production packages
    and adds only qc-requirements.lock. Its cchecker.py is the production one
    with this venv's python, so the QC step runs the newer checker while pycmor
    and everything it imports stay on the production env."""
    prefix = Path(cfg["_qc_env"])
    want = _qc_want(cfg, pdir, pins)
    prefix.parent.mkdir(parents=True, exist_ok=True)
    with open(prefix.parent / f".{prefix.name}.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        marker = prefix / QC_ENV_MARKER
        if marker.exists():
            if json.loads(marker.read_text()) != want:
                raise CampaignError(
                    f"{prefix} was built from other lock files than {pdir}. A profile's lock files must not "
                    "change once envs exist; make a new profile instead."
                )
            return prefix
        if prefix.exists():
            raise CampaignError(
                f"{prefix} has no {QC_ENV_MARKER}: an earlier build did not finish. Remove it and rerun."
            )
        base = Path(cfg["_env"])
        _run([str(base / "bin" / "python"), "-m", "venv", "--system-site-packages", str(prefix)], what="venv")
        py = str(prefix / "bin" / "python")
        _run([py, "-m", "pip", "install", "-q", "--no-deps", "-r", str(pdir / QC_LOCK)], what="pip install (qc)")
        lines = (base / "bin" / "cchecker.py").read_text().splitlines(keepends=True)
        script = prefix / "bin" / "cchecker.py"
        script.write_text(f"#!{py}\n" + "".join(lines[1:] if lines[:1] and lines[0].startswith("#!") else lines))
        script.chmod(0o755)
        check = subprocess.run([py, "-m", "pip", "check"], capture_output=True, text=True)
        allowed = tuple(want["known_conflicts"])
        bad = [ln for ln in check.stdout.splitlines() if ln.strip() and not ln.startswith(allowed)]
        if check.returncode != 0 and bad:
            raise CampaignError(f"{prefix} pip check: {bad[:5]}")
        got = _normalized_requirements(_run([py, "-m", "pip", "freeze", "--local"]).splitlines())
        locked = _normalized_requirements((pdir / QC_LOCK).read_text().splitlines())
        if got != locked:
            extra, short = sorted(got - locked), sorted(locked - got)
            raise CampaignError(f"{prefix} does not match {QC_LOCK}: extra {extra[:10]}, missing {short[:10]}")
        marker.write_text(json.dumps(want, indent=1) + "\n")
        subprocess.run(["chmod", "-R", "a-w", str(prefix)], check=True)
    return prefix


def _dreq_file(cfg, pins):
    return Path(cfg["_dreq"]) / pins["dreq"]["version"] / "metadata.json"


def _ensure_dreq(cfg, pins):
    meta = _dreq_file(cfg, pins)
    if not meta.exists():
        meta.parent.mkdir(parents=True, exist_ok=True)
        tool = str(Path(cfg["_env"]) / "bin" / "export_dreq_lists_json")
        experiments = meta.parent / f"{pins['dreq']['version']}_experiments.json"
        _run([tool, "-a", pins["dreq"]["version"], str(experiments), "-m", str(meta)], what="export_dreq_lists_json")
    _check_dreq(cfg, pins)


def _check_dreq(cfg, pins):
    meta = _dreq_file(cfg, pins)
    if not meta.exists() or _sha256(meta) != pins["dreq"]["metadata_sha256"]:
        raise CampaignError(f"{meta} is missing or differs from the Data Request {pins['dreq']['version']} pinned")


def _inputs_record(cfg):
    return Path(cfg["_dir"]) / "provenance" / "inputs.json"


def _ensure_inputs(cfg, pins):
    """md5 every pinned static input, then remember its size and mtime."""
    record = {}
    for path, md5 in pins.get("inputs", {}).items():
        if not Path(path).is_file():
            raise CampaignError(f"input {path} is missing")
        if _sha256(path, "md5") != md5:
            raise CampaignError(f"input {path} differs from the file the production was validated with")
        st = os.stat(path)
        record[path] = [st.st_size, st.st_mtime_ns]
    _inputs_record(cfg).parent.mkdir(exist_ok=True)
    _inputs_record(cfg).write_text(json.dumps(record, indent=1) + "\n")


def _check_inputs(cfg, pins):
    rec = _inputs_record(cfg)
    if not rec.exists():
        raise CampaignError(f"{rec} missing; run setup")
    record = json.loads(rec.read_text())
    if set(record) != set(pins.get("inputs", {})):
        raise CampaignError(f"{rec} covers other inputs than the production pins; run setup")
    for path, (size, mtime) in record.items():
        st = os.stat(path) if Path(path).exists() else None
        if st is None or [st.st_size, st.st_mtime_ns] != [size, mtime]:
            raise CampaignError(f"input {path} changed since setup")


def setup_production(cfg):
    """Everything outside the pinned code that a production campaign reads."""
    pdir, pins = _production(cfg)
    _ensure_env(cfg, pdir, pins)
    if pins.get("qc"):
        _ensure_qc_env(cfg, pdir, pins)
    _ensure_tables(cfg, pins)
    _check_tables(cfg, pins)
    _ensure_esgvoc(cfg, pins)
    if pins.get("qc"):
        _ensure_esgvoc(cfg, pins, home=cfg["_qc_esgvoc"], want=pins["qc"]["esgvoc"], env_prefix=cfg["_qc_env"])
    _ensure_dreq(cfg, pins)
    _ensure_inputs(cfg, pins)


def verify_production(cfg):
    pdir, pins = _production(cfg)
    marker = Path(cfg["_env"]) / ENV_MARKER
    if not marker.exists() or json.loads(marker.read_text()) != _env_want(cfg, pdir, pins):
        raise CampaignError(f"{cfg['_env']} is missing or not built from the pinned lock files; run setup")
    _check_tables(cfg, pins)
    if json.loads((Path(cfg["_esgvoc"]) / "pycmor-pinned.json").read_text()) != pins["esgvoc"]:
        raise CampaignError(f"{cfg['_esgvoc']} holds other CV versions than the production pins")
    if pins.get("qc"):
        qc_marker = Path(cfg["_qc_env"]) / QC_ENV_MARKER
        if not qc_marker.exists() or json.loads(qc_marker.read_text()) != _qc_want(cfg, pdir, pins):
            raise CampaignError(f"{cfg['_qc_env']} is missing or not built from the pinned lock files; run setup")
        qc_cvs = Path(cfg["_qc_esgvoc"]) / "pycmor-pinned.json"
        if not qc_cvs.exists() or json.loads(qc_cvs.read_text()) != pins["qc"]["esgvoc"]:
            raise CampaignError(f"{cfg['_qc_esgvoc']} holds other CV versions than the production pins; run setup")
    _check_dreq(cfg, pins)
    _check_inputs(cfg, pins)


def setup(cfg, repin=False):
    code = Path(cfg["_code"])
    pin_path = Path(cfg["_pin"])
    if not code.exists():
        if pin_path.exists():
            raise CampaignError(f"{pin_path} exists but {code} is missing; restore it or remove the pin deliberately")
        _git("clone", "--quiet", "--no-checkout", cfg["code_repo"], str(code))
    else:
        _git("fetch", "--quiet", "origin", cwd=code)
    sha = _resolve(code, cfg["code_ref"])
    view = _pinned_view(cfg, sha)
    if pin_path.exists():
        old = json.loads(pin_path.read_text())
        if old != view and not repin:
            changed = sorted(k for k in set(view) | set(old) if old.get(k) != view.get(k))
            raise CampaignError(
                f"campaign is pinned and {', '.join(changed)} changed since. Years already done used the "
                "pinned values. If the change is deliberate, rerun setup with --repin."
            )
    _git("checkout", "--quiet", "--detach", sha, cwd=code)
    if not pin_path.exists() or repin:
        pin_path.write_text(json.dumps(view, indent=1) + "\n")
        stamp = datetime.datetime.now().isoformat(timespec="seconds")
        with open(Path(cfg["_dir"]) / "pin_history.log", "a") as fh:
            fh.write(f"{stamp} {os.environ.get('USER', '?')} pinned {sha} ({cfg['code_ref']})\n")
    for d in (cfg["_logs"], cfg["workroot"], cfg["output_root"]):
        Path(d).mkdir(parents=True, exist_ok=True)
    if not Path(cfg["_dir"]).is_relative_to(cfg["campaign_root"]):
        print(f"note: {cfg['_dir']} is outside campaign_root {cfg['campaign_root']}", file=sys.stderr)
    prov = Path(cfg["_dir"]) / "provenance"
    prov.mkdir(exist_ok=True)
    python = sys.executable
    if cfg["production"]:
        setup_production(cfg)
        python = str(Path(cfg["_env"]) / "bin" / "python")
    freeze = subprocess.run([python, "-m", "pip", "freeze"], capture_output=True, text=True)
    (prov / "pip_freeze.txt").write_text(freeze.stdout)
    tables = _env_values(cfg)["CMIP7_TABLES_PATH"]
    tsha = subprocess.run(["git", "rev-parse", "HEAD"], cwd=tables, capture_output=True, text=True).stdout.strip()
    (prov / "cmip7_tables.txt").write_text(f"{tables} {tsha or 'unknown'}\n")
    verify(cfg)
    return sha


def verify(cfg):
    """Raise unless code/ is exactly the pinned commit, clean, and the
    data-defining part of campaign.yaml still matches the pin."""
    code = Path(cfg["_code"])
    pin_path = Path(cfg["_pin"])
    if not pin_path.exists():
        raise CampaignError(f"{pin_path} missing; run setup first")
    pin = json.loads(pin_path.read_text())
    head = _git("rev-parse", "HEAD", cwd=code)
    if head != pin["code_commit"]:
        raise CampaignError(f"{code} is at {head[:10]} but the campaign is pinned to {pin['code_commit'][:10]}")
    dirty = _git("status", "--porcelain", "--untracked-files=no", cwd=code)
    if dirty:
        raise CampaignError(f"{code} has local changes:\n{dirty}")
    current = _pinned_view(cfg, head)
    if current != pin:
        changed = sorted(k for k in set(current) | set(pin) if pin.get(k) != current.get(k))
        raise CampaignError(f"campaign.yaml changed {', '.join(changed)} since it was pinned; rerun setup with --repin")
    if cfg["production"]:
        verify_production(cfg)
    return head


def _env_values(cfg):
    """Where the campaign's software and reference data come from."""
    if not cfg["production"]:
        return {
            "PYCMOR_CONDA_ENV": cfg["conda_env"],
            "CMIP7_TABLES_PATH": os.environ.get(
                "CMIP7_TABLES_PATH", "/work/ab0246/a270092/software/cmip7-cmor-tables/tables"
            ),
        }
    _, pins = _production(cfg)
    values = {
        "PYCMOR_PRODUCTION": cfg["production"],
        "PYCMOR_CONDA_ENV": cfg["_env"],
        "CMIP7_TABLES_PATH": str(Path(cfg["_tables"]) / "tables"),
        "ESGVOC_HOME": cfg["_esgvoc"],
        # run_hr_shard.sh refreshes the CVs to @latest unless this is set
        "PYCMOR_ESGVOC_PINNED": 1,
        "PYCMOR_DREQ_METADATA": str(_dreq_file(cfg, pins)),
    }
    if pins.get("qc"):
        # repoint_hr_year.py hands these to every rule as qc_binary / qc_esgvoc_home.
        values["PYCMOR_QC_BINARY"] = str(Path(cfg["_qc_env"]) / "bin" / "cchecker.py")
        values["PYCMOR_QC_ESGVOC_HOME"] = cfg["_qc_esgvoc"]
    return values


def env(cfg):
    pin = json.loads(Path(cfg["_pin"]).read_text())
    pythonpath = f"{cfg['_code']}/src"
    if os.environ.get("PYTHONPATH"):
        pythonpath += ":" + os.environ["PYTHONPATH"]
    values = {
        "PYCMOR_CAMPAIGN": cfg["_file"],
        "CAMPAIGN_DIR": cfg["_dir"],
        "JOB_TAG": cfg["name"],
        "PYCMOR_HOME": cfg["_code"],
        "PYTHONPATH": pythonpath,
        "PYCMOR_CODE_COMMIT": pin["code_commit"],
        "EXPERIMENT": cfg["experiment"],
        "MODEL": cfg["model"],
        "RUN_ROOT": cfg["run_root"],
        "FIRST_YEAR": cfg["first_year"],
        "LAST_YEAR": cfg["last_year"],
        "WORKROOT": cfg["workroot"],
        "OUTPUT_ROOT": cfg["output_root"],
        "LOGS_DIR": cfg["_logs"],
        "PYCMOR_DRS_VERSION": cfg["drs_version"],
        # Multi-year accumulators (pfull_mon) belong to the campaign.
        "PYCMOR_CLIMATOLOGY_STATE_DIR": str(Path(cfg["_dir"]) / "climatologies"),
        "MAIL_USER": cfg["mail"],
        "ACCOUNT": cfg["account"],
        "DRIVER_ATTEMPTS": cfg["driver_attempts"],
        "FIRST_YEAR_ATTEMPTS": cfg["first_year_attempts"],
        "MAX_CONSECUTIVE_FAILS": cfg["max_consecutive_fails"],
        "PYCMOR_CONDA_INIT": cfg["conda_init"],
        "PYCMOR_CAMPAIGN_ROOT": cfg["campaign_root"],
        # Knobs of submit_hr_year_shards.sh that change what a year contains.
        # Set here so a value left in the shell that starts the campaign
        # cannot reach its jobs through --export=ALL. The driver sets TIER
        # itself when it resubmits a tier.
        "WITH_GR": "yes" if cfg["with_gr"] else "no",
        "OVERLAP": "yes" if cfg["overlap"] else "no",
        "TIER": "",
        "RULES": ",".join(cfg["rules"] or []),
        **_env_values(cfg),
    }
    return "\n".join(f"export {k}={shlex.quote(str(v))}" for k, v in values.items())


def _scalar(value):
    # JSON scalars and flow sequences are valid YAML and keep strings quoted.
    return json.dumps(value)


def _patch_inherit(text, overrides):
    lines = text.splitlines(keepends=True)
    try:
        start = next(i for i, ln in enumerate(lines) if re.match(r"^inherit:\s*(#.*)?$", ln))
    except StopIteration:
        raise CampaignError("no top-level inherit: block")
    end = next((i for i in range(start + 1, len(lines)) if re.match(r"^[A-Za-z_]", lines[i])), len(lines))
    indent = next(
        (
            re.match(r"^(\s+)[A-Za-z_]", lines[i]).group(1)
            for i in range(start + 1, end)
            if re.match(r"^\s+[A-Za-z_]", lines[i])
        ),
        "  ",
    )
    missing = []
    for key, value in overrides.items():
        pat = re.compile(rf"^{re.escape(indent)}{re.escape(key)}:(\s.*)?$")
        hit = next((i for i in range(start + 1, end) if pat.match(lines[i].rstrip("\n"))), None)
        new = f"{indent}{key}: {_scalar(value)}\n"
        if hit is None:
            missing.append(new)
        else:
            lines[hit] = new
    lines[start + 1 : start + 1] = missing
    return "".join(lines)


def _rebind_dreq(text, name, version, path):
    """Point CMIP7_DReq_metadata at the campaign's checked copy. The tier yaml
    must already name the pinned version, so a yaml and its production cannot
    disagree about which Data Request the output follows."""
    pat = re.compile(r"^(\s*CMIP7_DReq_metadata:\s*)(\S+)\s*$", re.M)
    values = [m.group(2).strip("\"'") for m in pat.finditer(text)]
    wrong = [v for v in values if f"/{version}/" not in v]
    if wrong:
        raise CampaignError(f"{name}: CMIP7_DReq_metadata {wrong[0]} is not Data Request {version}")
    return pat.sub(lambda m: f"{m.group(1)}{_scalar(path)}", text)


def apply(cfg, yamls_dir):
    """Bind every generated tier yaml in ``yamls_dir`` to this campaign: point
    in-repo paths at the pinned code and add the campaign's extra inherit
    values. The experiment metadata itself was written by repoint_hr_year.py
    from the campaign's profile; this checks that it arrived.
    The result is checked structurally, so a value that did not land, or an
    edit that disturbed anything else, stops the run."""
    overrides = cfg["inherit"]
    code = cfg["_code"]
    # Profile values are yaml text as repoint writes them; compare parsed.
    profile = {k: yaml.safe_load(str(v)) for k, v in experiment_profiles(cfg["model"])[cfg["experiment"]].items()}
    profile.setdefault("experiment_id", cfg["experiment"])
    files = sorted(Path(yamls_dir).glob("*.yaml"))
    if not files:
        raise CampaignError(f"no yamls in {yamls_dir}")
    dreq = None
    if cfg["production"]:
        _, pins = _production(cfg)
        dreq = (pins["dreq"]["version"], str(_dreq_file(cfg, pins)))
    for f in files:
        original = f.read_text()
        rebound = original.replace(TEMPLATE_REPO + "/", code + "/")
        if dreq:
            rebound = _rebind_dreq(rebound, f.name, *dreq)
        patched = _patch_inherit(rebound, overrides)
        expected = yaml.safe_load(rebound)
        expected.setdefault("inherit", {})
        expected["inherit"].update(copy.deepcopy(overrides))
        try:
            got = yaml.safe_load(patched)
        except yaml.YAMLError as exc:
            got = exc
        if got != expected:
            raise CampaignError(f"{f.name}: patching inherit changed more than the campaign values")
        if TEMPLATE_REPO + "/" in patched:
            raise CampaignError(f"{f.name}: still refers to {TEMPLATE_REPO}")
        for key, value in profile.items():
            have = got["inherit"].get(key)
            if have != value:
                raise CampaignError(
                    f"{f.name}: inherit {key}={have!r}, but the {cfg['experiment']!r} profile says {value!r}. "
                    "Was EXPERIMENT passed to repoint_hr_year.py (and MODEL, for LR)?"
                )
        for rule in got.get("rules") or []:
            if rule.get("experiment_id", cfg["experiment"]) != cfg["experiment"]:
                raise CampaignError(f"{f.name}: rule {rule.get('name')!r} sets experiment_id={rule['experiment_id']!r}")
            for key, value in overrides.items():
                if key in rule and rule[key] != value:
                    raise CampaignError(
                        f"{f.name}: rule {rule.get('name')!r} sets {key}={rule[key]!r} itself, "
                        f"so the campaign value {value!r} would not reach it"
                    )
        f.write_text(patched)
    return len(files)


def _job_name_pattern(name):
    # The chain is pycmor-<name>-y<YEAR> (run_year_chain.sbatch), the shard
    # arrays pycmor-<model>-<name>-<tier>-y<YEAR>-sh (submit_hr_year_shards.sh).
    # Tiers have no "-", so campaign "x" never matches the shards of "x-2".
    tag = re.escape(name)
    return re.compile(rf"^pycmor-({tag}-y\d+|[a-z0-9]+-{tag}-[a-z0-9_]+-y\d+-sh)$")


def queued(cfg):
    """The campaign's jobs still in the queue, as sorted (job id, name) pairs:
    its chain job and its shard arrays, an array counted once."""
    res = subprocess.run(
        # %F is the array's base id, which scancel takes for the whole array.
        ["squeue", "-h", "-u", os.environ["USER"], "-o", "%F %j"],
        capture_output=True,
        text=True,
        check=True,
    )
    pat = _job_name_pattern(cfg["name"])
    jobs = set()
    for line in res.stdout.splitlines():
        jid, _, jobname = line.strip().partition(" ")
        if pat.match(jobname):
            jobs.add((jid, jobname))
    return sorted(jobs)


def stop(cfg):
    """Cancel the campaign's chain and its shards. A plain scancel of the chain
    job cannot do this: SLURM kills the job at once and the driver in it never
    gets a signal, so its shard arrays kept running and a restart ran them a
    second time (cli126)."""
    jobs = queued(cfg)
    if jobs:
        subprocess.run(["scancel", *[jid for jid, _ in jobs]], check=True)
    return jobs


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("setup")
    p.add_argument("campaign")
    p.add_argument("--repin", action="store_true", help="accept a changed code_ref or campaign values")
    for name in ("env", "verify", "queued", "stop"):
        sub.add_parser(name).add_argument("campaign")
    p = sub.add_parser("apply")
    p.add_argument("campaign")
    p.add_argument("yamls_dir")
    args = ap.parse_args(argv)
    try:
        cfg = load(args.campaign)
        if args.cmd == "setup":
            sha = setup(cfg, repin=args.repin)
            print(f"campaign {cfg['name']}: code pinned at {sha[:10]} in {cfg['_code']}")
        elif args.cmd == "env":
            print(env(cfg))
        elif args.cmd == "verify":
            print(f"campaign {cfg['name']}: code {verify(cfg)[:10]} matches the pin")
        elif args.cmd == "apply":
            print(f"campaign {cfg['name']}: bound {apply(cfg, args.yamls_dir)} tier yaml(s)")
        elif args.cmd == "queued":
            for jid, jobname in queued(cfg):
                print(jid, jobname)
        elif args.cmd == "stop":
            jobs = stop(cfg)
            for jid, jobname in jobs:
                print(f"cancelled {jid} {jobname}")
            if not jobs:
                print(f"campaign {cfg['name']}: nothing in the queue")
    except CampaignError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
