"""The files a leg staged in its run directory, also after that directory is gone.

The workflow reads a few files that each leg staged in ``run_<leg>/work``
(grids, land/lake cover, namelists, XIOS weights). Run directories are 70 GB
each and get cleaned up or are not transferred: esm-hist on Levante has 13 of
its 35. esm-tools keeps what is needed at experiment level as well, so a file
is looked up in this order:

1. ``run_<leg>/work/<name>``, while the run directory exists.
2. The leg's own archived copy (``PER_LEG``), e.g.
   ``config/fesom/namelist.config_<leg>``.
3. For a file that does not change during an experiment (``STATIC``), any
   copy of this experiment, provided all copies found agree: byte for byte,
   or for files whose bytes legitimately differ, in what the workflow reads
   from them (the XIOS weights' arrays, the fort.4 settings). One copy that
   disagrees stops the planning, except for a file that also has per-leg
   copies (fort.4): there the dated copies of the legs right before and right
   after stand in if those two agree. esm-hist switches the GHG scenario in
   its last leg, so its copies no longer all agree.

Nothing is taken from another experiment and nothing is guessed: without a
copy the run directory path is returned, so the caller reports the missing
input as it always did.
"""
import fcntl
import glob
import hashlib
import json
import os
from pathlib import Path
import re

# What the leg staged -> its archived copy, relative to the experiment.
PER_LEG = {
    'namelist.config': ['config/fesom/namelist.config_{leg}'],
    'ICMGGawi3INIT': ['input/oifs/ICMGGawi3INIT_{leg}'],
    'fort.4': ['config/oifs/fort.4_{leg}'],
    # The FESOM restart the leg started from is written at the end of the one before.
    'fesom.{year}-01-01.ice.restart': ['restart/fesom/fesom.{year}-01-01.ice.restart'],
}
# Files that stay the same during an experiment -> experiment-level copies
# besides those in the run directories (glob patterns).
STATIC = {
    'grids.nc': ['restart/oasis3mct/grids.nc'],
    'areas.nc': ['restart/oasis3mct/areas.nc'],
    'ece_gridlist_TCO95.txt': [],
    'ifsdata': ['input/oifs/ifsdata'],
    'xios_interpolation_weights_fesom_nod2_nodes_reg.nc': [],
    'namelist.recom': ['config/fesom/namelist.recom'],
    'file_def_fesom.xml': ['config/xios/file_def_fesom.xml'],
    'file_def.xml': ['config/xios/file_def.xml'],
    'fort.4': ['config/oifs/fort.4_*', 'config/oifs/fort.4'],
}
RUN = re.compile(r'run_\d{8}-\d{8}')
CACHE_ENV = 'PYCMOR_LR_LEG_FILE_DIGESTS'


def configure(cache_path):
    """Keep content digests in ``cache_path`` (keyed by path, size, mtime), so a
    copy is read once per results root, not once per leg. An environment
    variable, as the rule modules import this module apart from the planner."""
    os.environ[CACHE_ENV] = str(cache_path)


def _md5_file(path):
    h = hashlib.md5(usedforsecurity=False)
    with open(path, 'rb') as stream:
        for chunk in iter(lambda: stream.read(16 * 1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()


def _content(path):
    """What the workflow reads from ``path``, as a digest."""
    path = Path(path)
    if path.is_dir():
        return hashlib.md5('\n'.join(f'{p.relative_to(path)} {_content(p)}' for p in sorted(path.rglob('*'))
                                     if p.is_file()).encode(), usedforsecurity=False).hexdigest()
    name = path.name
    if name.startswith('xios_interpolation_weights'):
        import netCDF4
        import numpy as np
        h = hashlib.md5(usedforsecurity=False)
        with netCDF4.Dataset(path) as ds:
            for key in sorted(ds.variables):
                values = np.ascontiguousarray(np.ma.filled(ds[key][:]))
                h.update(f'{key}{values.shape}{values.dtype}'.encode())
                h.update(values.tobytes())
        return h.hexdigest()
    if name == 'fort.4' or name.startswith('fort.4_'):
        import oifs_namelist
        return json.dumps(oifs_namelist.identity(path), sort_keys=True)
    return _md5_file(path)


def _digest(path):
    stat = Path(path).stat()
    key = f'{Path(path).resolve()}|{stat.st_size}|{stat.st_mtime_ns}'
    store = Path(os.environ[CACHE_ENV]) if os.environ.get(CACHE_ENV) else None
    if store is not None and not Path(path).is_dir():
        if store.is_file():
            known = json.loads(store.read_text() or '{}')
            if key in known:
                return known[key]
    value = _content(path)
    if store is not None and not Path(path).is_dir():
        store.parent.mkdir(parents=True, exist_ok=True)
        with open(store.with_suffix('.lock'), 'w') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            known = json.loads(store.read_text() or '{}') if store.is_file() else {}
            known[key] = value
            temporary = store.with_name(store.name + f'.{os.getpid()}.tmp')
            temporary.write_text(json.dumps(known, sort_keys=True))
            temporary.replace(store)
    return value


def static_copies(experiment, name):
    """Every copy of a STATIC file in this experiment: run directories, then archive."""
    experiment = Path(experiment)
    copies = [run / 'work' / name for run in sorted(experiment.glob('run_*'))
              if RUN.fullmatch(run.name) and (run / 'work' / name).exists()]
    for pattern in STATIC[name]:
        copies += [Path(p) for p in sorted(glob.glob(str(experiment / pattern)))]
    return copies


PERIOD = re.compile(r'(\d{8})-(\d{8})')


def _bracketing(copies, period):
    """The dated copies of the legs right before and right after ``period``, or
    None if either is missing. A setting that changes during an experiment (the
    GHG scenario of the last esm-hist leg) changes at a leg boundary, so a leg
    whose neighbours agree had their setting too."""
    start, end = PERIOD.fullmatch(period).groups()
    dated = []
    for path in copies:
        found = PERIOD.findall(str(path))
        if found:
            dated.append((found[-1], path))
    before = [(p, path) for p, path in dated if p[1] < start]
    after = [(p, path) for p, path in dated if p[0] > end]
    if not before or not after:
        return None
    return [max(before, key=lambda item: item[0])[1], min(after, key=lambda item: item[0])[1]]


def leg_file(experiment, period, name, year=None):
    """Path of ``name`` as leg ``period`` of ``experiment`` staged it (see module doc)."""
    experiment = Path(experiment)
    staged = name.format(year=year) if '{year}' in name else name
    work = experiment / f'run_{period}' / 'work' / staged
    if work.exists():
        return work
    for pattern in PER_LEG.get(name, []):
        archived = experiment / pattern.format(leg=period, year=year)
        if archived.exists():
            return archived
    if name in STATIC:
        copies = static_copies(experiment, name)
        if copies:
            digests = {str(p): _digest(p) for p in copies}
            if len(set(digests.values())) != 1 and name in PER_LEG:
                neighbours = _bracketing(copies, period)
                if neighbours and len({digests[str(p)] for p in neighbours}) == 1:
                    return neighbours[0]
            if len(set(digests.values())) != 1:
                raise ValueError(f'MISSING_LEG_INPUT: {name} for {period}: the experiment copies differ, '
                                 f'so none stands in for the leg: {digests}')
            return copies[0]
    return work
