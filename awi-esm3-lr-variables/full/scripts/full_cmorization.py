#!/usr/bin/env python3
"""Full-catalog LR/CORE3 conversion: completed leg -> all supported recipes.

Includes the complete cmip7xml catalog, raw-output fallbacks and audited
REcoM/tracer rules. Missing rules/data are recorded, never declared success.
No model output, restart, runscript or upstream pycmor source is modified.
"""
from __future__ import annotations

import argparse
import ast
from collections import Counter, defaultdict
import contextlib
import copy
import csv
from datetime import datetime, timezone
import fcntl
import fnmatch
from functools import lru_cache
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import traceback

for _thread_setting in ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS',
                        'NUMBA_NUM_THREADS', 'NUMEXPR_NUM_THREADS'):
    os.environ[_thread_setting] = '1'

import netCDF4
import numpy as np
import yaml

ROOT = Path(__file__).resolve().parent.parent
REPO = ROOT.parents[1]
RULES = ROOT / 'rules'
PERIOD = re.compile(r'\d{8}-\d{8}')
MEMORY = re.compile(r'\d+[KMGT]?')
SERIAL = dict(enable_output_subdirs=True, warn_on_no_rule=True, parallel=False,
              pipeline_workflow_orchestrator='native', enable_dask=False)


def module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    result = importlib.util.module_from_spec(spec)
    sys.modules[name] = result
    spec.loader.exec_module(result)
    return result


@lru_cache(maxsize=16)
def support_module(name):
    """Load helpers from the checkout, or the campaign's exact frozen copy."""
    paths = (ROOT/'scripts'/f'{name}.py',
             Path(__file__).parent/'full_workflow/scripts'/f'{name}.py',
             Path(__file__).parent.parent/'reproduce/full_workflow/scripts'/f'{name}.py')
    for path in paths:
        if path.is_file():
            return module(path, f'full_support_{name}')
    raise ValueError(f'Missing full-workflow support module: {name}')


def read(path):
    return json.loads(Path(path).read_text())


def load_config(path):
    """Resolve site settings outside the source checkout; never borrow a user's paths."""
    if path is None:
        raise ValueError('Pass --config FILE or set PYCMOR_LR_CONFIG; see config/example.json')
    path = Path(path).expanduser().resolve(strict=True)
    config = read(path)
    defaults = dict(repo=str(REPO), python=sys.executable, commit=None,
        allow_dirty=False, vector_frame='auto', known_rotated_fesom_sha256=[],
        walltime='12:00:00', memory='48G', shards=24, concurrency=2,
        # Planner, validation gate and report: planning a decade peaks near 6 GB
        # (esm-hist 1850-1859, 2026-12-14). On a shared partition the memory
        # request sets the cores held, and every core counts against the
        # per-user cap that the conversion workers need.
        planner_memory='12G', planner_cpus=4,
        product_timeout_seconds=7200, validation_timeout_seconds=1800,
        metadata_overrides={}, publication_ready=False, leg='latest',
        batch_products=1, batch_target_seconds=300, batch_cost_history=[],
        aicc_vertical_config=str(ROOT/'config/aicc_vertical_config.json'))
    for key, value in defaults.items():
        config.setdefault(key, value)
    required = {'metadata', 'cv_dir', 'mesh_dir', 'ghg_dir', 'results', 'esgvoc_home', 'drs_version', 'grib_get_data'}
    if missing := required - config.keys():
        raise ValueError(f'Missing configuration settings: {sorted(missing)}')
    # The native OpenIFS land (lsm, lake cover) is only in the initial GRIB. Without
    # ecCodes every masked land product would be planned BLOCKED, not converted.
    if not shutil.which(os.path.expandvars(str(config['grib_get_data']))):
        raise ValueError(f"grib_get_data is not an executable ecCodes program: {config['grib_get_data']}")
    # One ESGF dataset version holds every leg of an experiment. Without a pin
    # each leg went into the vYYYYMMDD of the day it ran, and on publication
    # every decade would have replaced the one before.
    if not isinstance(config['drs_version'], str) or not re.fullmatch(r'v\d{8}', config['drs_version']):
        raise ValueError('drs_version must look like vYYYYMMDD and stay the same for every leg of the experiment')
    for key in ('repo', 'python', *sorted(required - {'drs_version', 'grib_get_data'}), 'experiment',
                'model_level_table', 'basin_mask_file', 'hr_reference_manifest',
                'cmip7_tables_path', 'aicc_grid_config', 'aicc_vertical_config', 'source_audit_report',
                'data_request_file', 'field_capacity_context', 'data_root', 'qc_esgvoc_home',
                'zostoga_reference_path'):
        if config.get(key):
            value = Path(os.path.expandvars(config[key])).expanduser()
            # Resolving a venv's python symlink would bypass that environment.
            config[key] = (os.path.abspath(path.parent / value) if key == 'python'
                           else str((path.parent / value).resolve()))
    if Path(config['repo']) != REPO:
        raise ValueError('repo must identify the checkout containing this launcher')
    # The checkers may read newer CV databases than the conversion: pycmor takes
    # global attributes from esgvoc_home, so that one stays pinned.
    if config.get('qc_esgvoc_home') and not (Path(config['qc_esgvoc_home'])/'dbs').is_dir():
        raise ValueError(f"qc_esgvoc_home has no esgvoc dbs/ folder: {config['qc_esgvoc_home']}")
    config['archived_contexts'] = {leg: str((path.parent / Path(os.path.expandvars(value)).expanduser()).resolve())
                                   for leg, value in config.get('archived_contexts', {}).items()}
    if config.get('geothermal_context'):
        evidence = Path(os.path.expandvars(config['geothermal_context']['evidence_file'])).expanduser()
        config['geothermal_context']['evidence_file'] = str((path.parent / evidence).resolve())
    output = Path(config['results'])
    if output == REPO or REPO in output.parents or output in REPO.parents:
        raise ValueError('results must be outside the source repository and not its ancestor')
    if config['vector_frame'] not in ('auto', 'rotated', 'geographic'):
        raise ValueError('vector_frame must be auto, rotated or geographic')
    for key in ('memory', 'planner_memory'):
        if not isinstance(config[key], str) or not MEMORY.fullmatch(config[key]):
            raise ValueError(f'{key} must be a Slurm memory size such as 12G')
    lanes = config.setdefault('worker_lanes', 1)
    if not isinstance(lanes, int) or isinstance(lanes, bool) or lanes < 1:
        raise ValueError('worker_lanes must be a whole number of products at once, 1 or more')
    accounts = config.setdefault('accounts', [])
    if not isinstance(accounts, list) or not all(isinstance(a, str) and a for a in accounts):
        raise ValueError('accounts must be a list of Slurm account names')
    product_memory = config.setdefault('product_memory', {})
    if (not isinstance(product_memory, dict) or not all(
            isinstance(k, str) and k and isinstance(v, str) and MEMORY.fullmatch(v) for k, v in product_memory.items())):
        raise ValueError('product_memory must map compound-name patterns to Slurm memory sizes such as 32G')
    for key in ('shards', 'concurrency', 'product_timeout_seconds', 'validation_timeout_seconds',
                'batch_products', 'batch_target_seconds', 'planner_cpus'):
        if not isinstance(config[key], int) or isinstance(config[key], bool) or config[key] < 1:
            raise ValueError(f'{key} must be a positive integer')
    workers = config.get('prefetch_workers', 16)
    if not isinstance(workers, int) or isinstance(workers, bool) or workers < 1:
        raise ValueError('prefetch_workers must be a positive integer')
    if not isinstance(config.get('input_header_cache', ''), str):
        raise ValueError('input_header_cache must be a directory path')
    if not isinstance(config['batch_cost_history'], list):
        raise ValueError('batch_cost_history must be a list of earlier campaign directories')
    # Earlier campaigns only inform the packing of products into array tasks.
    config['batch_cost_history'] = [str((path.parent / Path(os.path.expandvars(p)).expanduser()).resolve())
                                    for p in config['batch_cost_history']]
    for flag in ('explicit_south30', 'use_checkout_code', 'qc_batch'):
        if flag in config and not isinstance(config[flag], bool):
            raise ValueError(f'{flag} must be a JSON boolean')
    if not isinstance(config['allow_dirty'], bool):
        raise ValueError('allow_dirty must be a JSON boolean')
    if 'aicc' in config.get('qc_tests', []):
        tables = Path(config.get('cmip7_tables_path', ''))
        if not tables.is_dir() or not list(tables.glob('CMIP7_*.json')):
            raise ValueError('AICC requires a pinned cmip7_tables_path with CMIP7_*.json')
        if not Path(config.get('aicc_grid_config', '')).is_file():
            raise ValueError('AICC requires aicc_grid_config')
        if not Path(config.get('aicc_vertical_config', '')).is_file():
            raise ValueError('AICC requires aicc_vertical_config')
    window = config.get('decadal_window')
    if window not in (None, 'aligned') and (not isinstance(window, list) or len(window) != 2
            or any(type(y) is not int for y in window) or window[1]-window[0] != 9):
        raise ValueError('decadal_window must be null, "aligned" or [first_year, last_year] covering exactly ten years')
    if config.get('first_published_year') is not None and type(config['first_published_year']) is not int:
        raise ValueError('first_published_year must be null or an integer year')
    if config.get('publish') is not None:
        config['publish'] = support_module('publish_span').check_config(config['publish'], path.parent)
        for key in ('results', 'data_root'):
            if config.get(key) and Path(config['publish']['root']) in (Path(config[key]), *Path(config[key]).parents[:1]):
                raise ValueError(f'{key} must be a folder of its own, not publish.root')
    if config.get('mail') is not None and (not isinstance(config['mail'], str) or '@' not in config['mail']):
        raise ValueError('mail must be null or an address for failed report jobs')
    return config


def code_manifest(repo):
    """Hash reusable source, including new uncommitted files, not generated data."""
    repo = Path(repo)
    files = []
    suffixes = {'.py', '.yaml', '.yml', '.json', '.sh', '.csv', '.txt', '.rst', '.lock'}
    for directory in ('src/pycmor', 'examples', 'awi-esm3-lr-variables', 'awi-esm3-veg-hr-variables'):
        for path in (repo / directory).rglob('*'):
            if path.is_file() and '__pycache__' not in path.parts and (path.suffix in suffixes or path.name in ('cmorize', 'run-tests')):
                files.append(path)
    files.append(repo / 'pyproject.toml')
    return {str(p.relative_to(repo)): digest(p) for p in sorted(set(files))}


def verify_campaign(campaign):
    """Allow reviewed development snapshots, but never mix revisions within one run."""
    signature = read(Path(campaign) / 'plan.json')['signature']
    config = signature['config']
    head = subprocess.check_output(['git', '-C', config['repo'], 'rev-parse', 'HEAD'], text=True).strip()
    if head != config['commit'] or code_manifest(config['repo']) != signature['source_files']:
        raise ValueError('Pinned pycmor/workflow changed since planning; use a new output root after review')
    for path, expected in signature['metadata_files'].items():
        if digest(path) != expected:
            raise ValueError(f'Pinned metadata changed: {path}')
    for relative, expected in signature.get('snapshot_files', {}).items():
        if digest(Path(campaign) / relative) != expected:
            raise ValueError(f'Frozen reproduction code changed: {relative}')
    return config


def write(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f'.{os.getpid()}.tmp')
    temporary.write_text(json.dumps(value, indent=2, default=str) + '\n')
    temporary.replace(path)


def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for data in iter(lambda: stream.read(4*1024*1024), b''):
            h.update(data)
    return h.hexdigest()


def stamp():
    return datetime.now(timezone.utc).isoformat()


def file_state(paths):
    return {str(p): [Path(p).stat().st_size, Path(p).stat().st_mtime_ns]
            for p in sorted(set(map(str, paths)))}


class LegInputs:
    """Keep the staged model inputs a campaign actually needs after run-directory cleanup."""

    def __init__(self, campaign, leg):
        self.leg = leg
        self.directory = campaign / 'reproduce/model_inputs'
        self.files = {}

    def pin(self, source, relative):
        target = self.directory / relative
        if relative not in self.files:
            target.parent.mkdir(parents=True, exist_ok=True)
            temporary = target.with_name(target.name + '.tmp')
            try:
                before = file_state([source])
                shutil.copy2(source, temporary)
                if file_state([source]) != before:
                    raise ValueError(f'Staged model input changed while being copied: {source}')
                checksum = digest(temporary)
                temporary.replace(target)
            finally:
                temporary.unlink(missing_ok=True)
            self.files[relative] = dict(source=str(source), state=before[str(source)], sha256=checksum)
        return target

    def bind_task(self, doc, inputs):
        bound = []
        directories = {}
        for name in inputs:
            path = Path(name)
            if not path.is_relative_to(self.leg.parent):
                bound.append(name)
                continue
            parts = path.relative_to(self.leg.parent).parts
            if len(parts) >= 2 and parts[0] in ('config', 'input', 'restart') and path.is_file():
                # A leg file from the experiment archive (leg_files): its staged
                # copy is gone, the archive copy can be replaced by a later leg.
                pinned = self.pin(path, str(Path('experiment', *parts)))
                bound.append(str(pinned))
                directories[str(path)] = str(pinned)
                continue
            if len(parts) < 2 or not re.fullmatch(r'run_\d{8}-\d{8}', parts[0]):
                bound.append(name)
                continue
            # A decadal window can depend on evidence from more than one leg.
            prefix = Path() if parts[0] == self.leg.name else Path(parts[0])
            bound.append(str(self.pin(path, str(prefix.joinpath(*parts[1:])))))
            directories[str(self.leg.parent/parts[0]) + '/'] = str(self.directory/prefix) + '/'
        if directories:
            # Some steps use a directory and pattern to read the pinned files.
            doc = remap_strings(doc, directories.items())
        return doc, bound


def span_period(requested):
    """``YYYY-YYYY`` or ``YYYY0101-YYYY1231``: the whole calendar years to convert, as a period."""
    if match := re.fullmatch(r'(\d{4})-(\d{4})', requested):
        requested = f'{match[1]}0101-{match[2]}1231'
    if not PERIOD.fullmatch(requested):
        raise ValueError('--years must be YYYY-YYYY or YYYYMMDD-YYYYMMDD')
    if requested[4:8] != '0101' or requested[13:] != '1231':
        raise ValueError('Only complete calendar years are supported')
    if int(requested[9:13]) < int(requested[:4]):
        raise ValueError(f'{requested}: the last year comes before the first')
    return requested


def leg_years(leg):
    return range(int(leg[:4]), int(leg[9:13]) + 1)


def span_legs(experiment, period, complete=True):
    """The model legs that hold the years of ``period``, in order.

    The span need not start or end with a leg: every product is written per
    year, and each year is read from the leg that computed it. The legs must
    follow one another without a gap or an overlap across the span
    (``complete`` False: whatever legs exist, for the header prefetch).
    """
    selector = module(ROOT/'scripts/select_latest_completed.py', 'full_selector')
    years = leg_years(period)
    legs = sorted(leg for leg in selector.leg_periods(experiment)
                  if leg_years(leg).start <= years[-1] and leg_years(leg)[-1] >= years[0])
    if not complete:
        return legs
    for leg in legs:
        if leg[4:8] != '0101' or leg[13:] != '1231':
            raise ValueError(f'{leg}: only complete calendar-year legs are supported')
    covered = [y for leg in legs for y in leg_years(leg)]
    if len(covered) != len(set(covered)):
        raise ValueError(f'Overlapping legs in {period}: {legs}')
    if missing := sorted(set(years) - set(covered)):
        raise ValueError(f'No leg holds years {missing[0]}-{missing[-1]} of {period}; legs found: {legs}')
    return legs


def leg_of(legs, year):
    return next(leg for leg in legs if year in leg_years(leg))


def verify_leg(selector, experiment, leg):
    """The leg's compute job and its LPJ-GUESS merge both finished."""
    log = selector.last_attempt(experiment, leg, 'compute')
    if log is None or not selector.successful(state := selector.job_status(log)):
        raise ValueError(f'{leg}: latest compute attempt is not verified successful')
    date = f'{leg[:4]}-{leg[4:6]}-{leg[6:8]}'
    progress = '\n'.join(p.read_text(errors='replace') for p in selector.progress_logs(experiment/'log'))
    if not re.search(r'\|\s*observe_compute\s+\d+\s+'+date+r'T\S+\s+\d+\s+-\s+done\s*$', progress, re.M):
        raise ValueError(f'{leg}: no completed compute observer')
    return state, verify_merge(selector, experiment, leg)


def verify_merge(selector, experiment, leg):
    if leg[4:8] != '0101' or leg[13:] != '1231':
        raise ValueError('Only complete calendar-year legs are supported')
    log = selector.last_attempt(experiment, leg, 'Combine_LPJG')
    if log is None or not selector.successful(merge := selector.job_status(log)):
        raise ValueError(f'{leg}: LPJG merge has not completed; wait, do not use an older leg')
    if 'Successfully converted LPJ-GUESS output to nc' not in selector.tail(log):
        raise ValueError(f'{leg}: LPJG merge completion marker missing')
    return merge


def select_leg(experiment, requested):
    """Freeze the years to convert: the latest completed leg, or any span of whole years.

    A span is checked leg by leg; every leg it touches must have finished its
    compute job and its LPJ-GUESS merge.
    """
    selector = module(ROOT/'scripts/select_latest_completed.py', 'full_selector')
    if requested == 'latest':
        result = selector.discover_latest(experiment)
        result['legs'] = [result['period']]
        result['merge'] = verify_merge(selector, experiment, result['period'])
    else:
        period = span_period(requested)
        legs = span_legs(experiment, period)
        checked = {leg: verify_leg(selector, experiment, leg) for leg in legs}
        result = dict(period=period, legs=legs,
                      compute={leg: state for leg, (state, _) in checked.items()},
                      merge={leg: merge for leg, (_, merge) in checked.items()})
    result['selected_at_utc'] = stamp()
    return result


def identify(experiment, period, config):
    """Reject a different grid, not just a similar experiment directory name."""
    staged = support_module('leg_files')
    archived = support_module('archived_context').load_context(experiment, period, config)
    gridlist = staged.leg_file(experiment, period, 'ece_gridlist_TCO95.txt')
    if not gridlist.is_file() and archived is None:
        raise ValueError(f'Missing staged TCO95 gridlist: {gridlist}; no guessed grid')
    if archived is None:
        with netCDF4.Dataset(staged.leg_file(experiment, period, 'grids.nc')) as ds:
            if 'TCO95-land.lon' not in ds.variables:
                raise ValueError('This command supports TCO95-land / CORE3, not HR or another mask')
    namelist = staged.leg_file(experiment, period, 'fort.4')  # identity says unknown if absent
    if support_module('run_kind').atmosphere_only(experiment, config):
        # No FESOM: no mesh, vectors or ocean temperature to verify. The build is
        # identified by its OpenIFS library, as the scientific profile names it.
        library = experiment/'bin/oifs/lib/oifs/libarpifs.SP.so'
        if archived is not None:
            raise ValueError('archived_contexts are not supported for atmosphere-only runs')
        return dict(grid='TCO95-land / prescribed SST and sea ice (amip)', vector_frame='not_applicable',
                    fesom_sha256=None, oifs_sha256=digest(library) if library.is_file() else None,
                    ocean_temperature=None, atmosphere_only=True,
                    **support_module('oifs_namelist').identity(namelist))
    frame = config['vector_frame']
    binary = experiment/'bin/fesom/lib/fesom/libfesom.so'
    sha = digest(binary) if binary.is_file() else None
    if archived is not None:
        sha = archived['identity']['fesom_sha256']
    if frame == 'auto':
        frame = 'rotated' if sha in config['known_rotated_fesom_sha256'] else 'unknown'
    if frame not in ('rotated', 'geographic', 'unknown'):
        raise ValueError('vector_frame must be auto, rotated or geographic')
    # CORE3 dimensions are checked against actual archived output.
    year = period[:4]
    files = list((experiment/'outdata/fesom').glob(f'temp.fesom.{year}.nc'))
    if not files:
        raise ValueError('No FESOM temp file to verify CORE3 grid')
    temperature = 'unknown'
    with netCDF4.Dataset(files[0]) as ds:
        if 220509 not in ds['temp'].shape:
            raise ValueError('FESOM data is not on the audited 220509-node CORE3 mesh')
        description = ' '.join(str(getattr(ds['temp'], k, '')).lower()
                               for k in ('long_name', 'standard_name'))
        if 'potential temperature' in description or 'sea_water_potential_temperature' in description:
            temperature = 'potential'
        elif 'conservative temperature' in description or 'sea_water_conservative_temperature' in description:
            temperature = 'conservative'
    return dict(grid='TCO95-land / CORE3', vector_frame=frame, fesom_sha256=sha,
                ocean_temperature=temperature, **support_module('oifs_namelist').identity(namelist))


# Read once for the whole span (grids, the LPJ-GUESS cell set, REcoM settings),
# so every leg of the span must have staged the same content.
SPAN_INVARIANT_FILES = ('ece_gridlist_TCO95.txt', 'grids.nc', 'areas.nc', 'namelist.recom')


def identify_span(experiment, legs, config):
    """One run identity for every leg of a span; legs that ran differently stop the planning."""
    if len(legs) > 1:
        archived = [leg for leg in legs
                    if support_module('archived_context').load_context(experiment, leg, config) is not None]
        if archived:
            raise ValueError(f'Archived leg contexts are only supported one leg at a time: {archived}')
    identities = {leg: identify(experiment, leg, config) for leg in legs}
    first = identities[legs[0]]
    for leg, identity in identities.items():
        if identity != first:
            differ = sorted(k for k in first.keys() | identity.keys() if first.get(k) != identity.get(k))
            raise ValueError(f'SPAN_IDENTITY: {leg} ran differently from {legs[0]} in {differ}; '
                             'convert them as separate spans')
    if len(legs) > 1:
        staged = support_module('leg_files')
        for name in SPAN_INVARIANT_FILES:
            digests = {}
            for leg in legs:
                path = staged.leg_file(experiment, leg, name)
                if path.exists():
                    digests[leg] = staged._digest(path)
            if len(set(digests.values())) > 1:
                raise ValueError(f'SPAN_IDENTITY: the legs staged different {name}: {digests}; '
                                 'convert them as separate spans')
    return first


# libyaml writes the 7672 recipes of a decade about ten times faster than the
# pure-Python emitter; both produce YAML that loads to the same document.
YAML_DUMPER = getattr(yaml, 'CSafeDumper', yaml.SafeDumper)


def strings(value):
    """Every string in a nested recipe, keys included."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for k, v in value.items():
            yield from strings(k)
            yield from strings(v)
    elif isinstance(value, (list, tuple)):
        for v in value:
            yield from strings(v)


def remap_strings(value, replacements):
    if isinstance(value, dict):
        return {k: remap_strings(v, replacements) for k, v in value.items()}
    if isinstance(value, list):
        return [remap_strings(v, replacements) for v in value]
    if isinstance(value, str):
        for a, b in replacements:
            value = value.replace(a, b)
    return value


@lru_cache(maxsize=128)
def directory_files(base):
    return tuple(Path(base).iterdir())


_DIRECTORY_NAMES = {}


def directory_names(base):
    """(name, path) of directory_files(base), computed once per listing.

    Path.name is slow, and the model output directories hold tens of
    thousands of files. Follows directory_files: a new listing gets new names.
    """
    files = directory_files(base)
    cached = _DIRECTORY_NAMES.get(base)
    if cached is None or cached[0] is not files:
        cached = _DIRECTORY_NAMES[base] = (files, tuple((p.name, p) for p in files))
    return cached[1]


@lru_cache(maxsize=8192)
def matching(base, pattern):
    base = Path(base)
    if not base.is_dir():
        return ()
    if '.out' in pattern:
        return tuple(sorted(base.glob(pattern)))
    regex = re.compile(pattern)
    return tuple(sorted(p for name, p in directory_names(str(base)) if regex.fullmatch(name) and p.is_file()))


@lru_cache(maxsize=4096)
def nc_header(path):
    # Decoded from input_streams' cached per-file read, exactly as from the file.
    import input_streams
    facts = input_streams.file_facts(path)
    variables = facts['variables']
    result = dict(variables=list(variables), dimensions=dict(facts['dimensions']),
                  units={k: v['units'] for k, v in variables.items()},
                  shapes={k: list(v['shape']) for k, v in variables.items()})
    time = next((facts['times'][k] for k in ('time', 'time_counter') if k in facts['times']), None)
    if time is not None:
        if time['units'] is None:
            raise AttributeError(f'NetCDF: Attribute not found: units ({path})')
        calendar = 'standard' if time['calendar'] is None else time['calendar']
        dates = netCDF4.num2date(time['values'], time['units'], calendar)
        date_tuple = support_module('input_streams').date_tuple
        result['dates'] = [date_tuple(d) for d in dates]
        result['calendar'] = calendar
        result['bounds'] = None
        if time['bounds_name'] and time['bounds'] is not None:
            b = netCDF4.num2date(time['bounds'], time['units'], calendar)
            result['bounds'] = [(date_tuple(a), date_tuple(z)) for a, z in b]
    return result


def cover_dates(dates, year, frequency, calendar='standard'):
    if not dates:
        raise ValueError('Missing time records')
    if len(set(dates)) != len(dates) or sorted(dates) != dates:
        raise ValueError('Duplicate or non-monotonic timestamps')
    if frequency == 'fx':
        return
    if frequency == 'mon':
        if [(d[0], d[1]) for d in dates] != [(year,m) for m in range(1,13)]:
            raise ValueError('Expected exactly January-December, without gaps')
    elif frequency == 'yr':
        if len(dates) != 1 or dates[0][0] != year:
            raise ValueError('Expected one annual record in the selected year')
    elif frequency in ('day','1hr','3hr','6hr'):
        import cftime
        hours = {'day':24, '1hr':1, '3hr':3, '6hr':6}[frequency]
        units = f'hours since {year}-01-01'
        end = cftime.date2num(cftime.datetime(year+1,1,1,calendar=calendar),units,calendar)
        nums = cftime.date2num([cftime.datetime(*d,calendar=calendar) for d in dates],units,calendar)
        if len(nums) != round(end/hours) or not np.allclose(np.diff(nums),hours):
            raise ValueError(f'Incomplete {frequency} coverage')
        if not (-1e-8 <= nums[0] <= hours+1e-8 and end-hours-1e-8 <= nums[-1] <= end+1e-8):
            raise ValueError('Time range is not the requested calendar year')
    else:
        raise ValueError(f'No verified coverage checker for {frequency}')


@lru_cache(maxsize=16)
def custom_steps_reading_option(path, option):
    """Conservative transitive call graph for the pinned custom_steps module."""
    tree = ast.parse(Path(path).read_text())
    functions = {n.name:n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    needed = {name for name,node in functions.items() if any(
        isinstance(n, ast.Constant) and n.value == option for n in ast.walk(node))}
    calls = {name:{n.func.id for n in ast.walk(node) if isinstance(n,ast.Call)
                  and isinstance(n.func,ast.Name)} for name,node in functions.items()}
    while True:
        expanded = needed | {name for name,children in calls.items() if children & needed}
        if expanded == needed:
            return needed, set(functions)
        needed = expanded


def prune_unused_inherited_basin_mask(doc):
    # LRCS puts basin_mask_file in inherit for ALL rules, although only a few
    # pipelines use it. Do not block temperature/volume/salinity on that file.
    # Explicit per-rule masks and unknown/custom pipelines remain mandatory.
    r = doc['rules'][0]
    if 'basin_mask_file' in r or 'basin_mask_file' not in doc['inherit']:
        return
    selected = set(r.get('pipelines', []))
    pipelines = [p for p in doc.get('pipelines', []) if p['name'] in selected]
    if len(pipelines) != len(selected):
        return
    for pipeline in pipelines:
        if pipeline.get('uses') not in (None, 'pycmor.core.pipeline.DefaultPipeline'):
            return
        for step in pipeline.get('steps', []):
            if step.startswith('pycmor.'):
                continue
            if not step.startswith('script://') or ':' not in step[9:]:
                return
            path, name = step[9:].rsplit(':', 1)
            if Path(path).name != 'custom_steps.py':
                return
            needed, known = custom_steps_reading_option(path, 'basin_mask_file')
            if name not in known or name in needed:
                return
    doc['inherit'].pop('basin_mask_file')


def starts_at_branch(metadata, year):
    """Use the experiment branch date, independently of the selected output window."""
    branch = metadata.get('branch_time_in_child')
    if branch is None or not metadata.get('time_units'):
        return False
    date = netCDF4.num2date(branch, metadata['time_units'], metadata.get('calendar', 'proleptic_gregorian'))
    return (date.year, date.month, date.day, date.hour, date.minute, date.second, date.microsecond) == (year, 1, 1, 0, 0, 0, 0)


def dependencies(doc, year, repointer, config=None):
    """Pin primary AND secondary inputs; no wildcard may read another leg."""
    from input_streams import validate_input_streams, validate_previous_day
    prune_unused_inherited_basin_mask(doc)
    r = doc['rules'][0]
    if (r['compound_name'].split('.')[1] == 'dgw'
            and r.get('model_variable') == 'swvl4'):
        raise ValueError('UNRESOLVED_GROUNDWATER_MAPPING: swvl4 is volumetric soil water '
                         'in layer 4, not a diagnosed groundwater reservoir; '
                         'a genuine archived groundwater diagnostic is required')
    effective = dict(doc['inherit'], **r)
    paths = set()
    primary_files = set()
    name = r['compound_name'].split('.')[1]
    branch_year = starts_at_branch(effective, year)
    restart_point = None
    target_frequency = r['compound_name'].split('.')[-2]
    # XIOS stamps a monthly instant at 0Z on the 1st of the FOLLOWING month, so
    # the year-Y file holds Feb 1 Y .. Jan 1 Y+1 and January 1 Y is in the Y-1
    # file. Such rules pin both files; their pipeline keeps Jan 1 .. Dec 1 of Y.
    previous_year = bool(r.get('previous_year_input'))
    if previous_year:
        if not r['compound_name'].split('.')[2].startswith('tpt-') or target_frequency != 'mon':
            raise ValueError('UNSUPPORTED_PREVIOUS_YEAR_INPUT: only monthly point samples')
        # Both pinned files must reach the steps; the year filter would drop Y-1.
        r['skip_input_year_filter'] = True
    def pin(pattern):
        pattern = repointer.anchor_pattern(repointer.add_year_to_pattern(pattern, str(year)))
        if previous_year:
            pattern = re.sub(rf'(?<!\d){year}(?!\d)', f'(?:{year-1}|{year})', pattern)
        return pattern
    for inp in r.get('inputs', []):
        inp['pattern'] = pin(inp['pattern'])
        if previous_year and str(year-1) not in inp['pattern']:
            raise ValueError('UNRESOLVED_PREVIOUS_YEAR_INPUT: no year in '+inp['pattern'])
        files = matching(inp['path'], inp['pattern'])
        if not files:
            raise ValueError('MISSING_INPUT: '+str(Path(inp['path'])/inp['pattern']))
        paths.update(files)
        primary_files.update(files)
        # Derived pipelines may use a placeholder model_variable: check in execution.
        if '/outdata/' in inp['path'] and all(p.suffix == '.nc' for p in files) and target_frequency != 'fx':
            if (branch_year and previous_year and name in ('sistressave', 'sistressmax')
                    and len(files) == 1 and files[0].name == f'sgm11_inst.fesom.{year}.nc'):
                restart = module(RULES/'ice_stress_restart.py', 'lr_ice_stress_restart')
                paths.update(restart.configure(doc, config or {}, year))
                restart_point = (year, 1, 1, 0, 0, 0)
            streams = validate_input_streams(files, [year], target_frequency, monthly_points=previous_year,
                                             restart_point=restart_point)
            steps=[s for p in doc.get('pipelines',[]) if p['name'] in r.get('pipelines',[]) for s in p.get('steps',[])]
            if any(k in s for s in steps for k in ('compute_square', 'square_with_subdaily_variance')) and any(
                    stream['frequency'] in ('yr','mon') for stream in streams.values()):
                raise ValueError('MISSING_FREQUENCY: mean of squares cannot be recovered by squaring monthly means')
    if r.get('cwd_file'):
        # subtract_lpjguess_cwd reads the debris table next to each litter table.
        debris = {p.with_name(r['cwd_file']) for p in primary_files}
        if absent := sorted(p for p in debris if not p.is_file()):
            raise ValueError(f'MISSING_SECONDARY: {absent[0]}')
        paths.update(debris)
    if r.get('add_files'):
        # add_lpjguess_tables reads the other parts of the total next to each table.
        parts = {p.with_name(name_) for p in primary_files for name_ in r['add_files']}
        if absent := sorted(p for p in parts if not p.is_file()):
            raise ValueError(f'MISSING_SECONDARY: {absent[0]}')
        paths.update(parts)
    if r.get('subdaily_file'):
        # square_with_subdaily_variance reads the 3-hourly samples of each year next to the daily file.
        samples = {p.with_name(r['subdaily_file'].format(year=y)) for p in primary_files
                   for y in [int(m) for m in re.findall(r'(?<!\d)(\d{4})(?!\d)', p.name)][-1:]}
        if not samples or (absent := sorted(p for p in samples if not p.is_file())):
            raise ValueError(f'MISSING_SECONDARY: {absent[0] if samples else r["subdaily_file"]}')
        paths.update(samples)
    if name in ('dslw', 'dsw', 'mrtws', 'mrsow', 'dcw', 'dsn'):
        if name in ('dcw', 'dsn'):
            required = ['src'] if name == 'dcw' else ['sd']
        else:
            required = [f'swvl{i}' for i in range(1, 5)]
            if name in ('dsw', 'mrtws'):
                required += ['sd', 'src']
        streams = validate_input_streams(sorted(primary_files), [year], target_frequency)
        if missing := set(required) - streams.keys():
            raise ValueError('MISSING_STORAGE_VARIABLE: ' + ', '.join(sorted(missing)))
        if name == 'mrsow':
            r['comment'] = (r.get('comment', '') + ' Soil wetness uses the inherited HR/LR '
                f'uniform porosity approximation ({float(r.get("porosity", 0.472)):g}) '
                'and clips the ratio to 0–1; it is not soil-type-specific saturation.').strip()
        if name in ('dslw', 'dsw', 'dcw', 'dsn'):
            previous = []
            for current in sorted(primary_files):
                suffix = f'_{year}-{year}.nc'
                if not current.name.endswith(suffix):
                    raise ValueError(f'UNRESOLVED_BOUNDARY_FILENAME: {current.name}')
                prior = current.with_name(current.name[:-len(suffix)] + f'_{year-1}-{year-1}.nc')
                previous.append(prior)
            absent = [p for p in previous if not p.is_file()]
            if absent:
                if not branch_year or name not in ('dcw', 'dsn', 'dslw'):
                    raise ValueError(f'MISSING_PREVIOUS_DAY: December 31 {year-1}: {absent[0]}')
                r['missing_initial_storage_day'] = year
                # A note on this year's file only: the global history may
                # differ between the files of a dataset, a variable attribute
                # may not, and CF allows history only as a global attribute.
                r['history_note'] = (
                    f'The {year}-01-01 change is missing because the previous daily mean storage was unavailable.')
            else:
                r['land_boundary_records'] = validate_previous_day(sorted(primary_files), previous, year, required)
                paths.update(previous)
            changed = 0
            # Copy pipeline objects: other rules in the same tier must not inherit
            # this rule's boundary step through a shallow template reference.
            doc['pipelines'] = copy.deepcopy(doc.get('pipelines', []))
            for pipe in doc['pipelines']:
                if pipe['name'] not in r.get('pipelines', []):
                    continue
                for i, step in enumerate(pipe.get('steps', [])):
                    if step.endswith(':compute_temporal_diff'):
                        pipe['steps'][i] = f'script://{RULES / "land_steps.py"}:compute_temporal_diff_with_boundary'
                        changed += 1
            if changed != 1:
                raise ValueError('UNRESOLVED_STORAGE_PIPELINE: expected one temporal-difference step')
    for key, val in list(effective.items()):
        if key.endswith('_pattern'):
            base = key[:-8]+'_path'
            if base not in effective:
                continue
            pattern = pin(val)
            r[key] = pattern
            files = matching(effective[base], pattern)
            if not files:
                raise ValueError('MISSING_SECONDARY: '+str(Path(effective[base])/pattern))
            if previous_year and key in ('sgm22_pattern', 'sgm12_pattern'):
                validate_input_streams(sorted(primary_files | set(files)), [year], 'mon',
                                       monthly_points=True, restart_point=restart_point)
            paths.update(files)
        if key.endswith('_file') and isinstance(val,str) and val.startswith('/'):
            files = tuple(Path(val).parent.glob(Path(val).name)) if '*' in val else (Path(val),)
            if not files or any(not p.is_file() for p in files):
                raise ValueError('MISSING_AUXILIARY: '+val)
            paths.update(files)
    for p in paths:
        if p.stat().st_size == 0:
            raise ValueError('EMPTY_INPUT: '+str(p))
    if name in ('hfx','hfy') and target_frequency=='day' and r.get('vertical_sum'):
        secondary=matching(effective['hnode_path'],r['hnode_pattern'])
        if len(primary_files)!=1 or len(secondary)!=1:
            raise ValueError('Daily heat integration requires one frozen annual source and thickness file')
        r.update(heat_source_file=str(next(iter(primary_files))),
                 heat_hnode_file=str(secondary[0]),heat_spatial_block=32768)
        doc['pipelines']=copy.deepcopy(doc.get('pipelines',[]))
        changed=0
        for pipeline in doc['pipelines']:
            if pipeline['name'] not in r.get('pipelines',[]):continue
            for i,step in enumerate(pipeline.get('steps',[])):
                if step.endswith(':compute_heat_transport'):
                    pipeline['steps'][i]=f'script://{RULES / "heat_steps.py"}:compute_daily_heat_transport'
                    changed+=1
        if changed!=1:raise ValueError('Daily heat integration requires exactly one heat-transport step')
    if r.get('ocean_physics_operation'):
        module(RULES/'ocean_validation.py', 'lr_ocean_validation').prepare(r, primary_files, paths, config or {})
    return sorted(paths)


def new_doc(doc, config, year, compound):
    doc = copy.deepcopy(doc)
    doc.pop('jobqueue', None)
    doc.pop('distributed', None)
    doc['pycmor'] = dict(SERIAL)
    doc['general']['CMIP7_DReq_metadata'] = config['metadata']
    doc['general']['CV_Dir'] = config['cv_dir']
    inherit = doc.setdefault('inherit', {})
    for k in list(inherit):
        if k.startswith('parent_') or k.startswith('branch_'):
            inherit.pop(k)
    # Registered in CMIP7-CVs (cmip7@2.5.8); the spinup legs are piControl-spinup.
    inherit.update(source_id=config.get('source_id', 'AWI-ESM3-5-2-cc-LR'),
                   experiment_id=config.get('experiment_id', 'piControl-spinup'),
                   institution_id='AWI', institution='Alfred Wegener Institute for Polar and Marine Research',
                   contact='cmip7@awi.de',
                   activity_id='CMIP', variant_label='r1i1p1f1',
                   year=year, year_start=year, year_end=year,
                   time_units=config.get('time_units', 'days since 1850-01-01'),
                   lazy_write=True,
                   qc_enabled=True, qc_tests=['cf','wcrp_cmip7'], qc_ignore_codes=[],
                   qc_checker_options=[], qc_fail_on_mandatory=False,
                   qc_fail_on_checker_error=True,
                   preserve_native_small_values=True,
                   duration_weighted_annual_mean=True,
                   netcdf_write_scheduler='synchronous',
                   comment='Spinup CMORization; actual simulation years retained. Not publication approved.')
    inherit['qc_binary'] = str(Path(support_module('checker_compat').__file__).with_name('cchecker_lr.py'))
    if config.get('qc_esgvoc_home'):
        # Only the checker sees it (pycmor.std_lib.qc); the conversion keeps esgvoc_home.
        inherit['qc_esgvoc_home'] = config['qc_esgvoc_home']
    inherit.update(config.get('metadata_overrides', {}))
    inherit['qc_tests'] = config.get('qc_tests', ['cf', 'wcrp_cmip7'])
    if 'aicc' in inherit['qc_tests']:
        inherit['qc_checker_options'] = [
            'aicc:grid_config:' + config['aicc_grid_config'],
            'aicc:vertical_config:' + config.get('aicc_vertical_config',
                str(ROOT/'config/aicc_vertical_config.json'))]
    for rule in doc['rules']:
        if not rule.get('pipelines'):
            # Rule's implicit DefaultPipeline() otherwise starts Prefect despite
            # native global configuration. Keep the same steps, explicit backend.
            rule['pipelines']=['full_native_default']
            if not any(p['name']=='full_native_default' for p in doc.get('pipelines',[])):
                doc.setdefault('pipelines',[]).append(dict(name='full_native_default',
                    uses='pycmor.core.pipeline.DefaultPipeline',workflow_backend='native'))
    # Execution cannot be made parallel by inherited upstream worker settings.
    for p in doc.get('pipelines', []):
        p['workflow_backend'] = 'native'
    return doc


AIR_LEVELS = re.compile(r'^(tavg|tclm|tpt)-(p\d+[a-z]*|\d+hPa)-hxy-air$')
POINT_SURFACE_PRESSURE = {'1hr': 'atmos_1h_pt_sp', '3hr': 'atmos_3h_pt_sp', '6hr': 'atmos_6h_pt_sp'}
REGULAR_MEAN_SURFACE_PRESSURE = {'day': 'atm_remapped_1d_sp', 'mon': 'atm_remapped_1m_sp'}


def below_surface_stream(rule, doc):
    """The OpenIFS surface-pressure stream that masks a "where air" pressure-level product.

    Returns ``(stream, point)`` or None for every other product. Snapshots take
    the instantaneous stream of their own frequency; means on the regular grid
    its remapped mean of the same frequency, means on the native grid the
    hourly mean. Climatologies (tclm) take the remapped monthly means of every
    year in their window.
    """
    _, _, branding, frequency, _ = rule['compound_name'].split('.')
    if not AIR_LEVELS.match(branding):
        return None
    if branding.startswith('tpt'):
        if frequency not in POINT_SURFACE_PRESSURE:
            raise ValueError(f'UNRESOLVED_SURFACE_MASK: no instantaneous surface pressure for {frequency}')
        return POINT_SURFACE_PRESSURE[frequency], True
    if frequency not in ('day', 'mon'):
        raise ValueError(f'UNRESOLVED_SURFACE_MASK: no surface mean for {frequency}')
    grid_label = rule.get('grid_label', doc['inherit'].get('grid_label'))
    if branding.startswith('tclm') and (frequency, grid_label) != ('mon', 'g271'):
        raise ValueError(f'UNRESOLVED_SURFACE_MASK: no surface climatology for {frequency} on {grid_label}')
    if grid_label == 'g271':
        return REGULAR_MEAN_SURFACE_PRESSURE[frequency], False
    return 'atmos_1h_sfc_sp', False


def install_review_steps(doc, year, experiment, period, full_grid, campaign, config, land):
    """Add the masks and the zos mean removal that the scientific review set on the rule.

    The steps run just before set_global, after every computation and the time
    mean, so they only set cells to missing (or remove the zos mean) and change
    nothing else. Returns the files they read, for the input fingerprint.
    """
    rule = doc['rules'][0]
    reproduce = Path(campaign)/'reproduce'
    steps, files = [], []
    source = Path(rule['inputs'][0]['path'])
    if rule.get('lr_mask_to_model_land') or rule.get('lr_mask_to_land_or_sea_ice'):
        if rule.get('grid_label', doc['inherit'].get('grid_label')) == 'g271':
            if rule.get('lr_mask_to_land_or_sea_ice'):
                raise ValueError('The land or sea-ice mask is for the native grid only')
            rule['land_mask_file'] = land._check_file(source/f'atm_remapped_1m_lsm_{year}-{year}.nc')
            files.append(rule['land_mask_file'])
        else:
            log = land._check_file(Path(experiment)/'log/oifs'/f'NODE.001_01_{period}')
            if not land._run_flag(log, 'LEFLAKE'):
                raise ValueError('This native land/lake mask requires OpenIFS LEFLAKE=T')
            program = shutil.which(config.get('grib_get_data', 'grib_get_data'))
            if not program:
                raise ValueError('Missing ecCodes grib_get_data; load ecCodes or set grib_get_data in the campaign config')
            rule.update(land_grib_program=land._check_file(program), land_grib_file=land._check_file(
                            support_module('leg_files').leg_file(experiment, period, 'ICMGGawi3INIT')),
                        land_grid_file=land._check_file(full_grid))
            files += [log, rule['land_grib_program'], rule['land_grib_file'], rule['land_grid_file']]
    if rule.get('lr_mask_to_model_land'):
        steps.append(f'script://{reproduce/"requested_land.py"}:mask_to_model_land')
    if rule.get('lr_mask_to_land_or_sea_ice'):
        # OpenIFS gets its sea ice through OASIS: from FESOM in the coupled runs,
        # from the amip forcing in the atmosphere-only ones.
        amip = Path(experiment)/'input/amip'
        oasis = Path(experiment)/'restart/oasis3mct'
        if amip.is_dir():
            forcing = sorted(amip.glob('siconc_*.nc'))
            if len(forcing) != 1:
                raise ValueError(f'Expected one siconc forcing file in {amip}, found {len(forcing)}')
            rule.update(sea_ice_source='amip', sea_ice_file=land._check_file(forcing[0]),
                        sea_ice_weights=land._check_file(oasis/'rmp_AMIP_to_A096_GAUSWGT_25.nc'))
        else:
            rule.update(sea_ice_source='fesom',
                        sea_ice_file=land._check_file(Path(experiment)/'outdata/fesom'/f'a_ice.fesom.{year}.nc'),
                        sea_ice_weights=land._check_file(oasis/'rmp_feom_to_A096_GAUSWGT_25.nc'))
        files += [rule['sea_ice_file'], rule['sea_ice_weights']]
        steps.append(f'script://{reproduce/"requested_land.py"}:mask_to_land_or_sea_ice')
    if rule.get('lr_mask_where_no_snow'):
        # The snow of the same day, or of the same month for monthly products.
        stream = 'atmos_mon_land_snw' if rule['compound_name'].split('.')[-2] == 'mon' else 'atmos_day_snw'
        rule['snow_mask_file'] = land._check_file(source/f'{stream}_{year}-{year}.nc')
        files.append(rule['snow_mask_file'])
        steps.append(f'script://{reproduce/"requested_land.py"}:mask_where_no_snow')
    below = below_surface_stream(rule, doc)
    if below:
        stream, point = below
        if rule['compound_name'].split('.')[2].startswith('tclm'):
            first, last = rule['climatology_window']
            rule['surface_pressure_files'] = [land._check_file(source/f'{stream}_{y}-{y}.nc')
                                              for y in range(first, last + 1)]
            files += rule['surface_pressure_files']
        else:
            rule['surface_pressure_file'] = land._check_file(source/f'{stream}_{year}-{year}.nc')
            rule['surface_pressure_point'] = point
            files.append(rule['surface_pressure_file'])
        steps.append(f'script://{reproduce/"extra_steps.py"}:mask_below_surface')
    if rule.get('lr_remove_global_area_mean'):
        grid_file = rule.get('grid_file', doc['inherit'].get('grid_file'))
        files.append(land._check_file(grid_file))
        steps.append(f'script://{reproduce/"extra_steps.py"}:remove_global_area_mean')
    if not steps:
        return []
    from pycmor.core.pipeline import DefaultPipeline
    name, = rule['pipelines']
    pipeline = copy.deepcopy(next(p for p in doc['pipelines'] if p['name'] == name))
    if pipeline.get('uses') == 'pycmor.core.pipeline.DefaultPipeline':
        pipeline.pop('uses')
        pipeline['steps'] = list(DefaultPipeline.STEPS)
    elif 'steps' not in pipeline:
        raise ValueError(f'UNRESOLVED_REVIEW_STEP: pipeline {name} has no explicit steps')
    anchor = pipeline['steps'].index('pycmor.std_lib.attributes.set_global')
    pipeline['steps'][anchor:anchor] = steps
    pipeline['name'] = f'{name}_reviewed'
    doc['pipelines'].append(pipeline)
    rule['pipelines'] = [pipeline['name']]
    return files


TIMEAVG_STEP = 'pycmor.std_lib.timeaverage.timeavg'
SEAICE_MASK_STEP = ':mask_where_no_seaice'


def install_seaice_steps(doc, config):
    """Install the monthly sea-ice means that the scientific review set (F74-F77).

    ice_area_weighted replaces the time mean, ice_time_share scales the FESOM
    ice-step mean before it, ice_free_days_zero sets the days without ice to 0
    in place of the per-day ice mask, zero_without_ice keeps cells missing that
    had ice (the masked growth rates). Budget sums add their second term after
    reading, period masks and the cap follow the time mean.
    """
    rule = doc['rules'][0]
    mean = rule.get('lr_seaice_mean')
    flags = (mean, rule.get('lr_seaice_mask_period'), rule.get('addend_pattern'), rule.get('clip_maximum'))
    if not any(f is not None and f is not False for f in flags):
        return
    if mean not in (None, 'ice_area_weighted', 'ice_time_share', 'ice_free_days_zero', 'zero_without_ice'):
        raise ValueError(f'UNRESOLVED_SEAICE_MEAN: {mean}')
    if (mean or rule.get('lr_seaice_mask_period')) and not rule.get('aice_pattern'):
        raise ValueError('UNRESOLVED_SEAICE_MEAN: no a_ice input')
    custom = f"script://{config['repo']}/examples/custom_steps.py"
    from pycmor.core.pipeline import DefaultPipeline
    name, = rule['pipelines']
    pipeline = copy.deepcopy(next(p for p in doc['pipelines'] if p['name'] == name))
    if pipeline.get('uses') == 'pycmor.core.pipeline.DefaultPipeline':
        pipeline.pop('uses')
        pipeline['steps'] = list(DefaultPipeline.STEPS)
    elif 'steps' not in pipeline:
        raise ValueError(f'UNRESOLVED_REVIEW_STEP: pipeline {name} has no explicit steps')
    steps = pipeline['steps']
    if steps.count(TIMEAVG_STEP) != 1:
        raise ValueError(f'UNRESOLVED_SEAICE_MEAN: pipeline {name} needs exactly one time mean')
    masks = [i for i, s in enumerate(steps) if s.endswith(SEAICE_MASK_STEP)]
    if mean == 'ice_time_share':
        for i in reversed(masks):
            del steps[i]
        steps.insert(steps.index(TIMEAVG_STEP), f'{custom}:scale_by_ice_time_share')
    elif mean == 'ice_free_days_zero':
        if len(masks) != 1:
            raise ValueError(f'UNRESOLVED_SEAICE_MEAN: pipeline {name} needs one daily ice mask')
        steps[masks[0]] = f'{custom}:nan_to_zero'
    elif mean == 'zero_without_ice':
        zeros = [i for i, s in enumerate(steps) if s.endswith(':nan_to_zero')]
        if len(zeros) != 1:
            raise ValueError(f'UNRESOLVED_SEAICE_MEAN: pipeline {name} needs one nan_to_zero step')
        steps[zeros[0]] = f'{custom}:zero_where_no_seaice_in_period'
    after = []
    if rule.get('lr_seaice_mask_period'):
        after.append(f'{custom}:mask_where_no_seaice_in_period')
    if rule.get('clip_maximum') is not None:
        after.append(f'{custom}:clip_to_maximum')
    at = steps.index(TIMEAVG_STEP)
    if mean == 'ice_area_weighted':
        steps[at] = f'{custom}:ice_area_weighted_time_mean'
        # The daily a_ice is one weight for all hours of a day, so daily means of
        # an hourly OpenIFS flux give the same result with 24 times less to regrid.
        regrid = [i for i, s in enumerate(steps) if s.endswith(':regrid_oifs_to_fesom')]
        if regrid and not any(s.endswith(':reduce_to_ice_concentration_records') for s in steps):
            steps.insert(regrid[0], f'{custom}:reduce_to_ice_concentration_records')
    if after:
        at = next(i for i, s in enumerate(steps) if s in (TIMEAVG_STEP, f'{custom}:ice_area_weighted_time_mean'))
        steps[at+1:at+1] = after
    if rule.get('addend_pattern'):
        steps.insert(steps.index('pycmor.std_lib.generic.get_variable')+1, f'{custom}:add_secondary_field')
    pipeline['name'] = f'{name}_seaice_mean'
    doc['pipelines'].append(pipeline)
    rule['pipelines'] = [pipeline['name']]


EXACT_BOUNDS_STEP = 'pycmor.awiesm3_lr.exact_vertical_bounds'


def install_exact_layer_bounds(doc, config):
    """Ocean-level catalogue products get the CORE3 mesh interfaces as lev_bnds.

    add_vertical_bounds puts them halfway between the lev values, but the mesh
    layers end elsewhere: 27 of 47 were off, by up to 25 m (Pavan, 2026-12-28).
    exact_vertical_bounds fails unless lev is the 47 layer centres, so a product
    still on the interfaces cannot pass with layer bounds.
    """
    rule = doc['rules'][0]
    realm, _, branded = rule['compound_name'].split('.')[:3]
    # Only gridded fields: the overturning streamfunctions (-ol-hyb-) are on
    # the interfaces by construction and keep their own axis.
    if realm not in ('ocean', 'ocnBgchem') or not {'ol', 'hxy'} <= set(branded.split('-')):
        return []
    geometry = rule.get('ocean_geometry_file') or str(Path(config['mesh_dir']) / 'fesom.mesh.diag.nc')
    if not Path(geometry).is_file():
        raise ValueError(f'MISSING_AUXILIARY: {geometry}')
    rule.update(lr_exact_ocean_depth=True, ocean_geometry_file=geometry)
    from pycmor.core.pipeline import DefaultPipeline
    names = []
    for name in rule['pipelines']:
        pipeline = copy.deepcopy(next(p for p in doc['pipelines'] if p['name'] == name))
        if pipeline.get('uses') == 'pycmor.core.pipeline.DefaultPipeline':
            pipeline.pop('uses')
            pipeline['steps'] = list(DefaultPipeline.STEPS)
        elif 'steps' not in pipeline:
            raise ValueError(f'UNRESOLVED_REVIEW_STEP: pipeline {name} has no explicit steps')
        if EXACT_BOUNDS_STEP not in pipeline['steps']:
            if 'pycmor.std_lib.files.save_dataset' not in pipeline['steps']:
                raise ValueError(f'UNRESOLVED_REVIEW_STEP: pipeline {name} does not save')
            at = pipeline['steps'].index('pycmor.std_lib.files.save_dataset')
            pipeline['steps'].insert(at, EXACT_BOUNDS_STEP)
        pipeline['name'] = f'{name}_exact_layers'
        doc['pipelines'].append(pipeline)
        names.append(pipeline['name'])
    rule['pipelines'] = names
    return [geometry]


FILE_YEARS = re.compile(r'(?<!\d)(\d{4})(?:-(\d{4}))?\.nc$')


def prefetch_input_headers(source_index, years, period, config, keep_in_memory=True):
    """Read the time axes of every model file the planned years can use, in parallel.

    The planner checks each input's full time axis, which on the slow GPFS
    pool costs seconds per sub-daily file when read one at a time. This reads
    them ``prefetch_workers`` at a time into input_streams' cache and the
    on-disk header cache (``input_header_cache``, by default next to the run
    records), so the serial planning that follows, a retry and a later
    replanning of the same files read nothing again. The checks are unchanged.
    ``--prefetch-only`` runs this alone, ahead of the planner.
    """
    import input_streams
    cache = config.get('input_header_cache')
    if cache is None and config.get('results'):
        cache = str(Path(config['results'])/'.input_header_cache')
    input_streams.configure_header_cache(cache)
    # The planned years, the year before (previous-day and restart-point
    # checks) and the decadal windows, which can reach back before the span.
    wanted = set(range(years.start - 1, years.stop))
    for first, last in decadal_windows(period, years, config.get('decadal_window'),
                                       config.get('first_published_year')).values():
        wanted |= set(range(first, last + 1))
    paths = []
    for component in ('oifs', 'fesom'):
        for path in source_index[component]:
            match = FILE_YEARS.search(path.name)
            if match:
                begin = int(match.group(1))
                end = int(match.group(2) or begin)
                if any(begin <= y <= end for y in wanted):
                    paths.append(path)
    start = time.monotonic()
    workers = int(config.get('prefetch_workers', 16))
    if keep_in_memory:
        read = input_streams.prefetch_headers(paths, workers)
    else:
        read = input_streams.prefetch_headers(paths, workers, keep_in_memory=False)
    print(f'Input headers: {len(paths)} files for {min(wanted)}-{max(wanted)}, {read} read in '
          f'{time.monotonic() - start:.0f} s, the rest from the cache {cache or "(memory only)"}', flush=True)
    return prefetch_error_summary(input_streams.PREFETCH_ERRORS)


def prefetch_error_summary(errors):
    """Print what the prefetch could not read, grouped by message; return the count that is not MISSING_TIME.

    Files without a time axis are expected (static fields); the planner raises
    for them where a product needs one. Anything else, typically a missing
    HDF5 filter plugin, means the environment differs from the planner's.
    """
    groups = Counter()
    for path, kinds in errors.items():
        for kind, message in kinds.items():
            groups[(kind, message.replace(path, '<file>'))] += 1
    for (kind, message), count in groups.most_common():
        print(f'  not read ({kind}), {count} files: {message[:200]}', flush=True)
    return sum(count for (_, message), count in groups.items() if 'MISSING_TIME' not in message)


def input_source_index(experiment, legs):
    """The model output the planner indexes: every OIFS and FESOM file, and the LPJ-GUESS output of the legs."""
    index = {c: sorted((experiment/'outdata'/c).glob('*.nc')) for c in ('oifs', 'fesom')}
    index['lpj_guess'] = sorted(p for leg in legs for p in (experiment/'outdata/lpj_guess'/leg).glob('*.out'))
    return index


def prefetch_only(experiment, period, config):
    """Fill the input header cache for a leg without planning it.

    Meant to run in a cheap job while earlier decades convert, so the planner
    of this leg later finds its time axes on disk instead of reading them from
    the slow pool. It reads the same files as the planner's own prefetch and
    nothing else: no leg verification, no run directory, no records. Run it
    from the checkout the planner will use; the cache entries are keyed by the
    reader code, so a different revision reads the files again.
    """
    if period == 'latest':
        raise ValueError('--prefetch-only needs --years YYYY-YYYY or --leg YYYYMMDD-YYYYMMDD')
    period = span_period(period)
    if not config.get('input_header_cache') and not config.get('results'):
        raise ValueError('--prefetch-only needs input_header_cache or results in the config')
    experiment = experiment.resolve(strict=True)
    unreadable = prefetch_input_headers(input_source_index(experiment, span_legs(experiment, period, complete=False)),
                                        catalog_years(period, config),
                                        period, config, keep_in_memory=False)
    if unreadable:
        print(f'ERROR: {unreadable} reads failed; check HDF5_PLUGIN_PATH and the netCDF library '
              f'against the planner environment', file=sys.stderr, flush=True)
        return 1
    return 0


def catalog_years(period, config):
    """Keep the archived leg context when converting just one model year."""
    years = range(int(period[:4]), int(period[9:13]) + 1)
    year = config.get('processing_year')
    if year is None:
        return years
    if type(year) is not int or year not in years:
        raise ValueError(f'processing_year must be an integer within {period}')
    return range(year, year + 1)


def decadal_windows(period, years, configured, first_year=None):
    """{planning year: (first, last)} of the decadal products a span writes.

    ``configured`` "aligned": every calendar decade whose last year lies in the
    span, planned in that year; the window may reach back before the span.
    Otherwise the one window of ``decadal_support.window_for_period``, planned
    in the span's last year (None: the ten years ending with the span).
    ``first_year`` (config ``first_published_year``): a run whose first years
    are spin-up writes no window that starts before it.
    """
    if configured == 'aligned':
        windows = {year: (year - 9, year) for year in years if year % 10 == 9}
    else:
        window = support_module('decadal_support').window_for_period(period, configured)
        windows = {years.stop - 1: window} if window else {}
    return {year: w for year, w in windows.items() if first_year is None or w[0] >= first_year}


def climatology_window(windows, year, years, configured):
    """Without a configured decadal window a climatology covers the whole span."""
    return (years.start, years.stop - 1) if configured is None else windows[year]


OCEAN_REALMS = ('ocean', 'ocnBgchem', 'seaIce')


def atmosphere_only_exclusion(compound, good, routes, experiment, config):
    """NOT_APPLICABLE reason for a product an atmosphere-only run cannot have, else None.

    Without FESOM there is no ocean or sea-ice model: an ocean, ocean
    biogeochemistry or sea-ice product is not applicable unless its planned
    route reads only atmosphere or land output (siconca is OpenIFS's sea-ice
    cover, the prescribed concentration the atmosphere sees). The FESOM mesh
    and basin mask describe the coupled model's ocean grid, not this run.
    Any other product whose every route lacks FESOM output (sftflf from the
    ice-shelf cavities) is not applicable either.
    """
    fesom = [str(Path(experiment)/'outdata/fesom')]
    fesom += [str(config[k]) for k in ('mesh_dir', 'basin_mask_file') if config.get(k)]
    reason = 'NOT_APPLICABLE: atmosphere-only run (prescribed SST and sea ice); there is no ocean or sea-ice model'
    reads_fesom = good is not None and any(any(str(p).startswith(f) for f in fesom)
                                           for p in data_inputs(good['doc']['rules'][0]))
    if compound.split('.')[0] in OCEAN_REALMS and (good is None or reads_fesom):
        return reason
    if good is None and routes and all('/outdata/fesom/' in r.get('reason', '') for r in routes):
        return reason
    if reads_fesom:
        return reason
    return None


def data_inputs(rule):
    """The files and directories a rule reads its data from (not the grid files every tier names)."""
    paths = [i['path'] for i in rule.get('inputs', []) if i.get('path')]
    paths += rule.get('lr_source_files', []) + rule.get('vector_source_files', [])
    paths += [p for term in rule.get('lr_terms', []) for p in term.get('files', [])]
    for key in ('second_input_path', 'vector_partner_path', 'zostoga_reference_path'):
        if rule.get(key):
            paths.append(rule[key])
    return [str(p) for p in paths]


def build_catalog(config, experiment, period, identity, campaign, legs=None):
    """All 17 full tiers + all raw fallbacks + REcoM/tracer + unimplemented lists.

    ``legs`` are the model legs holding the years of ``period`` (default: the
    period is one leg). Anything a leg staged is read from the leg of the year.
    """
    legs = list(legs or [period])
    years = catalog_years(period, config)
    repo = Path(config['repo'])
    rep = module(repo/'examples/repoint_hr_year.py', 'full_repointer')
    raw = module(RULES/'raw_adapter.py', 'full_raw_rules')
    archived = support_module('archived_context').load_context(experiment, period, config)
    raw_config = dict(config)
    raw_config['_verified_fesom_sha256'] = identity.get('fesom_sha256')
    if archived is not None:
        raw_config['_archived_files'] = {k:v['path'] for k,v in archived['files'].items()}
    raw.configure(campaign, repo, experiment, period, raw_config, legs=legs)
    leg_inputs = LegInputs(campaign, experiment / f'run_{period}')

    @lru_cache(maxsize=1)
    def frozen_recom_namelist():
        def pin(source):
            relative = 'config/fesom/namelist.recom'
            target = leg_inputs.pin(source, relative)
            evidence = (archived or {}).get('files', {}).get('namelist.recom')
            if evidence and source == Path(evidence['path']) and leg_inputs.files[relative]['sha256'] != evidence['sha256']:
                raise ValueError(f'Archived REcoM namelist changed during planning: {source}')
            return target
        return raw.recom_namelist_source(pin)

    # Index each archive once, rather than stat'ing decades of files per rule.
    source_index = input_source_index(experiment, legs)
    prefetch_input_headers(source_index, years, period, config)
    named_index = {c: [(p.name, p) for p in paths] for c, paths in source_index.items()}
    @lru_cache(maxsize=64)
    def year_files(component, years_key):
        # The year test of raw_inputs, done once per component and year instead
        # of after a regex over every file of every year of the experiment.
        # LPJ-GUESS writes one table per leg: take the legs holding the years.
        if component == 'lpj_guess':
            return tuple((n, p) for n, p in named_index[component]
                         if any(y in leg_years(p.parent.name) for y in years_key))
        return tuple((n, p) for n, p in named_index[component] if any(str(y) in n for y in years_key))
    def raw_inputs(component, pattern):
        regex = re.compile(pattern)
        return [p for n, p in year_files(component, tuple(raw.YEARS)) if regex.fullmatch(n)]
    def raw_months(paths,variable,expected_units=None):
        if not paths:
            raise ValueError(f'MISSING_INPUT: {variable}')
        dates=[];shape=None
        for path in paths:
            header=nc_header(str(path))
            if variable not in header['variables']:
                raise ValueError(f'{path}: missing {variable}')
            if expected_units and header['units'][variable]!=expected_units:
                raise ValueError(f'{path}: unexpected units for {variable}')
            spatial=header['shapes'][variable][1:]
            if shape is not None and spatial!=shape:
                raise ValueError('Spatial shape changed between files')
            shape=spatial
            dates.extend((d[0],d[1]) for d in header.get('dates',[]) if d[0] in raw.YEARS)
        if dates!=[(y,m) for y in raw.YEARS for m in range(1,13)]:
            raise ValueError(f'Incomplete/duplicate monthly raw data: {variable}, {len(dates)} records')
    raw.inputs=raw_inputs
    raw.check_months=raw_months
    grid = raw.grids()
    # Native land outputs are a subset of the atmospheric grid. Give the
    # existing pycmor expansion/bounds code the ACTUAL OASIS geometry, not
    # an absent XIOS orography file or a fabricated regular grid.
    full_grid=campaign/'grids/full_TCO95_grid.nc'
    if not full_grid.exists() and archived is not None:
        shutil.copy2(archived['files']['full_TCO95_grid.nc']['path'], full_grid)
    if not full_grid.exists():
        import xarray as xr
        grids = support_module('leg_files').leg_file(experiment, legs[0], 'grids.nc')
        with netCDF4.Dataset(grids) as g:
            lon=np.asarray(g['TCO95-land.lon'][:]).ravel()
            lat=np.asarray(g['TCO95-land.lat'][:]).ravel()
            if lon.size!=40320 or lat.size!=40320:
                raise ValueError('Unexpected TCO95 full-grid dimensions')
            ds=xr.Dataset({'lon':('ncells',lon),'lat':('ncells',lat),
                'lon_bnds':(('ncells','vertices'),np.asarray(g['TCO95-land.clo'][:]).reshape(4,-1).T),
                'lat_bnds':(('ncells','vertices'),np.asarray(g['TCO95-land.cla'][:]).reshape(4,-1).T)})
            ds.lon.attrs.update(units='degrees_east',bounds='lon_bnds')
            ds.lat.attrs.update(units='degrees_north',bounds='lat_bnds')
            ds.attrs['provenance']=str(grids)
            ds.to_netcdf(full_grid)
    catalog = sorted((repo/'awi-esm3-lr-variables').glob('*/cmip7xml*.yaml'))
    if len(catalog) != 17:
        raise ValueError('Full LR catalog changed: expected 17 tiers; review before running')
    metadata = read(config['metadata'])['Compound Name']
    full_compounds = {r['compound_name'] for p in catalog for r in yaml.safe_load(p.read_text())['rules']}
    requested_land = module(RULES/'requested_land.py', 'lr_requested_land')
    raw_rules = list(requested_land.rules())
    for file in raw.PROFILE['tier_files']:
        raw_rules += yaml.safe_load((repo/'awi-esm3-lr-variables'/file).read_text())['rules']
    raw_rules += (list(raw.recom_rules()) + list(raw.co2_rules()) + list(raw.transit_rules()) +
                  list(raw.daily_land_rules()) + list(raw.ocean_fixed_rules()) + list(raw.wave_rules()))
    native_daily = copy.deepcopy(next(p for p in raw.PROFILE['pipelines'] if p['name']=='lr_lpj'))
    native_daily['name'] = 'lr_lpj_daily'
    native_daily['steps'] = [s for s in native_daily['steps'] if s!='pycmor.awiesm3_lr.monthly_time']
    native_daily['steps'][0] = f'script://{RULES / "lpj_daily.py"}:load_native_daily'
    raw.PROFILE['pipelines'].append(native_daily)
    geothermal = copy.deepcopy(next(p for p in raw.PROFILE['pipelines'] if p['name']=='lr_fx'))
    geothermal['name']='lr_geothermal_zero'
    geothermal['steps'][0]=f'script://{RULES / "geothermal.py"}:load_zero_boundary'
    raw.PROFILE['pipelines'].append(geothermal)
    iceberg = support_module('iceberg_support')
    raw_rules += list(iceberg.rules(RULES))
    candidates = defaultdict(list)
    scope = set(full_compounds) | {r['compound_name'] for r in raw_rules}
    # Retain the requested groundwater product after removing its physically
    # different deep-soil proxy from the executable XML catalogue.
    groundwater='land.dgw.tavg-u-hxy-lnd.day.glb'
    declaration=yaml.safe_load((repo/'awi-esm3-lr-variables/veg_land/cmip7_awiesm3-lr_veg_land.yaml').read_text())
    missing_groundwater=next(r for r in declaration['not_enabled'] if r['compound_name']==groundwater)
    scope.add(groundwater)
    for year in years:
        candidates[groundwater,year].append(dict(route='unmapped',tier='veg_land',
            compound=groundwater,year=year,status='BLOCKED',reason=missing_groundwater['reason']))
    if config.get('hr_reference_manifest'):
        scope.update(support_module('hr_reference').load_reference(
            config['hr_reference_manifest'], {'Compound Name': metadata}))
    # The April opportunity selection (HR tier csvs) and the REcoM/CO2/iceberg
    # lists are the selected products: scope all of them, so none can go
    # missing silently, and flag them in every coverage row.
    selection_files = sorted((repo/'awi-esm3-veg-hr-variables').glob('*/cmip7_*.csv'))
    for category in ('obgc','co2','icebergs_cavities'):
        selection_files += sorted((repo/'awi-esm3-lr-variables'/category).glob('*.csv'))
    selection = set()
    for file in selection_files:
        with file.open(newline='') as stream:
            selection.update(c for row in csv.DictReader(stream) if (c := row.get('cmip7_compound_name')))
    scope.update(selection)
    policy = support_module('coverage_policy')
    exclusions = policy.load_exclusions(ROOT/'config/exclusions.yaml')
    if config.get('data_request_file'):
        requested, _ = support_module('data_request_coverage').load_request(
            config['data_request_file'], config.get('data_request_experiment', 'piControl'), metadata)
        scope.update(requested)
    if 'requested_products' in config:
        requested_products = config['requested_products']
        if (not isinstance(requested_products, list) or not requested_products
                or not all(isinstance(name, str) and name for name in requested_products)):
            raise ValueError('requested_products must be a nonempty list of compound names')
        unknown = set(requested_products) - scope
        if unknown:
            raise ValueError(f'Unknown requested_products: {sorted(unknown)}')
        scope = set(requested_products)
        if config.get('explicit_south30'):
            # Regional subsets read the corresponding validated global file.
            scope.update(name.rsplit('.', 1)[0]+'.glb' for name in requested_products
                         if name.endswith('.30S-90S') and name.rsplit('.', 1)[0]+'.glb' in metadata)
    # A stand-alone year cannot represent the leg's multi-year products.
    outside_window = {name for name in scope if config.get('processing_year') is not None
                      and (name.split('.')[2].startswith('tclm-') or name.split('.')[-2] == 'dec')}
    # No 30S-90S cut of a model grid is delivered (see regional_subset).
    outside_window |= {name for name in scope if regional_subset(name)}
    # With aligned decades a leg that does not end a decade plans none, and
    # climatologies follow the same calendar decade: their window must not
    # depend on how long the model's legs were.
    windows = decadal_windows(period, years, config.get('decadal_window'), config.get('first_published_year'))
    no_decade = not windows
    spin_up = no_decade and bool(decadal_windows(period, years, config.get('decadal_window')))
    if no_decade:
        outside_window |= {name for name in scope
                           if name.split('.')[-2] == 'dec' or name.split('.')[2].startswith('tclm-')}
    # HR rotation-aware pipelines are the audited equivalents of the LR rules.
    vectors = {}
    for p in (repo/'awi-esm3-veg-hr-variables').glob('*/cmip7_awiesm3-veg-hr*.yaml'):
        d = yaml.safe_load(p.read_text())
        for r in d['rules']:
            if r.get('vector_partner_pattern'):
                vectors[r['compound_name']] = (r, d)
    @lru_cache(maxsize=None)
    def leg_replacements(leg):
        return [
            ('/work/ab0246/a270092/input/fesom2/core3', config['mesh_dir']),
            ('/work/ab0246/a270092/input/oifs-48r1/cmip7-data/ghg', config['ghg_dir']),
            # The radiation gas climatology: the copy this leg staged and read.
            ('/work/ab0246/a270092/input/oifs-48r1/ifsdata',
             str(support_module('leg_files').leg_file(experiment, leg, 'ifsdata'))),
            ('/work/ab0246/a270092/software/pycmor', str(repo)),
            ('$PYCMOR_HOME', str(repo)),
            (str(experiment/'outdata/lpj_guess'), str(experiment/'outdata/lpj_guess'/leg)),
        ]
    # Audited REcoM additions need the same two surface pipelines as before.
    for original, name, step in [('lr_monthly','recom_surface','transform_and_surface'),
                                 ('lr_linear','recom_surface_linear','surface_only')]:
        pipe = copy.deepcopy(next(p for p in raw.PROFILE['pipelines'] if p['name']==original))
        pipe['name'] = name
        transform = 'pycmor.awiesm3_lr.transform'
        target = f'script://{campaign}/reproduce/extra_steps.py:{step}'
        if transform in pipe['steps']:
            pipe['steps'][pipe['steps'].index(transform)] = target
        else:
            pipe['steps'].insert(2,target)
        raw.PROFILE['pipelines'].append(pipe)
    vector = copy.deepcopy(next(p for p in raw.PROFILE['pipelines'] if p['name']=='lr_monthly'))
    vector['name'] = 'lr_rotated_vector'
    vector['steps'].insert(1, f'script://{repo}/examples/custom_steps.py:rotate_vector_to_geographic')
    raw.PROFILE['pipelines'].append(vector)
    requested_land.install_pipelines(raw.PROFILE, campaign/'reproduce')
    raw.register_daily_pipelines(raw.PROFILE, campaign)
    raw.register_derived_pipelines(raw.PROFILE, campaign)
    raw.register_wave_pipelines(raw.PROFILE)
    iceberg.install_pipeline(raw.PROFILE, campaign/'reproduce')
    for year in years:
        print(f'Planning full catalog: {year}', flush=True)
        leg = leg_of(legs, year)
        replacements = leg_replacements(leg)
        for path in catalog:
            doc = yaml.safe_load(rep.repoint_yaml(path,str(experiment),str(year),model='lr'))
            doc = remap_strings(doc, replacements)
            if 'bounds_reference_file' in doc.get('inherit',{}):
                doc['inherit']['bounds_reference_file']=str(full_grid)
            for rule in doc['rules']:
                compound = rule['compound_name']
                if compound not in scope or compound in outside_window:
                    continue
                frequency = compound.split('.')[-2]
                if compound.split('.')[2].startswith('tclm-') and year not in windows:
                    continue
                if frequency == 'fx' and year != years.start:
                    continue
                if frequency == 'dec' and year not in windows:
                    continue
                item = dict(route='cmip7xml', tier=path.parent.name, source=str(path),
                            compound=compound, year=year)
                try:
                    if compound not in metadata:
                        raise ValueError('UNRESOLVED_DREQ: not present in pinned metadata')
                    if compound.split('.')[1]=='co2mass':
                        representation = config.get('carbon_context', {}).get('co2_representation')
                        if representation == 'nonuniform_diagnostic_tracer':
                            raise ValueError('NOT_APPLICABLE_NONUNIFORM_CO2: CMIP7 processing note requests mole fraction instead; prescribed-CO2 mass must not replace diagnostic tracer mass')
                        if representation != 'prescribed_uniform':
                            raise ValueError('UNRESOLVED_MAPPING: review co2_representation; prescribed-CO2 mass is not the prognostic tracer mass')
                    if compound in {r['compound_name'] for r in raw_rules if r.get('lr_group')=='co2'}:
                        raise ValueError('SUPERSEDED: use audited atmosphere-wide CO2 rules, not land-only flux')
                    one = dict(doc, rules=[copy.deepcopy(rule)])
                    if compound in vectors:
                        if identity['vector_frame']=='not_applicable':
                            raise ValueError('NOT_APPLICABLE_ATMOSPHERE_ONLY: FESOM vector product; this run has no ocean model')
                        if identity['vector_frame']=='unknown':
                            raise ValueError('UNRESOLVED_VECTOR_FRAME: verify installed FESOM binary or set vector_frame')
                        if identity['vector_frame']=='rotated':
                            vr, vd = vectors[compound]
                            r = one['rules'][0]
                            for k,v in vr.items():
                                if k.startswith('vector_') or k in ('alpha_euler','beta_euler','gamma_euler','pipelines'):
                                    r[k] = v
                            r['vector_partner_path'] = str(experiment/'outdata/fesom')
                            r['vector_partner_pattern'] = rep.add_year_to_pattern(r['vector_partner_pattern'],str(year))
                            r['vector_rotation'] = 'always'
                            hp = {p['name']:p for p in vd.get('pipelines',[])}
                            lp = {p['name']:p for p in one.get('pipelines',[])}
                            lp.update({n:hp[n] for n in r['pipelines'] if n in hp})
                            one['pipelines'] = remap_strings(list(lp.values()),replacements)
                    one = support_module('scientific_review').review_document(one, dict(identity,period=leg), config)
                    one = new_doc(one,config,year,compound)
                    support_module('grid_auxiliary').configure_grid_auxiliaries(one, config)
                    # No template's Levante experiment/grid path may survive.
                    if any(template_path_left(text, config, experiment, campaign) for text in strings(one)):
                        raise ValueError('UNRESOLVED_PATH: remaining Levante path in recipe')
                    if compound.split('.')[2].startswith('tclm-'):
                        prune_unused_inherited_basin_mask(one)
                        start, end = climatology_window(windows, year, years, config.get('decadal_window'))
                        sources = support_module('climatology_support').configure(one, start, end)
                        item.update(window_start=start, window_end=end)
                    elif frequency == 'dec':
                        decadal = support_module('decadal_support')
                        start, end = windows[year]
                        prune_unused_inherited_basin_mask(one)
                        sources = decadal.configure_decadal_doc(one, start, end, rep)
                        item.update(window_start=start, window_end=end)
                    else:
                        sources = dependencies(one, year, rep, dict(raw_config, experiment=str(experiment), leg=leg))
                        if rule.get('ocean_physics_operation'):
                            if 'grid_label' not in one['rules'][0]:
                                one['rules'][0]['grid_label'] = one['inherit']['grid_label']
                            spherical = module(RULES/'ocean_spherical.py', 'lr_ocean_spherical')
                            sources = set(sources)
                            spherical.configure(one, experiment, leg, config, sources)
                    support_module('oifs_namelist').check_pextra(one['rules'][0], identity)
                    scenario_inputs = support_module('oifs_namelist').configure_ghg_scenario(
                        one['rules'][0], one.get('inherit', {}), year, identity, config['ghg_dir'])
                    support_module('grid_auxiliary').apply_grid_metadata(one)
                    inputs = list(map(str, sources))
                    inputs += [str(p) for p in scenario_inputs if str(p) not in inputs]
                    inputs += [p for p in install_review_steps(one, year, experiment, leg, full_grid, campaign,
                                                               config, requested_land) if p not in inputs]
                    inputs += [p for p in install_exact_layer_bounds(one, config) if p not in inputs]
                    install_seaice_steps(one, config)
                    item.update(doc=one, inputs=inputs, status='READY')
                except (ValueError,KeyError,OSError) as e:
                    item.update(status='BLOCKED',reason=str(e))
                candidates[compound,year].append(item)
        raw.YEARS = [year]
        for original in raw_rules:
            compound = original['compound_name']
            if compound not in scope or compound in outside_window:
                continue
            if compound.split('.')[-2]=='fx' and year!=years.start:
                continue
            item = dict(route='raw',tier=original.get('lr_group','recom'),source=str(RULES/'raw_adapter.py'),
                        compound=compound,year=year)
            try:
                if original.get('lr_group') in ('recom', 'co2'):
                    if config.get('carbon_profile') != 'awiesm3-v3.5.1-cc-raw-v1':
                        raise ValueError('UNREVIEWED_CARBON_PROFILE: select the documented carbon_profile after checking source conventions')
                    if (original.get('lr_group') == 'co2' and compound.split('.')[1] != 'co2'
                            and config.get('carbon_context', {}).get('external_emissions_reader') is not False):
                        raise ValueError('UNRESOLVED_CARBON_FLUX: external emissions must be explicitly absent; other pathways need additional terms')
                if compound not in metadata:
                    raise ValueError('UNRESOLVED_DREQ: not present in pinned metadata')
                if original.get('lr_group') == 'requested_land':
                    group, r = requested_land.materialize(original, raw, grid, full_grid, config)
                else:
                    namelist = frozen_recom_namelist() if original.get('lr_recom_production') else None
                    group, r = raw.materialize(original, grid, namelist=namelist)
                if group == 'icebergs':
                    iceberg.validate_rule(r)
                if r.get('vector_partner_pattern'):
                    if identity['vector_frame']=='not_applicable':
                        raise ValueError('NOT_APPLICABLE_ATMOSPHERE_ONLY: FESOM vector product; this run has no ocean model')
                    if identity['vector_frame']=='unknown':
                        raise ValueError('UNRESOLVED_VECTOR_FRAME')
                    r['vector_rotation'] = 'always' if identity['vector_frame']=='rotated' else 'never'
                doc = {'general': {'name': 'full-lr', 'cmor_version':'CMIP7','mip':'CMIP'},
                       'inherit':dict(raw.PROFILE['defaults']), 'rules':[r],
                       'pipelines': [copy.deepcopy(p) for p in raw.PROFILE['pipelines'] if p['name'] in r['pipelines']]}
                doc = support_module('scientific_review').review_document(doc, dict(identity,period=leg), config)
                doc = new_doc(doc,config,year,compound)
                # Raw adapters use the same physical grids as the XML routes.
                # A global LPJG land subset must be expanded onto full TCO95.
                if r.get('grid_label', doc['inherit'].get('grid_label')) == 'gn':
                    realm = compound.split('.')[0]
                    doc['rules'][0]['grid_label'] = (
                        'g236' if realm in ('ocean','seaIce','ocnBgchem') else
                        'g235' if realm in ('land','landIce') else 'g271')
                is_lpj = any(str(p).endswith('.out') for p in r.get('lr_source_files', []))
                if is_lpj:
                    doc['inherit']['bounds_reference_file'] = str(full_grid)
                sources = set(r.get('lr_source_files',[])+r.get('vector_source_files',[])
                              +r.get('lr_auxiliary_files',[]))
                if is_lpj:
                    sources.add(str(full_grid))
                for term in r.get('lr_terms',[]):
                    sources.update(term['files'])
                if r.get('grid_file'):
                    sources.add(r['grid_file'])
                support_module('grid_auxiliary').apply_grid_metadata(doc)
                sources.update(install_review_steps(doc, year, experiment, leg, full_grid, campaign, config,
                                                    requested_land))
                install_seaice_steps(doc, config)
                item.update(tier=group,doc=doc,inputs=sorted(sources),status='READY')
            except (ValueError,KeyError,OSError) as e:
                item.update(status='BLOCKED',reason=str(e))
            candidates[compound,year].append(item)
    rows, tasks = [], []
    for compound in sorted(scope):
        frequency = compound.split('.')[-2]
        task_years = (sorted(windows) or [years.stop-1] if compound.split('.')[2].startswith('tclm-') else
                      [years.start] if frequency=='fx' else
                      sorted(windows) or [years.stop-1] if frequency=='dec' else years)
        for year in task_years:
            if compound in outside_window:
                multi_year = frequency == 'dec' or compound.split('.')[2].startswith('tclm-')
                reason = (REGIONAL_SUBSET if regional_subset(compound) else
                          f'BEFORE_FIRST_PUBLISHED_YEAR: the decade would reach back before '
                          f'{config.get("first_published_year")}, into spin-up'
                          if spin_up and multi_year else
                          'NOT_A_DECADE_END: an aligned decade is planned with the span that holds its last year'
                          if no_decade and (frequency == 'dec' or compound.split('.')[2].startswith('tclm-')) else
                          'OUTSIDE_PROCESSING_YEAR: requires a multi-year window')
                rows.append(dict(compound=compound, year=year, status='NOT_APPLICABLE',
                                 reason=reason, alternatives=[], selection=compound in selection))
                continue
            routes = candidates.get((compound,year),[])
            good = next((r for r in routes if r['status']=='READY'),None)
            gap = measure_grid_gap(compound, good, routes) if good else None
            if gap:
                good = None
            exclusion = (support_module('data_request_coverage').conditional_exclusion(
                compound, metadata, identity, config) if config.get('data_request_file') else None)
            if not exclusion and identity.get('atmosphere_only'):
                exclusion = atmosphere_only_exclusion(compound, good, routes, experiment, config)
            if exclusion:
                rows.append(dict(compound=compound, year=year, status='NOT_APPLICABLE',
                                 reason=exclusion, alternatives=[], selection=compound in selection))
                continue
            row = dict(compound=compound,year=year, status='READY' if good else 'BLOCKED',
                       reason='' if good else gap or ' | '.join(dict.fromkeys(r['reason'] for r in routes)) or policy.UNMAPPED,
                       alternatives=[{k:v for k,v in r.items() if k not in ('doc','inputs')} for r in routes],
                       selection=compound in selection)
            if not good:
                equivalent = policy.regional_global_alternative(compound, year, metadata, candidates)
                if equivalent:
                    row.update(equivalent_compound=equivalent, reason=(
                        'GLOBAL_EQUIVALENT_PLANNED: pinned DReq says to omit this regional '
                        f'duplicate when {equivalent} is produced; no separate product counted'))
                elif row['reason'] == policy.UNMAPPED:
                    category, row['reason'] = policy.unmapped_reason(compound, exclusions)
                    if category:
                        row['exclusion'] = category
            if good:
                good = add_grid_routes(good, routes)
                key = f'{year}__{compound}'
                good['doc']['inherit']['output_directory'] = str(campaign)
                target = campaign/'recipes'/f'{key}.yaml'
                if config.get('use_checkout_code'):
                    good['doc'] = remap_strings(good['doc'], [
                        (str(campaign/'reproduce/full_workflow'), str(ROOT)),
                        (f'script://{campaign}/reproduce/', f'script://{RULES}/')])
                good['doc'], good['inputs'] = leg_inputs.bind_task(good['doc'], good['inputs'])
                target.write_text(yaml.dump(good['doc'], Dumper=YAML_DUMPER, sort_keys=False))
                task = {k:v for k,v in good.items() if k not in ('doc','status')}
                task.update(key=key,recipe=str(target),recipe_sha256=digest(target),
                            input_state=file_state(good['inputs']))
                tasks.append(task)
                row.update(route=good['route'],tier=good['tier'],key=key)
                if 'window_start' in good:
                    row.update(window_start=good['window_start'], window_end=good['window_end'])
            rows.append(row)
    if config.get('explicit_south30'):
        support_module('explicit_south30').add_tasks(tasks, rows, campaign, digest)
    if leg_inputs.files:
        write(campaign/'reproduce/model_inputs.json', dict(experiment=str(experiment), period=period,
                                                         files=leg_inputs.files))
    return tasks, rows, len(full_compounds)


def plan(args, config):
    config = copy.deepcopy(config)
    repo = Path(config['repo'])
    head = subprocess.check_output(['git','-C',str(repo),'rev-parse','HEAD'],text=True).strip()
    if config.get('commit') and head != config['commit']:
        raise ValueError('pycmor revision changed; review rules before updating the configured commit')
    config['commit'] = head
    git_status = subprocess.check_output(['git','-C',str(repo),'status','--porcelain'],text=True)
    if git_status.strip() and not config.get('allow_dirty', False):
        raise ValueError('Checkout contains changes; review/commit them, or explicitly set allow_dirty=true for a fingerprinted development test')
    experiment = args.experiment.resolve(strict=True)
    result_root = Path(config['results']).resolve()
    # A leg without its run directory compares the experiment's copies of
    # static files; their digests are kept once per results root.
    support_module('leg_files').configure(result_root/'leg_file_digests.json')
    if result_root == repo or repo in result_root.parents or result_root in repo.parents:
        raise ValueError('Results must be outside the source repository and not its ancestor')
    if result_root == experiment or experiment in result_root.parents or result_root in experiment.parents:
        raise ValueError('Results must not overlap the source experiment')
    if config.get('data_root'):
        data_root = Path(config['data_root']).resolve()
        for protected in (repo, experiment, result_root):
            if data_root == protected or data_root in protected.parents or protected in data_root.parents:
                raise ValueError('The separate NetCDF root must be outside inputs, code and run records')
    selection = select_leg(experiment,args.leg)
    period = selection['period']
    legs = selection['legs']
    identity = identify_span(experiment,legs,config)
    overrides = config.get('metadata_overrides', {})
    if 'forcing_year' in overrides:
        support_module('oifs_namelist').check_ghg_forcing(identity, overrides['forcing_year'])
    expkey = re.sub('[^a-zA-Z0-9_.-]','_',experiment.name)+'__'+hashlib.sha256(str(experiment).encode()).hexdigest()[:8]
    campaign = Path(config['results'])/expkey/period
    campaign.mkdir(parents=True,exist_ok=True)
    with (campaign/'.plan.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        metadata_paths = [Path(config['metadata']), *sorted(Path(config['cv_dir']).rglob('*.json'))]
        archived = support_module('archived_context').load_context(experiment, period, config)
        if archived is not None:
            metadata_paths.extend([Path(archived['context_path']), Path(archived['original_plan'])])
            # This namelist is checked at planning and frozen in reproduction evidence.
            metadata_paths.extend(Path(v['path']) for k,v in archived['files'].items() if k != 'namelist.recom')
        if config.get('hr_reference_manifest'):
            metadata_paths.append(Path(config['hr_reference_manifest']))
        if config.get('data_request_file'):
            metadata_paths.append(Path(config['data_request_file']))
        if config.get('field_capacity_context'):
            context=Path(config['field_capacity_context'])
            evidence=read(context)
            metadata_paths.extend([context,Path(evidence['source_file']),Path(evidence['log_prefix_file'])])
        if config.get('geothermal_context'):
            evidence = Path(config['geothermal_context']['evidence_file'])
            metadata_paths.append(evidence)
            metadata_paths.extend(Path(v['path']) for v in read(evidence)['source_files'])
        if config.get('source_audit_report'):
            audit = read(config['source_audit_report'])
            if audit.get('leg') != period or Path(audit.get('experiment', '')) != experiment:
                raise ValueError('Source scientific audit does not describe this experiment and leg')
            if any(r['status'] in ('FAIL', 'ERROR') for r in audit['checks']):
                raise ValueError('Source scientific audit has failures/errors; review before planning')
            metadata_paths.append(Path(config['source_audit_report']))
        if config.get('cmip7_tables_path'):
            metadata_paths.extend(sorted(Path(config['cmip7_tables_path']).rglob('*.json')))
        for key in ('aicc_grid_config', 'aicc_vertical_config'):
            if config.get(key):
                metadata_paths.append(Path(config[key]))
        for key in ('esgvoc_home', 'qc_esgvoc_home'):
            if config.get(key):
                metadata_paths.extend(sorted(Path(config[key]).rglob('*.db')))
                metadata_paths.extend(sorted(Path(config[key]).rglob('*.active.json')))
        for path in config.get('native_io', {}).get('libraries', []):
            metadata_paths.append(Path(path))
        signature = dict(config=config, experiment=str(experiment), period=period, legs=legs,
                         source_files=code_manifest(repo),
                         metadata_files={str(p):digest(p) for p in metadata_paths},
                         driver_sha256=digest(__file__),identity=identity,
                         raw_rules_sha256=digest(RULES/'raw_adapter.py'),
                         helper_hashes={p.name:digest(p) for p in
                             (RULES/'extra_steps.py',RULES/'native_cli.py',RULES/'validate_product.py',
                              RULES/'iceberg_steps.py', RULES/'iceberg_validation.py')})
        if (campaign/'plan.json').exists():
            old = read(campaign/'plan.json')
            comparable = dict(old['signature']); comparable.pop('snapshot_files', None)
            if comparable != signature:
                raise ValueError('Existing campaign has different code/config; use --output-root for a separate result')
            verify_campaign(campaign)
            print(f'Reusing immutable plan: {campaign}',flush=True)
            return campaign
        for name in ('recipes','logs','status','report','reproduce','attempts','grids'):
            (campaign/name).mkdir(exist_ok=True)
        # Test metadata only unless an explicit reviewed metadata profile is supplied.
        if 'spinup' not in experiment.name.lower():
            required={'source_id','experiment_id','forcing_year'}
            if not required <= config.get('metadata_overrides',{}).keys():
                raise ValueError('For another experiment type, metadata_overrides must explicitly set source_id, experiment_id and forcing_year (null for historical)')
        if config.get('data_root'):
            final = Path(config['data_root'])/expkey/period/'MIP-DRS7'
            if final.is_dir() and any(final.iterdir()):
                raise ValueError(f'NetCDF destination already contains data: {final}')
            final.mkdir(parents=True, exist_ok=True)
            link = campaign/'MIP-DRS7'
            if not link.is_symlink():
                link.symlink_to(final, target_is_directory=True)
            if link.resolve() != final.resolve():
                raise ValueError(f'Run record points to another NetCDF destination: {link}')
        tasks, coverage, full_count = build_catalog(config,experiment,period,identity,campaign,legs)
        write(campaign/'tasks.json',tasks)
        write(campaign/'coverage.json',coverage)
        for p in (Path(__file__), Path(args.config), ROOT/'scripts/select_latest_completed.py', RULES/'native_cli.py',RULES/'extra_steps.py',RULES/'validate_product.py', RULES/'raw_adapter.py', RULES/'recom.yaml', RULES/'co2.yaml', RULES/'transit.yaml', RULES/'wave.yaml', RULES/'iceberg.yaml', RULES/'iceberg_steps.py', RULES/'iceberg_validation.py',
                  RULES/'requested_land.py', RULES/'requested_land_validation.py',
                  RULES/'ocean_validation.py', RULES/'ocean_spherical.py'):
            shutil.copy2(p,campaign/'reproduce'/p.name)
        if config.get('hr_reference_manifest'):
            shutil.copy2(config['hr_reference_manifest'], campaign/'reproduce/hr_reference_manifest.txt')
        shutil.copytree(ROOT, campaign/'reproduce/full_workflow',
                        ignore=shutil.ignore_patterns('__pycache__', '*.pyc', '*.pdf'))
        (campaign/'reproduce/git_status.txt').write_text(git_status)
        (campaign/'reproduce/git_diff.patch').write_text(subprocess.check_output(
            ['git','-C',str(repo),'diff','HEAD','--'], text=True))
        write(campaign/'reproduce/config_used.json',config)
        write(campaign/'reproduce/input_files.json',{p:s for t in tasks for p,s in t['input_state'].items()})
        deps = subprocess.check_output([config['python'],'-m','pip','freeze'],text=True)
        (campaign/'reproduce/dependencies.txt').write_text(deps)
        signature['snapshot_files'] = {str(p.relative_to(campaign)):digest(p)
            for p in sorted((campaign/'reproduce').rglob('*')) if p.is_file()}
        write(campaign/'plan.json',dict(signature=signature,selection=selection,created=stamp(),
              full_catalog_products=full_count,scope_products=len({r['compound'] for r in coverage}),
              tasks=len(tasks),publication_ready=False,command=sys.argv))
        report(campaign)
    return campaign


def files_by_recipe_grid(recipe, paths):
    """Keep each independently requested delivery grid and its time axis together."""
    rules = recipe.get('rules', [{}])
    if len(rules) == 1:
        return [(rules[0], paths)]
    by_label = {rule['grid_label']: [] for rule in rules}
    if len(by_label) != len(rules):
        raise ValueError('Multi-grid delivery requires unique grid labels')
    for path in paths:
        with netCDF4.Dataset(path) as ds:
            label = getattr(ds, 'grid_label', None)
        if label not in by_label or Path(path).parents[1].name != label:
            raise ValueError(f'{path}: unexpected output grid {label}')
        by_label[label].append(path)
    if not all(by_label.values()):
        raise ValueError('Missing requested output grid')
    return [(rule, by_label[rule['grid_label']]) for rule in rules]


def validate_output(task, recipe, output):
    files = sorted(Path(output).rglob('*.nc'))
    if not files:
        raise ValueError('Converter produced no NetCDF files')
    cfg = yaml.safe_load(Path(recipe).read_text())
    metadata = read(cfg['general']['CMIP7_DReq_metadata'])['Compound Name'][task['compound']]
    records = sum(validate_grid_output(task, cfg['inherit'], rule, grid_files, metadata)
                  for rule, grid_files in files_by_recipe_grid(cfg, files))
    return dict(files=[str(p) for p in files], records=records, output_state=file_state(files),
                independent_scientific_value_check='not yet performed for full-catalog route',
                publication_ready=False)


def validate_subdaily_point_times(task, rule, dates):
    """Compare the delivered point times to the primary model stream, including year boundaries."""
    chunks = []
    for path in map(Path, task['inputs']):
        if not any(path.parent == Path(spec['path']) and re.fullmatch(spec['pattern'], path.name)
                   for spec in rule['inputs']):
            continue
        header = nc_header(path)
        if rule['model_variable'] not in header['variables']:
            continue
        if rule.get('lr_wave_window_end'):
            # WAM stores window maxima at the midpoint; the product reports the window end.
            if not header.get('bounds'):
                raise ValueError(f'{path}: missing model time bounds for the wave maximum')
            chunks.append([end for _, end in header['bounds']])
        else:
            chunks.append(header['dates'])
    if not chunks or not all(chunks):
        raise ValueError(f"{task['compound']}: missing pinned primary time stream for {rule['model_variable']}")
    source = [date for chunk in sorted(chunks, key=lambda c: c[0]) for date in chunk]
    if source != sorted(set(source)):
        raise ValueError(f"{task['compound']}: duplicate or non-monotonic model point times")
    if len(source) > len(dates):
        # When sampling a faster stream, timeavg takes the first sample in each bin.
        hours = int(task['compound'].split('.')[-2][:-2])
        first = {}
        for date in source:
            first.setdefault((*date[:3], date[3] // hours), date)
        source = list(first.values())
    if len(source) != len(dates):
        raise ValueError(f"{task['compound']}: expected {len(source)} model point times, found {len(dates)}")
    for i, (actual, original) in enumerate(zip(dates, source)):
        if actual != original:
            raise ValueError(f"{task['compound']}: point time {i} differs from the model: {actual} vs {original}")


def validate_grid_output(task, expected, rule, files, metadata):
    from cf_units import Unit

    compound = task['compound']; name = compound.split('.')[1]; freq=compound.split('.')[-2]
    dates=[];calendar='standard';records=0
    for p in files:
        with netCDF4.Dataset(p) as ds:
            if name not in ds.variables:
                raise ValueError(f'{p}: requested variable {name} absent')
            if not getattr(ds[name],'units',None):
                raise ValueError(f'{p}: missing units')
            if Unit(ds[name].units) != Unit(metadata['units']):
                raise ValueError(f'{p}: units differ from pinned DReq')
            if metadata.get('standard_name') and getattr(ds[name], 'standard_name', '') != metadata['standard_name']:
                raise ValueError(f'{p}: standard_name differs from pinned DReq')
            label = rule.get('grid_label', expected.get('grid_label'))
            if compound.split('.')[-1] == 'glb' and '-hxy-' in compound:
                lat = next((ds[n] for n in ('latitude', 'lat') if n in ds.variables), None)
                lon = next((ds[n] for n in ('longitude', 'lon') if n in ds.variables), None)
                # g150 is the regular 1x1 degree grid the WAM sea points are delivered on,
                # not the native WAM point count in lr_grid_cells.
                required = {'g131':259200,'g150':64800,'g235':40320,'g236':220509,'g238':426403,
                            'g271':76800}.get(label, rule.get('lr_grid_cells'))
                if required:
                    cells = (lat.size * lon.size if lat is not None and lon is not None
                             and lat.dimensions != lon.dimensions else lat.size if lat is not None else 0)
                    if cells != required:
                        raise ValueError(f'{p}: {label} requires {required} cells; got {cells}')
            if freq == 'fx' and 'time' in ds.dimensions:
                raise ValueError(f'{p}: fixed field has a time dimension')
            dimensions = metadata.get('dimensions', '').split()
            for axis, aliases in [('longitude', ('longitude', 'lon')), ('latitude', ('latitude', 'lat'))]:
                if axis in dimensions and not any(n in ds.variables for n in aliases):
                    raise ValueError(f'{p}: missing {axis} coordinate')
            if 'olevel' in dimensions and not any(
                    getattr(c, 'standard_name', '') == 'depth' and c.ndim == 1
                    and c.dimensions[0] in ds[name].dimensions for c in ds.variables.values()):
                raise ValueError(f'{p}: missing ocean depth axis')
            for key in ('source_id','experiment_id'):
                if getattr(ds,key,None)!=expected[key]:
                    raise ValueError(f'{p}: incorrect {key}')
            if freq != 'fx':
                if 'time' not in ds.variables:
                    raise ValueError(f'{p}: missing time coordinate')
                t=ds['time'];calendar=getattr(t,'calendar','standard')
                decoded=netCDF4.num2date(t[:],t.units,calendar)
                dates += [support_module('input_streams').date_tuple(d) for d in decoded]
                records+=len(decoded)
    if compound.split('.')[2].startswith('tclm-'):
        support_module('climatology_support').validate(files, task['window_start'], task['window_end'])
    elif freq == 'dec':
        support_module('decadal_support').validate_decadal_output(
            files, task['window_start'], task['window_end'])
    elif freq!='fx':
        # State at the end of the model year: stamped on 1 January of the next one (F101).
        cover_dates(dates,task['year']+bool(rule.get('end_of_year_value')),freq,calendar)
        if freq in ('1hr', '3hr', '6hr') and compound.split('.')[2].startswith('tpt-'):
            validate_subdaily_point_times(task, dict(expected, **rule), dates)
        if rule.get('previous_year_input') and dates != [
                (task['year'], month, 1, 0, 0, 0) for month in range(1, 13)]:
            raise ValueError('Monthly point timestamps differ from the source month-start instants')
    return records


def add_grid_routes(good, routes):
    """Deliver a compound on every grid a recipe route converts it to, in one task.

    The request defines areacella as the area of any grid atmospheric
    variables are reported on: core_atm converts the native grid (g235),
    core_land the regular grid (g271). Other READY recipe routes on a grid not
    yet covered become extra rules of the chosen task; run_native_recipe then
    converts each grid and validate_output checks each one.
    """
    if good['route'] != 'cmip7xml':
        return good

    def label(doc):
        return doc['rules'][0].get('grid_label', doc['inherit'].get('grid_label'))

    labels, extra = [label(good['doc'])], []
    for route in routes:
        if route is good or route['status'] != 'READY' or route['route'] != 'cmip7xml':
            continue
        if label(route['doc']) not in labels:
            labels.append(label(route['doc']))
            extra.append(route)
    if not extra:
        return good
    rules, pipelines = [], {p['name']: p for p in good['doc'].get('pipelines', [])}
    for doc in [good['doc']] + [r['doc'] for r in extra]:
        rule = copy.deepcopy(doc['rules'][0])
        if not rule.get('pipelines'):
            raise ValueError('MULTI_GRID_ROUTE: each grid rule must name its pipelines')
        for key in ('grid_label', 'grid', 'grid_file'):
            if key not in rule and key in doc['inherit']:
                rule[key] = doc['inherit'][key]
        for pipeline in doc.get('pipelines', []):
            if pipeline['name'] in rule['pipelines'] and pipelines.setdefault(pipeline['name'], pipeline) != pipeline:
                raise ValueError(f"MULTI_GRID_ROUTE: pipeline {pipeline['name']} differs between grids")
        rules.append(rule)
    doc = dict(good['doc'], rules=rules, pipelines=list(pipelines.values()))
    inputs = list(dict.fromkeys(good['inputs'] + [i for r in extra for i in r['inputs']]))
    return dict(good, doc=doc, inputs=inputs, grid_routes=[dict(tier=r['tier'], source=r['source'],
                                                               grid_label=label(r['doc'])) for r in extra])


def template_path_left(text, config, experiment, campaign):
    """True if ``text`` still holds a path of the Levante recipe templates.

    The templates name Levante inputs (/work/ab..., /home/a/a270...); every one
    must be remapped to this run's configuration. On Levante the configured
    inputs live there as well, so the paths the configuration names (and the
    experiment and campaign) are taken out first; only what remains counts.
    """
    if '/work/ab' not in text and '/home/a/a270' not in text:
        return False
    roots = {str(experiment), str(campaign)}
    roots |= {v.rstrip('/') for v in config.values() if isinstance(v, str) and v.startswith('/')}
    for root in sorted(roots, key=len, reverse=True):
        text = text.replace(root, '')
    return '/work/ab' in text or '/home/a/a270' in text


AREACELLO = 'ocean.areacello.ti-u-hxy-u.fx.glb'
REGIONAL_SUBSET = ('NOT_DELIVERED_REGIONAL_SUBSET: a 30S-90S cut of a model grid has neither the cell count '
                   'nor the region of its grid label, and no subset grid is registered (decided 2026-12-11); '
                   'the global product is delivered where the request has one')


def regional_subset(compound):
    """True for a 30S-90S product on a cut of a model grid (``-hxy-``).

    DKRZ's QA (COORD011) rejects such a cut under its global grid label, and
    no 30S-90S part of a model grid is registered in EMD, nor will we register
    one. The DReq asks to omit the regional version where the global one is
    produced; the few without a global version (clt 1hr, the column integrals
    intdic, intdoc, intpbfe, intpbn, intpbsi, intpcalcite, intpoc) are not
    delivered either. Area means over the region (``-hm-``, the sos mean on
    the registered single 30S-90S cell g015) stay.
    """
    parts = compound.split('.')
    return len(parts) == 5 and parts[-1] == '30S-90S' and '-hxy-' in parts[2]


def measure_grid_gap(compound, good, routes):
    """Why areacello cannot be delivered on every grid that publishes it, else None.

    grid_auxiliary.LR_GRIDS points the products of g236, g238 and g150 at the
    areacello of their own grid. If one of those routes is blocked (no
    fesom.mesh.diag.nc in mesh_dir, say), delivering the others would leave
    that grid's cell_measures pointing at a file that does not exist, so the
    product is blocked as a whole, with the reason.
    """
    if compound != AREACELLO:
        return None
    grids = support_module('grid_auxiliary').LR_GRIDS
    wanted = {label for label, grid in grids.items() if grid['cell_measures'].get('area') == 'areacello'}
    merged = add_grid_routes(good, routes)
    have = {rule.get('grid_label', merged['doc']['inherit'].get('grid_label')) for rule in merged['doc']['rules']}
    missing = sorted(wanted - have)
    if not missing:
        return None
    why = ' | '.join(dict.fromkeys(r['reason'] for r in routes if r['status'] != 'READY'))
    return f'MISSING_MEASURE_GRID: areacello not READY on {", ".join(missing)}' + (f': {why}' if why else '')


def cli_recipes(recipe, path):
    """Give each requested grid one unambiguous upstream CMIP7 compound match."""
    rules = recipe['rules']
    if len(rules) == 1:
        return [path]
    labels = [rule.get('grid_label') for rule in rules]
    if (not rules or len({rule.get('compound_name') for rule in rules}) != 1
            or not all(isinstance(label, str) and re.fullmatch(r'g[0-9]{3}', label) for label in labels)
            or len(set(labels)) != len(labels)):
        raise ValueError('A multi-grid recipe needs one compound and distinct explicit output grids')
    paths = []
    for rule in rules:
        selected = dict(recipe, rules=[rule], inherit=dict(recipe['inherit']))
        for attribute in ('grid_label', 'grid', 'grid_file', 'nominal_resolution'):
            if attribute in rule:
                selected['inherit'][attribute] = rule[attribute]
        single = path.with_name(f'{path.stem}-{rule["grid_label"]}{path.suffix}')
        single.write_text(yaml.safe_dump(selected, sort_keys=False))
        paths.append(single)
    return paths


def run_native_recipe(recipe, path, python, launcher, scratch, env, log, timeout, runner=None):
    """Convert each requested grid in the same attempt, under one product deadline.

    ``runner`` (a native_zygote.ForkLauncher) forks the conversion from an
    interpreter that already imported pycmor instead of starting a new one.
    """
    deadline = time.monotonic() + timeout
    for single in cli_recipes(recipe, path):
        argv = [python, str(launcher), 'process', str(single)]
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(argv, timeout)
        print(f'Converting {single.name}', file=log, flush=True)
        if runner is None:
            result = subprocess.run(argv, env=env, cwd=scratch, stdout=log, stderr=subprocess.STDOUT,
                                    timeout=remaining)
        else:
            # The forked child appends to the log through its own descriptor.
            result = runner.run(argv, env, scratch, log.name, remaining)
            log.seek(0, os.SEEK_END)
        if result.returncode:
            return result
    return result


# Products converted before their QC runs. A product is only recorded once
# its QC ran, so a worker killed at its walltime loses at most these.
QC_BATCH_PRODUCTS = 20


class QCBatch:
    """Products of one worker whose QC is checked together after conversion.

    One checker call per product starts Python from the checker env and reads
    the esgvoc SQLite databases from Lustre every time, about 16,000 metadata
    operations; DKRZ phoned about that load (2026-12-07). The QC step of each
    product only repacks its files and leaves a note (PYCMOR_QC_DEFER_DIR);
    ``flush`` checks all notes in a few checker processes with esgvoc copied
    to node-local /tmp (pycmor.std_lib.qc.flush), then validates and promotes
    each product exactly as ``run_one`` does without a batch.
    """

    def __init__(self, campaign, config, shard):
        root = campaign/'qc_pending'
        root.mkdir(exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix=f'worker_{shard}_', dir=root))
        self.python = config.get('python', sys.executable)
        self.pending = []
        self.env = None

    def flush(self):
        if not self.pending:
            return
        with (self.directory/'flush.log').open('a') as log:
            try:
                subprocess.run([self.python, '-m', 'pycmor.std_lib.qc', 'flush', str(self.directory)],
                               env=self.env, stdout=log, stderr=subprocess.STDOUT, timeout=7200)
            except Exception as e:
                # The products' own checks then find their QC reports missing.
                print(f'batched QC failed: {e!r}', file=log, flush=True)
        pending, self.pending = self.pending, []
        for complete in pending:
            complete()

    def close(self):
        # The directory keeps flush.log, and the notes of products that could
        # not be checked.
        self.flush()


def run_one(campaign, task, config, runner=None, qc_later=None):
    """Convert, check and promote one product.

    With ``qc_later`` (a QCBatch) a converted product is validated only when
    the batch flushes. Southern subsets are always checked on their own.
    """
    if task['route'] == 'southern_subset':
        qc_later = None
    verify_campaign(campaign)
    if digest(task['recipe'])!=task['recipe_sha256']:
        raise ValueError('Recipe changed since planning')
    statusfile=campaign/'status'/f"{task['key']}.json"
    if statusfile.exists():
        old=read(statusfile)
        if old.get('status')=='PASS' and file_state(old['validation']['files'])==old['validation']['output_state']:
            if file_state(task['input_state'])!=task['input_state']:
                raise ValueError('Inputs changed since successful conversion')
            return
    if file_state(task['input_state'])!=task['input_state']:
        raise ValueError('Inputs changed since planning; no conversion of a live/changing archive')
    base=campaign/'attempts'/task['key']
    base.mkdir(parents=True,exist_ok=True)
    attempt=base/f'attempt_{len(list(base.glob("attempt_*")))+1:03d}'
    attempt.mkdir()
    recipe=yaml.safe_load(Path(task['recipe']).read_text())
    checkout = Path(config['repo'])/'awi-esm3-lr-variables/full'
    use_checkout = config.get('use_checkout_code', False)
    rules = checkout/'rules' if use_checkout else campaign/'reproduce'
    data_campaign = campaign
    data_attempt = attempt
    if config.get('data_root'):
        data_campaign = (campaign/'MIP-DRS7').resolve(strict=True).parent
        expected = Path(config['data_root']) / campaign.relative_to(config['results'])
        if data_campaign != expected:
            raise ValueError('NetCDF destination changed since planning')
        data_attempt = data_campaign/'.staging'/task['key']/attempt.name
        data_attempt.mkdir(parents=True, exist_ok=False)
        recipe['inherit']['qc_report_directory'] = str(attempt)
    recipe['inherit']['output_directory']=str(data_attempt)
    rp=attempt/'recipe.yaml';rp.write_text(yaml.safe_dump(recipe,sort_keys=False))
    scratch=attempt/'scratch';scratch.mkdir()
    env=dict(os.environ,PYTHONPATH=str(Path(config['repo'])/'src'),PYCMOR_HOME=config['repo'],
             OMP_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1',MKL_NUM_THREADS='1',
             NUMBA_NUM_THREADS='1',NUMEXPR_NUM_THREADS='1',
             PREFECT_HOME=str(scratch/'prefect'),XDG_CACHE_HOME=str(scratch/'cache'),
             ESGVOC_HOME=config['esgvoc_home'],
             TMPDIR=str(scratch),DASK_TEMPORARY_DIRECTORY=str(scratch),
             PYCMOR_WORKER_COMPUTE='off',
             PYCMOR_ESGVOC_PINNED='1',
             PREFECT_SERVER_ANALYTICS_ENABLED='false')
    if config.get('cmip7_tables_path'):
        env['CMIP7_TABLES_PATH'] = config['cmip7_tables_path']
    # Plans made before drs_version was required keep the date of the write.
    if config.get('drs_version'):
        env['PYCMOR_DRS_VERSION'] = config['drs_version']
    native = config.get('native_io', {})
    if native:
        env['HDF5_PLUGIN_PATH'] = native['plugin_path']
        env['LD_LIBRARY_PATH'] = ':'.join([
            str(Path(native['hdf5_prefix'])/'lib'),
            str(Path(native['netcdf_prefix'])/'lib'), env.get('LD_LIBRARY_PATH','')])
        env['PATH'] = str(Path(native['netcdf_prefix'])/'bin') + ':' + env.get('PATH','')
    env['PATH']=str(Path(config['python']).parent)+':'+env.get('PATH','')
    env.pop('PYTHONOPTIMIZE', None)
    if qc_later is not None:
        env['PYCMOR_QC_DEFER_DIR'] = str(qc_later.directory)
        qc_later.env = env
    result=dict(key=task['key'],started=stamp(),status='FAILED',output=str(attempt),publication_ready=False)
    try:
        with (attempt/'conversion.log').open('w') as log:
            if task['route'] == 'southern_subset':
                program = (checkout if use_checkout else campaign/'reproduce/full_workflow')/'scripts/explicit_south30.py'
                cp = subprocess.run([config['python'], str(program), str(campaign), task['key'], str(rp)],
                                    env=env, stdout=log, stderr=subprocess.STDOUT,
                                    timeout=config['product_timeout_seconds'])
            else:
                cp = run_native_recipe(recipe, rp, config['python'], rules/'native_cli.py',
                                       scratch, env, log, config['product_timeout_seconds'], runner)
        result['exit_code']=cp.returncode
        if cp.returncode:
            raise ValueError(f'pycmor exit {cp.returncode}; see {attempt}/conversion.log')
    except Exception as e:
        result['error']=str(e)
        finish_status(statusfile, task, result)
        return

    def complete():
        try:
            validation=validate_output(task,rp,data_attempt)
            checks = support_module('supervisor_output')
            validation['formal_qc_reports'] = checks.verify_qc(
                validation['files'], attempt, recipe['inherit']['qc_tests'])
            validation['supervisor_source_check'] = checks.source_check(
                task, recipe, validation['files'])
            if task['route'] == 'southern_subset':
                audit = read(attempt/'source_validation.json')
                if not audit.get('compared_samples'):
                    raise ValueError('Missing comparison with checked global data')
                validation['independent_source_check'] = audit
                validation['independent_scientific_value_check'] = 'passed comparison with checked global product'
            elif task['route']=='raw' or recipe['rules'][0].get('ocean_physics_operation'):
                # Existing independent source-value audit, including the seven repairs.
                with (attempt/'source_validation.log').open('w') as log:
                    cp=subprocess.run([config['python'],str(rules/'validate_product.py'),
                         str(rp),str(attempt/'source_validation.json')],env=env,stdout=log,stderr=subprocess.STDOUT,
                         timeout=config.get('validation_timeout_seconds',1800))
                if cp.returncode:
                    raise ValueError('Independent raw-value validation failed')
                source_audit = read(attempt/'source_validation.json')
                validation['independent_source_check'] = source_audit
                validation['independent_scientific_value_check'] = (
                    'passed sampled raw-value comparison' if source_audit.get('compared_samples',0) > 0
                    else 'not performed: no independent source values compared')
            if file_state(task['input_state'])!=task['input_state']:
                raise ValueError('Source changed during conversion')
            validation = support_module('output_layout').promote(
                campaign, attempt, validation, staging=data_attempt, destination=data_campaign)
            if data_attempt != attempt:
                # Other workers may still hold output in the same staging parent.
                for directory in (data_attempt, data_attempt.parent, data_attempt.parent.parent):
                    try:
                        directory.rmdir()
                    except OSError:
                        break
            result.update(status='PASS',validation=validation,
                          data_directory=str(data_campaign/'MIP-DRS7'))
        except Exception as e:
            result['error']=str(e)
        finish_status(statusfile, task, result)

    if qc_later is None:
        complete()
    else:
        qc_later.pending.append(complete)


def finish_status(statusfile, task, result):
    result['finished']=stamp()
    write(statusfile,result)
    print(task['key'], result['status'], result.get('error',''), flush=True)


def native_runner(config):
    """One preloaded pycmor interpreter per worker process when products are batched."""
    if config.get('batch_products', 1) > 1:
        return support_module('native_zygote').ForkLauncher()
    return contextlib.nullcontext()


def plan_task_batches(tasks, config, history_sources=(), done=()):
    """Pack task indices into array tasks, longest expected group first."""
    batches = support_module('task_batches')
    history = batches.load_history([*config.get('batch_cost_history', []), *history_sources])
    costs = [(i, 1.0 if task['key'] in done else batches.cost(task, history)) for i, task in enumerate(tasks)]
    max_products, seconds = config.get('batch_products', 1), config.get('batch_target_seconds', 300)
    dependents = [(task['regional_source_key'], i) for i, task in enumerate(tasks)
                  if task.get('regional_source_key')]
    if not dependents:
        return batches.plan_batches(costs, max_products, seconds)
    indices = {task['key']: i for i, task in enumerate(tasks)}
    families = defaultdict(list)
    for parent, i in dependents:
        if parent not in indices:
            raise ValueError(f'Regional subset needs its global product: {parent}')
        families[indices[parent]].append(i)
    pairs = [[i, *children] for i, children in families.items()]
    paired = {i for pair in pairs for i in pair}
    groups = batches.plan_batches([(i, cost) for i, cost in costs if i not in paired], max_products, seconds)
    weights = dict(costs)
    groups.extend((pair, sum(weights[i] for i in pair)) for pair in pairs)
    return sorted(groups, key=lambda group: -group[1])


def product_memory(compound, config):
    """Slurm memory of a product: the first ``product_memory`` pattern it matches, else ``memory``."""
    for pattern, memory in config.get('product_memory', {}).items():
        if fnmatch.fnmatchcase(compound, pattern):
            return memory
    return config.get('memory')


def memory_bytes(memory):
    number, unit = re.fullmatch(r'(\d+)([KMGT]?)', memory).groups()
    return int(number) * 1024 ** ' KMGT'.index(unit or 'M')


def batched_submission(tasks, config):
    """Array elements are packed groups (worker_batches.json / batches.json), not shards."""
    return (config.get('batch_products', 1) > 1 or bool(config.get('product_memory'))
            or any(t.get('regional_source_key') for t in tasks))


def lane_config(config, lanes):
    """Packing for array tasks that convert ``lanes`` products at once: that many times the work."""
    if lanes <= 1:
        return config
    return dict(config, batch_products=config.get('batch_products', 1) * lanes,
                batch_target_seconds=config.get('batch_target_seconds', 300) * lanes)


def packed_arrays(tasks, config, history_sources=(), done=(), lanes=1):
    """Pack tasks into array groups, one Slurm array per memory size.

    Returns ``(groups, arrays)``: groups as :func:`plan_task_batches` gives them,
    with indices into ``tasks``, largest memory first; arrays as
    ``[(memory, first group, last group)]``. A regional subset runs with its
    global product, so both take the larger of their two sizes. With
    ``lanes`` above one, the groups of the default size (``memory``) hold that
    many times the work, for array tasks that convert ``lanes`` products at once.
    """
    if not config.get('product_memory'):
        groups = plan_task_batches(tasks, lane_config(config, lanes), history_sources, done)
        return groups, [(config.get('memory'), 0, len(groups) - 1)]
    memory = [product_memory(t['compound'], config) for t in tasks]
    keys = {t['key']: i for i, t in enumerate(tasks)}
    for i, task in enumerate(tasks):
        parent = keys.get(task.get('regional_source_key'))
        if parent is not None:
            memory[i] = memory[parent] = max(memory[i], memory[parent], key=memory_bytes)
    classes = defaultdict(list)
    for i, size in enumerate(memory):
        classes[size].append(i)
    groups, arrays = [], []
    for size in sorted(classes, key=memory_bytes, reverse=True):
        indices = classes[size]
        sized = lane_config(config, lanes) if size == config.get('memory') else config
        part = plan_task_batches([tasks[i] for i in indices], sized, history_sources, done)
        first = len(groups)
        groups += [([indices[j] for j in items], seconds) for items, seconds in part]
        arrays.append((size, first, len(groups) - 1))
    return groups, arrays


def task_status(campaign, task):
    path = campaign/'status'/f"{task['key']}.json"
    return read(path).get('status') if path.is_file() else 'MISSING'


def run_lanes(campaign, shard, shards, lanes, tasks):
    """Convert the products of one array task in ``lanes`` worker processes at once.

    On a shared partition the memory request decides the cores a job holds,
    and one product uses about one core: an 8G worker held 10 cores and used
    one (esm-hist 1960s: 1938 core-hours billed, 106 CPU-hours used). Each
    lane is a worker of its own (``--lane``) with its share of the products,
    its own preloaded interpreter and its own QC batch.
    """
    command = [sys.executable, str(Path(__file__).resolve()), '--worker', str(campaign),
               '--shards', str(shards), '--batched']
    children = [subprocess.Popen([*command, '--lane', str(lane)]) for lane in range(lanes)]
    for lane, child in enumerate(children):
        code = child.wait()
        if code not in (0, 1):
            print(f'array task {shard} lane {lane} exited with {code}', flush=True)
    return int(any(task_status(campaign, t) != 'PASS' for t in tasks))


def work(campaign, shard, shards, batched=False, lane=None):
    config=verify_campaign(campaign)
    if (campaign/'publish_plan.json').is_file():
        # The files have left staging; converting again would write them a second time.
        raise ValueError(f'This span is published, or being published: {campaign}')
    tasks=read(campaign/'tasks.json')
    lanes=1
    if batched:
        layout=read(campaign/'worker_batches.json')
        tasks=[tasks[i] for i in layout['groups'][shard]]
        lanes=next((a.get('lanes',1) for a in layout.get('arrays',[]) if a['first']<=shard<=a['last']),1)
    else:
        tasks=tasks[shard::shards]
    # A regional subset waits for its global product, so their group runs in one lane.
    if any(t.get('route') == 'southern_subset' or t.get('regional_source_key') for t in tasks):
        lanes=1
    lanes=max(1,min(lanes,len(tasks)))
    if lanes>1 and lane is None:
        return run_lanes(campaign,shard,shards,lanes,tasks)
    if lane is not None:
        tasks=tasks[lane::lanes]
    name=shard if lane is None else f'{shard}.{lane}'
    with (campaign/f'.worker_{name}.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        # A batch of one only adds a Python start for the flush.
        qc = QCBatch(campaign, config, name) if len(tasks) > 1 and config.get('qc_batch', True) else None
        with native_runner(config) as runner:
            for task in tasks:
                try:
                    if qc is not None and (task.get('route') == 'southern_subset' or task.get('regional_source_key')):
                        # A subset needs its global product validated first.
                        qc.flush()
                    run_one(campaign,task,config,runner,qc)
                    if qc is not None and len(qc.pending) >= QC_BATCH_PRODUCTS:
                        qc.flush()
                except Exception as e:
                    write(campaign/'status'/f"{task['key']}.json",dict(status='FAILED',error=str(e),key=task['key']))
                    print(task['key'],'FAILED',e,flush=True)
            if qc is not None:
                qc.close()
    return int(any(task_status(campaign,t)!='PASS' for t in tasks))


def report(campaign):
    rows=read(campaign/'coverage.json')
    for r in rows:
        r.pop('alternatives',None)
        if r['status']=='READY':
            status=campaign/'status'/f"{r['key']}.json"
            info=read(status) if status.exists() else {}
            r['status']=info.get('status','PENDING')
            r['reason']=info.get('error','')
            r['output']=info.get('data_directory',info.get('output',''))
            if r['status']=='PASS':
                try:
                    validation=info['validation']
                    if not validation['files'] or file_state(validation['files'])!=validation['output_state']:
                        raise ValueError('Validated output is missing or changed')
                except (KeyError, OSError, ValueError) as error:
                    r.update(status='FAILED',reason=f'Output verification: {error}')
    target=campaign/'report';target.mkdir(exist_ok=True)
    fields=['compound','year','window_start','window_end','status','reason','route','tier','output',
            'equivalent_compound','equivalent_status','selection','exclusion']
    indexed = {(r['compound'], r['year']): r for r in rows}
    for r in rows:
        if r.get('equivalent_compound'):
            r['equivalent_status'] = indexed.get((r['equivalent_compound'], r['year']), {}).get('status', 'MISSING')
    with (target/'products.csv').open('w') as f:
        writer=csv.DictWriter(f,fieldnames=fields,extrasaction='ignore');writer.writeheader();writer.writerows(rows)
    counts=Counter(r['status'] for r in rows)
    inventory=defaultdict(list)
    for r in rows:
        inventory[r['compound']].append(r)
    with (target/'variable_inventory.csv').open('w') as stream:
        writer=csv.DictWriter(stream,fieldnames=['component','variable','compound',
            'frequency','first_year','last_year','pass','pending','failed','blocked'])
        writer.writeheader()
        for compound, entries in sorted(inventory.items()):
            parts=compound.split('.')
            states=Counter(r['status'] for r in entries)
            writer.writerow(dict(component=parts[0],variable=parts[1] if len(parts)>1 else compound,
                compound=compound,frequency=parts[-2] if len(parts)>2 else '',
                first_year=min(r.get('window_start', r['year']) for r in entries),
                last_year=max(r.get('window_end', r['year']) for r in entries),
                **{s.lower():states[s] for s in ('PASS','PENDING','FAILED','BLOCKED')}))
    state='COMPLETE' if counts and set(counts)=={'PASS'} else 'INCOMPLETE'
    realm_counts = {}
    for realm in sorted({c.split('.')[0] for c in inventory}):
        products = {c: entries for c, entries in inventory.items() if c.split('.')[0] == realm}
        realm_counts[realm] = dict(
            requested_products=len(products),
            variable_names=len({c.split('.')[1] if '.' in c else c for c in products}),
            products_with_ready_tasks=sum(any(r['status'] in ('PASS','PENDING','FAILED') for r in rr) for rr in products.values()),
            wholly_blocked_products=sum(all(r['status'] == 'BLOCKED' for r in rr) for rr in products.values()),
            complete_products=sum(all(r['status'] == 'PASS' for r in rr) for rr in products.values()),
            products_with_failures=sum(any(r['status'] == 'FAILED' for r in rr) for rr in products.values()))
    validated_files = set()
    passed_keys={r.get('key') for r in rows if r['status']=='PASS'}
    for path in (campaign/'status').glob('*.json'):
        record = read(path)
        if record.get('status') == 'PASS' and record.get('key') in passed_keys:
            validated_files.update(record.get('validation', {}).get('files', []))
    conversion_state=('FAILED' if counts.get('FAILED') else 'PENDING' if counts.get('PENDING')
                      else 'COMPLETE' if counts.get('PASS') else 'NO_EXECUTABLE_TASKS')
    # Products without a rule and without a reviewed reason (config/exclusions.yaml).
    unmapped=sorted(c for c,entries in inventory.items() if any(r.get('reason','').startswith('UNMAPPED') for r in entries))
    selected={c:entries for c,entries in inventory.items() if any(r.get('selection') for r in entries)}
    write(target/'summary.json',dict(status=state,counts=dict(counts),updated=stamp(),
          conversion_status=conversion_state,requested_scope_status=state,
          realms=realm_counts,validated_physical_netcdf_files=len(validated_files),
          distinct_products=len(inventory),
          distinct_variable_names=len({k.split('.')[1] if '.' in k else k for k in inventory}),
          selected_products=len(selected),
          selected_counts=dict(Counter(r['status'] for entries in selected.values() for r in entries)),
          excluded_products=dict(Counter(next(r['exclusion'] for r in entries if r.get('exclusion'))
                                         for entries in inventory.values() if any(r.get('exclusion') for r in entries))),
          unmapped_without_reason=len(unmapped),unmapped_without_reason_products=unmapped,
          counts_unit='annual/fixed/decadal task records, not variable names or NetCDF files',
          publication_ready=False,qc='Requested checker reports required per file; findings retained; metadata not approved'))
    (target/'STATUS.txt').write_text(f"Requested scope: {state}\nConversion tasks: {conversion_state}\n{dict(counts)}\nSee coverage.json for the requested scope.\n"
        f"Selected products (April selection and REcoM/CO2/iceberg lists): {len(selected)}\n"
        f"UNMAPPED without a reviewed reason (config/exclusions.yaml): {len(unmapped)} products\n"
        'BLOCKED is not success. See products.csv for every missing input, unmapped rule and deferred decade.\n'
        'PASS means conversion and stated checks, not publication QC. Full-catalog scientific value audits remain necessary.\n'
        'No raw model output may be deleted based on this status.\n')
    if (campaign/'plan.json').is_file():
        config = read(campaign/'plan.json')['signature']['config']
        support_module('hr_reference').write_report(campaign, config, rows)
        support_module('data_request_coverage').write_report(campaign, config, rows)
        if config.get('scientific_profile'):
            support_module('scientific_review').write_report(campaign, rows)
    print(state,dict(counts),str(target/'products.csv'),flush=True)
    return 0 if conversion_state=='COMPLETE' else (1 if counts.get('FAILED') or counts.get('PENDING') else 3)


def report_and_publish(campaign):
    """The report, then the move into the ESGF buffer when the config asks for it and every task passed."""
    campaign=Path(campaign)
    settings=read(campaign/'plan.json')['signature']['config'].get('publish') if (campaign/'plan.json').is_file() else None
    if not settings:
        return report(campaign)
    module_=support_module('publish_span')
    if module_.is_published(campaign):
        # The report checks the files in staging, which are gone by now.
        print(f'Already published: {campaign}',flush=True)
        return 0
    if not (campaign/module_.PLAN).is_file():
        code=report(campaign)
        state=read(campaign/'report/summary.json')['conversion_status']
        if state!='COMPLETE':
            print(f'NOT PUBLISHED: conversion is {state}; nothing was moved',flush=True)
            return code or 1
    files=set()
    for path in (campaign/'status').glob('*.json'):
        record=read(path)
        if record.get('status')=='PASS':
            files.update(record.get('validation',{}).get('files',[]))
    count=module_.publish(campaign,settings,files)
    print(f"PUBLISHED {count} files into {settings['root']}",flush=True)
    return 0


def light_job(config):
    """Slurm size of the planner, validation gate and report jobs."""
    return dict(memory=config.get('planner_memory', '12G'), cpus=config.get('planner_cpus', 4))


def batch(config, command, logfile, name, extra=(), memory=None, cpus=1, account=None):
    """Submit one job (or array); ``memory`` and ``cpus`` default to a conversion worker.

    ``account`` defaults to ESM_ACCOUNT, then to the configured account.
    """
    account = account or os.environ.get('ESM_ACCOUNT') or config.get('account')
    if not account or not config.get('partition'):
        raise ValueError('Set account (or ESM_ACCOUNT) and partition in the site configuration before submission')
    environment={key:'1' for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS',
                                    'NUMBA_NUM_THREADS','NUMEXPR_NUM_THREADS')}
    if config.get('repo'):
        environment['PYTHONPATH']=str(Path(config['repo'])/'src')+':'+str(Path(config['repo'])/'awi-esm3-lr-variables/full/scripts')
    native=config.get('native_io',{})
    if native:
        environment['HDF5_PLUGIN_PATH']=native['plugin_path']
        environment['LD_LIBRARY_PATH']=':'.join([str(Path(native['hdf5_prefix'])/'lib'),
            str(Path(native['netcdf_prefix'])/'lib'),os.environ.get('LD_LIBRARY_PATH','')])
    command=shlex.join(['env',*[f'{k}={v}' for k,v in environment.items()]])+' '+command
    argv=['sbatch','--parsable',f'--account={account}',
          f"--partition={config['partition']}",
          '--nodes=1','--ntasks=1',f'--cpus-per-task={cpus}',f"--mem={memory or config['memory']}",
          f"--time={config['walltime']}",f'--job-name={name}',f'--output={logfile}',
          *([f"--qos={config['qos']}"] if config.get('qos') else []),
          *([f"--comment={config['slurm_comment']}"] if config.get('slurm_comment') else []),
          *extra,'--wrap',command]
    return subprocess.check_output(argv,text=True).strip().split(';')[0]


# Levante: at most 1000 queued or running jobs per user and account
# (AssocMaxSubmitJobLimit), every array element counting as one job.
SUBMIT_LIMIT = 1000
# Room kept free for planners, tests and gates other spans submit meanwhile.
SUBMIT_MARGIN = 10


@contextlib.contextmanager
def submission_lock(config):
    """Hold the lock that all spans of this user share while they count free job slots and submit.

    Spans that finish their validation together would otherwise count the same
    free slots and exceed the limit half way through their arrays. The file is
    ``submit_lock`` of the config, by default one in the home directory: the
    limit counts per user, not per campaign.
    """
    path = Path(config.get('submit_lock') or '~/.cache/pycmor-submit.lock').expanduser()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def queued_elements(account):
    """Jobs and array elements this user has queued or running on ``account``."""
    command = ['squeue', '-h', '-r', '-u', os.environ.get('USER', ''), '-A', account, '-o', '%i']
    for attempt in range(3):
        try:
            return len(subprocess.run(command, capture_output=True, text=True, check=True).stdout.split())
        except subprocess.CalledProcessError:
            if attempt == 2:
                raise
            time.sleep(30)


def place_jobs(sizes, config):
    """Choose an account for each job of ``sizes`` (array elements), or None if one does not fit.

    ESM_ACCOUNT (or ``account``) is tried first, then ``accounts`` in order.
    Returns ``(placement, room)`` with the room each account had before.
    """
    first = os.environ.get('ESM_ACCOUNT') or config.get('account')
    accounts = list(dict.fromkeys([first, *config.get('accounts', [])]))
    limit = config.get('submit_limit', SUBMIT_LIMIT) - SUBMIT_MARGIN
    if max(sizes) > limit:
        raise ValueError(f'An array of {max(sizes)} elements exceeds the per-account submit limit; '
                         'raise batch_products so fewer, longer array tasks hold the work')
    room = {account: limit - queued_elements(account) for account in accounts}
    left, placement = dict(room), []
    for size in sizes:
        account = next((a for a in accounts if left[a] >= size), None)
        if account is None:
            return None, room
        left[account] -= size
        placement.append(account)
    return placement, room


def submit_workers(campaign, config, retry=False):
    """Submit the conversion arrays and their report job, all of them or none.

    Every array and the report job get an account with room before the first
    is submitted: an array rejected after its siblings went in used to leave
    the span half submitted with no marker. Without room on any account a
    small job tries again ``submit_retry_minutes`` later (default 30). The
    room is counted and used under ``submission_lock``, one span at a time.
    """
    marker=campaign/'submission.json'
    with (campaign/'.submit.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if marker.exists():
            if retry:
                print(f'Already submitted: {marker}',flush=True)
                return 0
            raise ValueError(f'Already submitted: {marker}; use --run to resume serially after checking jobs have finished')
        tasks=read(campaign/'tasks.json')
        shards=min(config['shards'],len(tasks))
        if not shards:
            report(campaign);raise ValueError('No supported products; no empty job submitted')
        extra=[]
        arrays=[(config.get('memory'),0,shards-1)]
        if batched_submission(tasks,config):
            # Products already converted (e.g. by the validation array) only need their skip check.
            done={t['key'] for t in tasks if (campaign/'status'/f"{t['key']}.json").is_file()
                  and read(campaign/'status'/f"{t['key']}.json").get('status')=='PASS'}
            lanes=config.get('worker_lanes',1)
            groups,arrays=packed_arrays(tasks,config,[campaign],done,lanes=lanes)
            write(campaign/'worker_batches.json',dict(support_module('task_batches').describe(groups),
                  arrays=[dict(memory=m,first=a,last=b,lanes=lanes if m==config.get('memory') else 1)
                          for m,a,b in arrays]))
            shards=len(groups);extra=['--batched']
        driver = (Path(config['repo'])/'awi-esm3-lr-variables/full/scripts/full_cmorization.py'
                  if config.get('use_checkout_code') else campaign/'reproduce/full_cmorization.py')
        sizes=[last-first+1 for _,first,last in arrays]+[1]
        with submission_lock(config):
            placement,room=place_jobs(sizes,config)
            if placement is None:
                account=next((a for a,n in room.items() if n>=1),None)
                if account is None:
                    raise ValueError(f'No account has room for {sum(sizes)} jobs or a retry: {room}')
                minutes=config.get('submit_retry_minutes',30)
                cmd=shlex.join([config['python'],str(driver),'--submit-workers',str(campaign)])
                job=batch(config,cmd,campaign/'logs/submit-%j.log','cmor-submit',[f'--begin=now+{minutes}minutes'],
                          account=account,**light_job(config))
                write(campaign/'submission_wait.json',dict(retry=job,account=account,arrays=sizes[:-1],
                                                          room=room,checked=stamp()))
                print(f'No account has room for arrays of {sizes[:-1]} elements ({room}); retry job {job} in {minutes} min',
                      flush=True)
                return 0
            cmd=shlex.join([config['python'],str(driver),'--worker',str(campaign),'--shards',str(shards),*extra])
            jobs=[batch(config,cmd,campaign/'logs/worker-%A_%a.log','cmor-full',
                        [f'--array={first}-{last}%{config["concurrency"]}'],memory=memory,account=account)
                  for (memory,first,last),account in zip(arrays,placement)]
            job=':'.join(jobs)
            # Record the worker submission even if report-job submission fails.
            write(marker,dict(workers=job,report=None,submitted=stamp(),
                              worker_arrays=[dict(job=j,memory=m,first=a,last=b,account=acc)
                                             for j,(m,a,b),acc in zip(jobs,arrays,placement)]))
            cmd=shlex.join([config['python'],str(driver),'--report',str(campaign)])
            rep=batch(config,cmd,campaign/'logs/report-%j.log','cmor-report',
                      [f'--dependency=afterany:{job}',
                       *(['--mail-type=FAIL',f"--mail-user={config['mail']}"] if config.get('mail') else [])],
                      account=placement[-1],**light_job(config))
            write(marker,dict(read(marker),report=rep))
        print(f'Workers {job}; report {rep}; results {campaign}',flush=True)
        return 0


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('experiment',type=Path,nargs='?')
    p.add_argument('--years','--leg',dest='leg',
                   help='latest, or any span of whole years: YYYY-YYYY or YYYY0101-YYYY1231, one leg or several '
                        '(defaults to config.leg, then latest)')
    p.add_argument('--config',type=Path,default=os.environ.get('PYCMOR_LR_CONFIG'))
    p.add_argument('--output-root',type=Path)
    mode=p.add_mutually_exclusive_group()
    mode.add_argument('--check',action='store_true',help='Prepare full inventory; no conversion and no submission')
    mode.add_argument('--run',action='store_true',help='Synchronous execution inside an allocated postprocessing job')
    mode.add_argument('--submit',action='store_true',help='Submit planning and conversion jobs (default)')
    mode.add_argument('--prefetch-only',action='store_true',
                      help='Fill the input header cache for --years ahead of planning; nothing else')
    p.add_argument('--dependency',help='Slurm dependency for planner, e.g. afterok:MERGE_JOB_ID')
    p.add_argument('--plan-and-submit',action='store_true',help=argparse.SUPPRESS)
    p.add_argument('--worker',type=Path,help=argparse.SUPPRESS)
    p.add_argument('--report',type=Path,help=argparse.SUPPRESS)
    p.add_argument('--submit-workers',type=Path,help=argparse.SUPPRESS)
    p.add_argument('--shards',type=int,default=1,help=argparse.SUPPRESS)
    p.add_argument('--batched',action='store_true',help=argparse.SUPPRESS)
    p.add_argument('--lane',type=int,help=argparse.SUPPRESS)
    a=p.parse_args()
    if a.worker:
        return work(a.worker,int(os.environ.get('SLURM_ARRAY_TASK_ID',0)),a.shards,a.batched,a.lane)
    if a.report:
        return report_and_publish(a.report)
    if a.submit_workers:
        return submit_workers(a.submit_workers,verify_campaign(a.submit_workers),retry=True)
    config=load_config(a.config)
    a.config=Path(a.config).expanduser().resolve()
    if not a.experiment:
        if config.get('experiment'):
            a.experiment=Path(config['experiment'])
        else:
            p.error('experiment directory is required as argument or config.experiment')
    a.leg = a.leg or config.get('leg','latest')
    if a.output_root:
        config['results']=str(a.output_root.resolve())
    output = Path(config['results'])
    if output == REPO or REPO in output.parents or output in REPO.parents:
        raise ValueError('Results must be outside the source repository and not its ancestor')
    if a.prefetch_only:
        return prefetch_only(a.experiment, a.leg, config)
    if a.check or a.run or a.plan_and_submit:
        if a.run and not os.environ.get('SLURM_JOB_ID'):
            raise ValueError('--run requires a Slurm allocation; use default submission on a login node')
        campaign=plan(a,config)
        if a.run:
            work(campaign,0,1);return report_and_publish(campaign)
        if a.plan_and_submit:
            submit_workers(campaign,config)
        print('Campaign:',campaign,flush=True)
        return 0
    logs=Path(config['results'])/'submission_logs';logs.mkdir(parents=True,exist_ok=True)
    cmd=[config['python'],str(Path(__file__).resolve()),str(a.experiment.resolve()),
         '--leg',a.leg,'--config',str(a.config.resolve()),'--plan-and-submit']
    if a.output_root:cmd += ['--output-root',str(a.output_root.resolve())]
    extra=[f'--dependency={a.dependency}'] if a.dependency else []
    job=batch(config,shlex.join(cmd),logs/'plan-%j.log','cmor-plan',extra,**light_job(config))
    print(f'Planner job {job}; log {logs}/plan-{job}.log. Submission is not completion.')
    return 0


if __name__=='__main__':
    try:
        raise SystemExit(main())
    except (ValueError,RuntimeError,OSError,subprocess.SubprocessError) as error:
        print('ERROR:',error,file=sys.stderr)
        raise SystemExit(2)
