"""Move a finished span from staging into the ESGF buffer, as the last step of its report job.

Config block (without it nothing is published)::

    "publish": {"root": "/work/ik1017/ESGF_Buff/CMIP7",
                "fx_year": 1850,
                "replace": false,
                "withdrawn": "/work/ik1017/ESGF_Buff/CMIP7/CMIP/AWI/.withdrawn_YYYYMMDD"}

``root`` takes the place of MIP-DRS7/CMIP7 in every path. ``fx_year`` names the
year whose span delivers the fixed (fx) files: every span writes them to the
same path, and rootd follows the vegetation of the span's first year. The other
spans leave their fx copies in staging.

``replace`` false is a new dataset: a file that exists already in ``root``
stops the span. ``replace`` true is a rerun: every file must replace one at
exactly its path, and the old one moves to the same path under ``withdrawn``.

Everything is checked before the first file moves, so a problem leaves the
buffer as it was. Moves are renames; staging has to be in the same Lustre
project as ``root``. ``publish_plan.json`` is written first and
``published.json`` last; a job that dies in between is resumed by running the
report again.
"""
import fcntl
import json
import os
from pathlib import Path

PLAN, DONE = 'publish_plan.json', 'published.json'


def check_config(settings, base=None):
    """The validated ``publish`` block of a config, with absolute paths."""
    if settings is None:
        return None
    if not isinstance(settings, dict) or set(settings) - {'root', 'fx_year', 'replace', 'withdrawn'}:
        raise ValueError('publish must hold root, fx_year and optionally replace and withdrawn')
    out = dict(settings)
    out.setdefault('replace', False)
    if not isinstance(out['replace'], bool):
        raise ValueError('publish.replace must be a JSON boolean')
    if type(out.get('fx_year')) is not int:
        raise ValueError('publish.fx_year must be the integer year whose span delivers the fixed files')
    if out['replace'] != bool(out.get('withdrawn')):
        raise ValueError('publish.withdrawn goes together with publish.replace true')
    for key in ('root', 'withdrawn'):
        if key == 'withdrawn' and not out.get(key):
            continue
        if not isinstance(out.get(key), str) or not out[key]:
            raise ValueError(f'publish.{key} must be a directory path')
        path = Path(os.path.expandvars(out[key])).expanduser()
        out[key] = str(((Path(base) if base else Path.cwd()) / path).resolve())
    if not Path(out['root']).is_dir():
        raise ValueError(f"publish.root does not exist: {out['root']}")
    return out


def is_published(campaign):
    return (Path(campaign) / DONE).is_file()


def _write(path, value):
    temporary = path.with_name(path.name + f'.{os.getpid()}.tmp')
    temporary.write_text(json.dumps(value, indent=1) + '\n')
    temporary.replace(path)


def make_plan(campaign, settings, validated):
    """[{source, target, withdrawn}] of the span; raises before anything is moved."""
    campaign = Path(campaign)
    tree = (campaign / 'MIP-DRS7').resolve()
    root = Path(settings['root'])
    first, last = (int(part[:4]) for part in campaign.name.split('-'))
    on_disk = {p for p in tree.rglob('*') if p.is_file()}
    known = {Path(p).resolve() for p in validated}
    problems = [f'validated file is missing: {p}' for p in sorted(known - on_disk)]
    problems += [f'file without a passed product: {p}' for p in sorted(on_disk - known)]
    moves, kept = [], []
    for source in sorted(known & on_disk):
        parts = source.relative_to(tree).parts
        if parts[0] != 'CMIP7':
            problems.append(f'not below MIP-DRS7/CMIP7: {source}')
            continue
        relative = Path(*parts[1:])
        if 'fx' in relative.parts[:-1] and not first <= settings['fx_year'] <= last:
            kept.append(str(source))
            continue
        target = root / relative
        withdrawn = None
        if settings['replace']:
            withdrawn = Path(settings['withdrawn']) / relative
            if not target.is_file():
                problems.append(f'nothing to replace: {target}')
            if withdrawn.exists():
                problems.append(f'withdrawn copy exists already: {withdrawn}')
        elif target.exists():
            problems.append(f'exists already: {target}')
        moves.append(dict(source=str(source), target=str(target), withdrawn=str(withdrawn) if withdrawn else None))
    if not moves and not kept:
        problems.append('no files to publish')
    if problems:
        raise ValueError(f'NOT PUBLISHED, {len(problems)} problems, no file was moved:\n' + '\n'.join(problems[:20]))
    return dict(moves=moves, kept_fx=kept)


def _move(entry):
    """Carry out one entry; safe to repeat after an interruption at any point."""
    source, target = Path(entry['source']), Path(entry['target'])
    old = Path(entry['withdrawn']) if entry['withdrawn'] else None
    if not source.exists():
        if target.is_file():
            return
        raise RuntimeError(f'neither in staging nor published: {target}')
    if old is not None and not old.exists():
        old.parent.mkdir(parents=True, exist_ok=True)
        os.rename(target, old)
    if target.exists():
        raise RuntimeError(f'target appeared while publishing: {target}')
    target.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(source, 0o644)
    os.rename(source, target)


def publish(campaign, settings, validated):
    """Publish a span whose products all passed; returns the number of files moved."""
    campaign = Path(campaign)
    with (campaign / '.publish.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if is_published(campaign):
            return 0
        journal = campaign / PLAN
        if journal.is_file():
            plan = json.loads(journal.read_text())
        else:
            plan = make_plan(campaign, settings, validated)
            _write(journal, plan)
        for entry in plan['moves']:
            _move(entry)
        _write(campaign / DONE, dict(settings=settings, files=len(plan['moves']), kept_fx=len(plan['kept_fx'])))
    return len(plan['moves'])
