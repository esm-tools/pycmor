"""Coupled run or atmosphere-only run (amip, piClim-*): the config says which, the run directory must agree.

The atmosphere-only runs of AWI-ESM3 (esm-tools setup oifsamip) replace FESOM
by the amip component, which reads sea surface temperature and sea-ice
concentration from a file and sends them to OpenIFS. Nothing of FESOM is
installed or written, so every ocean and sea-ice product lacks its source and
the checks that read FESOM output have nothing to read.

``atmosphere_only: true`` in the config says this is intended. The run
directory has to confirm it: the amip component is installed and there is no
FESOM output. Without the setting a run without FESOM output is refused as
before, so a coupled run whose ocean output went missing is never planned as
an atmosphere-only one.
"""
from pathlib import Path


def atmosphere_only(experiment, config):
    """True for a confirmed atmosphere-only run, False for a coupled one; ValueError if config and run disagree."""
    experiment = Path(experiment)
    wanted = config.get('atmosphere_only', False)
    if wanted not in (True, False):
        raise ValueError('atmosphere_only must be true or false')
    fesom = experiment/'outdata/fesom'
    has_fesom = fesom.is_dir() and any(fesom.iterdir())
    has_amip = (experiment/'bin/amip').is_dir() or (experiment/'config/amip').is_dir()
    if wanted:
        if has_fesom:
            raise ValueError(f'atmosphere_only is set, but {fesom} holds FESOM output')
        if not has_amip:
            raise ValueError(f'atmosphere_only is set, but {experiment} has no amip component (bin/amip, config/amip)')
        return True
    if has_amip and not has_fesom:
        raise ValueError(f'{experiment} is an atmosphere-only run (amip component, no FESOM output); '
                         'set atmosphere_only true in the config')
    return False
