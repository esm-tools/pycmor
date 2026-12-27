"""OpenIFS run settings that decide whether an atmosphere recipe applies.

Read from the leg's own namelist (work/fort.4), not from template defaults.
"""
import re
from pathlib import Path


def namelist_value(text, group, key):
    block = re.search(rf'^\s*&{group}\b(.*?)^\s*/', text, re.S | re.M | re.I)
    if not block:
        return None
    value = re.search(rf'^\s*{re.escape(key)}\s*=\s*([^,\n]+)', block.group(1), re.M | re.I)
    return value.group(1).strip() if value else None


def _flag(value):
    return None if value is None else value.strip().strip('.').upper().startswith('T')


def identity(work):
    """ozone: prognostic/climatological/unknown; pextra_budget: per_step/run_accumulated/unknown.

    ``work`` is the leg's work directory or its fort.4 (also an archived copy).
    """
    path = Path(work)
    if path.is_dir():
        path = path / 'fort.4'
    if not path.is_file():
        return dict(ozone='unknown', pextra_budget='unknown', oifs_tstep=None, ghg_forcing='unknown',
                    **ghg_settings(None))
    text = path.read_text(errors='replace')
    ozone = _flag(namelist_value(text, 'NAMGFL', 'YO3_NL%LGP'))
    # sucldp.F90 defaults LCLDBUD_TIMEINT to .TRUE.: the budget fields then
    # accumulate over the run instead of holding one step's increment.
    timeint = _flag(namelist_value(text, 'NAMCLDP', 'LCLDBUD_TIMEINT'))
    tstep = namelist_value(text, 'NAMRIP', 'TSTEP')
    return dict(ozone={True: 'prognostic', False: 'climatological'}.get(ozone, 'unknown'),
                pextra_budget='per_step' if timeint is False else 'run_accumulated',
                oifs_tstep=float(tstep) if tstep else None, ghg_forcing=ghg_forcing(text),
                **ghg_settings(text))


def _year(value):
    try:
        year = int(value)
    except (TypeError, ValueError):
        return None
    return year if year > 0 else None


def ghg_settings(text):
    """The NAMECECMIP settings that decide which input4MIPs record each GHG year comes from.

    ghg_fix_year is NCMIPFIXYR (None when unset or <= 0); ghg_fix_year_ch4 is
    NCMIPFIXYR_CH4, which ece_cmip.F90 replaces by NCMIPFIXYR when unset;
    ghg_scenario is SCENARIONAME, whose ScenarioMIP files ece_cmip_ghg.F90
    reads from 2023; ghg_monthly is LGHGMONTHLY (default false: annual files).
    All None when there is no namelist group to read.
    """
    if text is None or not re.search(r'^\s*&NAMECECMIP\b', text, re.M | re.I):
        return dict(ghg_fix_year=None, ghg_fix_year_ch4=None, ghg_scenario=None, ghg_monthly=None)
    fixed = _year(namelist_value(text, 'NAMECECMIP', 'NCMIPFIXYR'))
    scenario = namelist_value(text, 'NAMECECMIP', 'SCENARIONAME')
    scenario = scenario.strip().strip('\'"').strip() if scenario else None
    return dict(ghg_fix_year=fixed,
                ghg_fix_year_ch4=_year(namelist_value(text, 'NAMECECMIP', 'NCMIPFIXYR_CH4')) or fixed,
                ghg_scenario=scenario or None,
                ghg_monthly=bool(_flag(namelist_value(text, 'NAMECECMIP', 'LGHGMONTHLY'))))


def check_ghg_forcing(identity, forcing_year):
    """Stop a span whose configured ``forcing_year`` is not the year the model held its gases at.

    ``forcing_year`` decides which year of the input4MIPs records the
    prescribed GHG products report, so a copied config that disagrees with
    the run's NCMIPFIXYR gives well-formed files with the wrong values.
    Without a readable NAMECECMIP group nothing is checked.
    """
    if identity.get('ghg_forcing') not in ('fixed', 'time_varying'):
        return
    configured = None if forcing_year is None else int(forcing_year)
    fixed = identity.get('ghg_fix_year')
    if configured != fixed:
        raise ValueError(f'GHG_FORCING_MISMATCH: metadata_overrides forcing_year is {forcing_year!r}, '
                         f'the run namelist has NCMIPFIXYR {fixed if fixed else "unset"}; '
                         'set forcing_year to the namelist value (null when unset)')
    if identity.get('ghg_fix_year_ch4') != fixed:
        raise ValueError(f'GHG_FORCING_MISMATCH: NCMIPFIXYR_CH4 {identity.get("ghg_fix_year_ch4")} differs '
                         f'from NCMIPFIXYR {fixed}; separate CH4 forcing years are not supported')
    if identity.get('ghg_monthly'):
        raise ValueError('GHG_FORCING_MISMATCH: LGHGMONTHLY=.true. reads monthly GHG files; '
                         'only the annual records are supported')


def ghg_forcing(text):
    """fixed/time_varying/unknown: whether the CMIP greenhouse gases follow the model year.

    NAMECECMIP NCMIPFIXYR > 0 holds every gas at that year (piControl, 1pctCO2
    base year); unset or 0 lets them follow the forcing record year by year.
    """
    if not re.search(r'^\s*&NAMECECMIP\b', text, re.M | re.I):
        return 'unknown'
    year = namelist_value(text, 'NAMECECMIP', 'NCMIPFIXYR')
    try:
        return 'fixed' if year is not None and int(year) > 0 else 'time_varying'
    except ValueError:
        return 'unknown'


def check_pextra(rule, identity):
    """Tendencies from pextra fields need per-step increments and the right step length."""
    if not rule.get('pextra_terms'):
        return
    if identity.get('pextra_budget') != 'per_step':
        raise ValueError(f"UNRESOLVED_PEXTRA_ACCUMULATION: pextra budget is {identity.get('pextra_budget', 'unknown')}; "
                         'with NAMCLDP LCLDBUD_TIMEINT=.true. (the default) the fields accumulate over the run and '
                         'their monthly means give no monthly tendency; the run needs LCLDBUD_TIMEINT=.false.')
    if identity.get('oifs_tstep') != float(rule['pextra_step_seconds']):
        raise ValueError(f"UNRESOLVED_PEXTRA_STEP: rule divides by {rule['pextra_step_seconds']} s, "
                         f"the run's TSTEP is {identity.get('oifs_tstep')}")


# ece_cmip_ghg.F90 (CMIP7): years up to 2022 come from the CMIP history,
# 2023-2100 from the ScenarioMIP record of SCENARIONAME, later years repeat 2100.
SCENARIO_FIRST_YEAR = 2023
SCENARIO_FILE = '{gas}_input4MIPs_GHGConcentrations_ScenarioMIP_CR-{scenario}-1-1-0_gm_2022-2100.nc'


def _prescribed_ghg_gas(rule):
    """The gas a rule copies from the input4MIPs concentration records, else None."""
    if rule.get('co2_forcing_file'):
        return 'co2'
    if rule.get('ghg_forcing_file'):
        return rule.get('ghg_gas') or rule.get('model_variable')
    if any('GHGConcentrations' in str(i.get('pattern', '')) for i in rule.get('inputs', [])):
        return rule.get('model_variable')
    return None


def configure_ghg_scenario(rule, inherit, year, identity, ghg_dir):
    """Point a prescribed-GHG rule at the ScenarioMIP record the run read from 2023.

    Months July-December of a year interpolate towards the next year's value,
    so from 2022 on a run that follows the model year (forcing_year null)
    needs the scenario record of the namelist's SCENARIONAME. Sets
    ``ghg_scenario`` and ``ghg_scenario_dir`` on the rule and returns the file
    it reads, so the plan records it as an input.
    """
    gas = _prescribed_ghg_gas(rule)
    forcing_year = rule.get('forcing_year', inherit.get('forcing_year'))
    if gas is None or forcing_year is not None or int(year) < SCENARIO_FIRST_YEAR - 1:
        return []
    scenario = identity.get('ghg_scenario')
    if not scenario:
        raise ValueError(f'UNRESOLVED_GHG_SCENARIO: {year} follows the model year past 2022, but the run '
                         'namelist names no SCENARIONAME whose ScenarioMIP record the model read')
    directory = Path(ghg_dir) / 'ScenarioMIP'
    path = directory / SCENARIO_FILE.format(gas=gas, scenario=scenario)
    if not path.is_file():
        raise ValueError(f'UNRESOLVED_GHG_SCENARIO: missing {path}')
    rule['ghg_scenario'] = scenario
    rule['ghg_scenario_dir'] = str(directory)
    return [path]
