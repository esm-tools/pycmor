"""Prescribed GHG products follow the record OpenIFS read: history, ScenarioMIP, fixed year."""
import importlib.util
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest

import cftime
import numpy as np
import xarray as xr

import oifs_namelist


REPO = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location('ghg_custom_steps', REPO/'examples/custom_steps.py')
CUSTOM = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CUSTOM)


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


HISTORY = {2020: 1900., 2021: 1910., 2022: 1920.}
SCENARIO = {year: 1920. - 2.*(year-2022) for year in range(2022, 2101)}  # falls from 2023


def record(values, units='ppb', name='ch4'):
    times = [cftime.DatetimeProlepticGregorian(y, 7, 2, 12) for y in values]
    da = xr.DataArray(list(values.values()), dims='time', coords={'time': times}, name=name, attrs={'units': units})
    da.time.encoding.update(units='days since 1850-01-01', calendar='proleptic_gregorian')
    return da


def expected(year, month, values):
    first, weight = (year-1, (month+6)/12.) if month <= 6 else (year, (month-6)/12.)
    clip = lambda y: values[min(y, 2100)]
    return clip(first) + weight*(clip(first+1)-clip(first))


class StepTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.scenario_dir = Path(self.directory.name)
        record(SCENARIO).to_dataset().to_netcdf(
            self.scenario_dir/'ch4_input4MIPs_GHGConcentrations_ScenarioMIP_CR-vl-1-1-0_gm_2022-2100.nc')
        self.combined = {**HISTORY, **{y: v for y, v in SCENARIO.items() if y >= 2023}}

    def rule(self, year, **fields):
        return Rule(**{'model_variable': 'ch4', 'year': year, 'forcing_year': None, **fields})

    def scenario_rule(self, year):
        return self.rule(year, ghg_scenario='vl', ghg_scenario_dir=str(self.scenario_dir))

    def test_scenario_years_continue_from_the_history(self):
        out = CUSTOM.broadcast_forcing_year_to_monthly(record(HISTORY), self.scenario_rule(2023))
        np.testing.assert_allclose(out.values, [expected(2023, m, self.combined) for m in range(1, 13)])
        # January 2023 still starts from the 2022 history value
        self.assertLess(abs(out.values[0]-(1920.+7/12.*(SCENARIO[2023]-1920.))), 1e-9)

    def test_second_half_of_2022_already_moves_towards_the_scenario(self):
        out = CUSTOM.broadcast_forcing_year_to_monthly(record(HISTORY), self.scenario_rule(2022))
        np.testing.assert_allclose(out.values[6:], [expected(2022, m, self.combined) for m in range(7, 13)])
        self.assertLess(out.values[-1], 1920.)

    def test_years_after_2100_repeat_2100(self):
        out = CUSTOM.broadcast_forcing_year_to_monthly(record(HISTORY), self.scenario_rule(2105))
        np.testing.assert_allclose(out.values, SCENARIO[2100])

    def test_history_alone_no_longer_repeats_2022(self):
        with self.assertRaisesRegex(ValueError, 'ScenarioMIP'):
            CUSTOM.broadcast_forcing_year_to_monthly(record(HISTORY), self.rule(2023))

    def test_fixed_year_ignores_the_calendar(self):
        out = CUSTOM.broadcast_forcing_year_to_monthly(record(HISTORY), self.rule(2060, forcing_year=2021))
        np.testing.assert_allclose(out.values, 1910.)

    def test_scenario_in_other_units_is_refused(self):
        with self.assertRaisesRegex(ValueError, 'ppm'):
            CUSTOM.ghg_annual_record(record(HISTORY, units='ppm'), self.scenario_rule(2030), 'ch4')


FORT4 = """&NAMECECMIP
    LCMIP7 = .true.
{body}/
"""


class PlannerTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.base = Path(self.directory.name)
        (self.base/'ScenarioMIP').mkdir()
        for gas in ('ch4', 'co2'):
            (self.base/'ScenarioMIP'/oifs_namelist.SCENARIO_FILE.format(gas=gas, scenario='vl')).write_bytes(b'x')

    def identity(self, body):
        (self.base/'fort.4').write_text(FORT4.format(body=body))
        return oifs_namelist.identity(self.base)

    def test_namelist_settings(self):
        run = self.identity("    SCENARIONAME = 'vl'\n")
        self.assertEqual((run['ghg_forcing'], run['ghg_fix_year'], run['ghg_scenario'], run['ghg_monthly']),
                         ('time_varying', None, 'vl', False))
        run = self.identity('    NCMIPFIXYR = 1850\n')
        self.assertEqual((run['ghg_forcing'], run['ghg_fix_year'], run['ghg_fix_year_ch4'], run['ghg_scenario']),
                         ('fixed', 1850, 1850, None))

    def test_forcing_year_must_match_the_namelist(self):
        fixed = self.identity('    NCMIPFIXYR = 1850\n')
        oifs_namelist.check_ghg_forcing(fixed, 1850)
        with self.assertRaisesRegex(ValueError, 'GHG_FORCING_MISMATCH.*NCMIPFIXYR 1850'):
            oifs_namelist.check_ghg_forcing(fixed, None)
        scenario = self.identity("    SCENARIONAME = 'vl'\n")
        oifs_namelist.check_ghg_forcing(scenario, None)
        with self.assertRaisesRegex(ValueError, 'GHG_FORCING_MISMATCH.*unset'):
            oifs_namelist.check_ghg_forcing(scenario, 1850)
        with self.assertRaisesRegex(ValueError, 'NCMIPFIXYR_CH4'):
            oifs_namelist.check_ghg_forcing(self.identity('    NCMIPFIXYR = 1850\n    NCMIPFIXYR_CH4 = 2000\n'), 1850)
        with self.assertRaisesRegex(ValueError, 'LGHGMONTHLY'):
            oifs_namelist.check_ghg_forcing(self.identity('    LGHGMONTHLY = .true.\n'), None)
        oifs_namelist.check_ghg_forcing(oifs_namelist.identity(self.base/'absent'), 1850)

    def test_scenario_record_is_set_from_2022(self):
        run = self.identity("    SCENARIONAME = 'vl'\n")
        ghg = lambda: {'model_variable': 'ch4', 'inputs': [{'pattern': r'ch4_input4MIPs_GHGConcentrations_CMIP\.nc'}]}
        rule = ghg()
        self.assertEqual(oifs_namelist.configure_ghg_scenario(rule, {'forcing_year': None}, 2021, run, self.base), [])
        self.assertNotIn('ghg_scenario', rule)
        files = oifs_namelist.configure_ghg_scenario(rule, {'forcing_year': None}, 2022, run, self.base)
        self.assertEqual([p.name for p in files],
                         ['ch4_input4MIPs_GHGConcentrations_ScenarioMIP_CR-vl-1-1-0_gm_2022-2100.nc'])
        self.assertEqual((rule['ghg_scenario'], rule['ghg_scenario_dir']), ('vl', str(self.base/'ScenarioMIP')))
        co2 = {'co2_forcing_file': 'x.nc'}
        self.assertEqual(len(oifs_namelist.configure_ghg_scenario(co2, {}, 2050, run, self.base)), 1)
        # fixed forcing and unrelated rules are left alone
        self.assertEqual(oifs_namelist.configure_ghg_scenario(ghg(), {'forcing_year': 1850}, 2050, run, self.base), [])
        self.assertEqual(oifs_namelist.configure_ghg_scenario({'model_variable': 'tas'}, {}, 2050, run, self.base), [])
        with self.assertRaisesRegex(ValueError, 'UNRESOLVED_GHG_SCENARIO: missing'):
            oifs_namelist.configure_ghg_scenario({'ghg_forcing_file': 'x', 'ghg_gas': 'n2o'}, {}, 2050, run, self.base)
        with self.assertRaisesRegex(ValueError, 'UNRESOLVED_GHG_SCENARIO: 2050'):
            oifs_namelist.configure_ghg_scenario(ghg(), {}, 2050, self.identity('    LCMIP7 = .true.\n'), self.base)


if __name__ == '__main__':
    unittest.main()
