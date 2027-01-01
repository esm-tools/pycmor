"""End-of-year land tiles (F101), iceberg water density (F102), gas means over the air (F103) (Jan, 2027-01-01)."""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import cftime
import numpy as np
import xarray as xr
import yaml

FULL = Path(__file__).resolve().parents[1]
LR = FULL.parent
REPO = LR.parent
sys.path[:0] = [str(REPO / 'examples'), str(FULL / 'scripts'), str(FULL / 'rules'), str(REPO / 'src')]
import custom_steps as cs  # noqa: E402
import iceberg_steps  # noqa: E402
import oifs_namelist  # noqa: E402
from full_cmorization import cover_dates  # noqa: E402
from pycmor.std_lib.time_bounds import time_bounds  # noqa: E402

LAND = yaml.safe_load((LR / 'veg_land/cmip7xml_awiesm3-lr_land.yaml').read_text())
GAS = yaml.safe_load((LR / 'cap7_aerosol/cmip7xml_awiesm3-lr_cap7_aerosol.yaml').read_text())
ICE = yaml.safe_load((FULL / 'rules/iceberg.yaml').read_text())
FINDINGS = {f['id']: f for f in json.loads((FULL / 'config/scientific_review.json').read_text())['findings']}
LUT = {f'land.{v}.tpt-u-hxy-multi.yr.glb' for v in ('cLitterLut', 'cProductLut', 'cSoilLut', 'cVegLut')} | {
    'land.fracLut.tpt-u-hxy-u.yr.glb'}
MEANS = {f'atmosChem.{g}.{t}-u-hm-air.mon.glb' for g, t in
         (('ch4', 'tavg'), ('ch4', 'tclm'), ('n2o', 'tavg'), ('n2o', 'tclm'), ('cfc12', 'tavg'))}


class Rule(dict):
    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError:
            raise AttributeError(name) from None

    def __setattr__(self, name, value):
        self[name] = value


class YearEndTests(unittest.TestCase):
    def load(self, **more):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / 'cVegLut_yearly.out').write_text(
                'Lon Lat Year psl crp pst urb\n' + ''.join(f'{x} 0.0 {y} {y}.0 1 1 1\n' for y in (1989, 1990, 1991)
                                                           for x in (0.0, 1.0)))
            rule = Rule(inputs=[SimpleNamespace(path=Path(d), pattern_str='*.out')], model_variable='psl',
                        source_units='kg m-2', year_start=1990, year_end=1990, name='cVegLut_yr', **more)
            return cs.load_lpjguess_yearly_lut(None, rule)

    def stamp(self, ds):
        rule = Rule(data_request_variable=SimpleNamespace(cell_methods='area: mean where sector time: point',
                                                          frequency='yr', dimensions=('time1',)), approx_interval=365.0)
        return time_bounds(ds, rule)['time'].values[0]

    def test_the_state_after_december_is_stamped_on_the_next_first_of_january(self):
        ds = self.load(end_of_year_value=True)
        first = ds['psl'].isel(landuse=0)
        np.testing.assert_array_equal(first.values, [[1990.0, 1990.0]])
        t = self.stamp(ds)
        self.assertEqual((t.year, t.month, t.day, t.hour), (1991, 1, 1, 0))
        # without the switch nothing changes
        self.assertEqual(self.stamp(self.load()).year, 1990)

    def test_all_yearly_point_tiles_set_it_and_nothing_else(self):
        self.assertEqual({r['compound_name'] for r in LAND['rules'] if r.get('end_of_year_value')}, LUT)
        self.assertEqual({r['compound_name'] for r in LAND['rules'] if '.tpt-' in r['compound_name']
                          and r['compound_name'].endswith('.yr.glb')}, LUT)

    def test_the_validator_expects_the_next_year(self):
        cover_dates([(1991, 1, 1, 0, 0, 0)], 1990 + bool(True), 'yr')
        with self.assertRaisesRegex(ValueError, 'selected year'):
            cover_dates([(1990, 1, 1, 0, 0, 0)], 1990 + bool(True), 'yr')
        self.assertIn("cover_dates(dates,task['year']+bool(rule.get('end_of_year_value'))",
                      (FULL / 'scripts/full_cmorization.py').read_text())


class IcebergTests(unittest.TestCase):
    def test_the_density_is_the_one_of_the_iceberg_module(self):
        self.assertEqual(iceberg_steps.RHO_WATER, 1027.5)
        for rule in ICE['rules']:
            self.assertEqual({t['coefficient'] for t in rule['lr_terms']}, {1027.5})
            self.assertIn('1027.5*(ibfwb+ibfwbv+ibfwl+ibfwe)', rule['comment'])


class GasMeanTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        d = Path(tmp.name)
        rng = np.random.default_rng(1)
        self.lat, pressure = np.array([-75.0, -25.0, 25.0, 75.0]), np.array([1000.0, 10000.0, 50000.0, 98000.0])
        vmr = np.cumsum(rng.random((12, 4, 4)), axis=1) * 1e-6
        xr.Dataset({f'{g}_vmr': (('month', 'level', 'latitude'), vmr) for g in ('ch4', 'co2')}
                   | {'pressure': ('level', pressure)},
                   {'month': np.arange(1, 13), 'latitude': self.lat}).to_netcdf(d / 'clim.nc')
        years = [cftime.DatetimeProlepticGregorian(y, 7, 2, 12) for y in range(1988, 1993)]
        for gas, units in (('ch4', 'ppb'), ('co2', 'ppm')):
            ds = xr.Dataset({gas: ('time', [800.0, 810.0, 820.0, 830.0, 840.0], {'units': units})}, {'time': years})
            ds.time.encoding.update(units='days since 1850-01-01', calendar='proleptic_gregorian')
            ds.to_netcdf(d / f'{gas}.nc')
        # half levels of a small hybrid grid that ends at the surface
        half = [(0.0, 0.0), (2000.0, 0.0), (9000.0, 0.1), (4000.0, 0.6), (0.0, 1.0)]
        self.a, self.b = np.array(half).T
        (d / 'vtable').write_text('&NAMVV1\n DVALH(0:)=' + ''.join(f'{x},' for x in self.a) + '\n DVBH(0:)='
                                  + ''.join(f'{x},' for x in self.b) + '\n/\n')
        t = [cftime.DatetimeProlepticGregorian(1990, m, 15) for m in range(1, 13)]
        plat, plon = np.array([-60.0, -20.0, 10.0, 70.0]), np.array([0.0, 180.0])
        self.ps = xr.DataArray(70000.0 + 35000.0 * rng.random((12, 4, 2)), dims=('time', 'lat', 'lon'),
                               coords={'time': t, 'lat': plat, 'lon': plon}, name='sp')
        self.rule = Rule(ghg_gas='ch4', ghg_climatology_file=str(d / 'clim.nc'), ghg_forcing_file=str(d / 'ch4.nc'),
                         co2_forcing_file=str(d / 'co2.nc'), forcing_year=None, year=1990, model_variable='sp',
                         oifs_vtable=str(d / 'vtable'), ghg_vertical='model_levels')

    def test_it_is_the_air_weighted_mean_of_the_3d_product(self):
        out = cs.oifs_ghg_global_mean(self.ps, self.rule)
        field = cs.oifs_ghg_climatology_field(self.ps, self.rule).transpose('time', 'model_levels', 'lat', 'lon')
        half = self.a[:, None, None] + self.b[:, None, None] * self.ps.values[:, None]
        air = np.diff(half, axis=1) * np.cos(np.deg2rad(self.ps.lat.values))[:, None]
        want = (field.values * air).sum((1, 2, 3)) / air.sum((1, 2, 3)) * 1e9
        np.testing.assert_allclose(out.values, want, rtol=1e-6)
        self.assertEqual((out.dims, out.dtype, out.name), (('time',), np.dtype('f8'), 'sp'))
        self.assertEqual(out.attrs, {'units': 'ppb'})
        # below the prescribed surface mean, which follows the model year
        self.assertTrue((out.values < 0.9 * np.linspace(810, 830, 12)).all())

    def test_co2mass_uses_the_same_mean_and_the_molar_masses_of_the_model(self):
        self.assertAlmostEqual(cs._CO2_RMWG, 44.0095 / 28.9644, places=12)
        new = cs.co2mass_from_prescribed_co2(self.ps, self.rule)
        plain = cs.co2mass_from_prescribed_co2(self.ps, Rule(self.rule, ghg_climatology_file=None))
        factor = cs._ghgclim_air_mean(self.ps, 'co2', self.rule['ghg_climatology_file'])
        np.testing.assert_allclose((new / plain).values, factor.values, rtol=1e-12)
        # absolute value with the gravity of OpenIFS, 9.80665, not the 9.81 of the ocean steps
        with xr.open_dataset(self.rule.co2_forcing_file,
                             decode_times=xr.coders.CFDatetimeCoder(use_cftime=True)) as f:
            ppm = np.array([cs.oifs_ghg_mole_fraction(1990, m, f['co2'], None) for m in range(1, 13)])
        surface = self.ps.weighted(np.cos(np.deg2rad(self.ps.lat))).mean(('lat', 'lon')).values
        air = surface * 4 * np.pi * 6371229.0 ** 2 / 9.80665
        np.testing.assert_allclose(plain.values, ppm * 1e-6 * 44.0095 / 28.9644 * air, rtol=1e-12)

    def test_missing_pressure_is_refused(self):
        ps = self.ps.copy()
        ps[3, 1, 1] = np.nan
        with self.assertRaisesRegex(ValueError, 'missing values'):
            cs.oifs_ghg_global_mean(ps, self.rule)

    def test_the_climatology_averages_the_years_of_the_window(self):
        later = self.ps.assign_coords(time=[t.replace(year=1991) for t in self.ps.time.values]) * 0.95
        rule = Rule(self.rule, forcing_year=1990, climatology_window=(1990, 1991))
        monthly = cs.oifs_ghg_global_mean(xr.concat([self.ps, later], 'time'), rule)
        out = cs.accumulate_monthly_climatology(monthly, rule)
        np.testing.assert_allclose(out.values, monthly.values.reshape(2, 12).mean(0), rtol=1e-12)
        self.assertEqual(rule.climatology_years, (1990, 1991))

    def test_the_rules_use_it(self):
        rules = {r['compound_name']: r for r in GAS['rules']}
        pipelines = {p['name']: p['steps'] for p in GAS['pipelines']}
        for compound in MEANS:
            r = rules[compound]
            self.assertEqual((r['ghg_gas'], r['model_variable']), (compound.split('.')[1], 'sp'))
            self.assertEqual(oifs_namelist._prescribed_ghg_gas(r), r['ghg_gas'])
            self.assertEqual(r['inputs'][0]['pattern'], r'atm_remapped_1m_sp_.*\.nc')
            self.assertIn(f"/{r['ghg_gas']}_input4MIPs", r['ghg_forcing_file'])
            self.assertTrue(pipelines[r['pipelines'][0]][2].endswith(':oifs_ghg_global_mean'))
        self.assertIn('ghg_climatology_file', rules['atmos.co2mass.tavg-u-hm-u.mon.glb'])

    def test_the_findings_are_recorded(self):
        self.assertEqual(set(FINDINGS['F101']['products']), LUT)
        self.assertEqual(set(FINDINGS['F102']['products']), {r['compound_name'] for r in ICE['rules']})
        self.assertEqual(set(FINDINGS['F103']['products']), MEANS | {'atmos.co2mass.tavg-u-hm-u.mon.glb'})


if __name__ == '__main__':
    unittest.main()
