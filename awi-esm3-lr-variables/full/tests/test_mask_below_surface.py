"""Pressure levels below the surface become missing ("where air"); nothing above changes."""
import importlib.util
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

import cftime
from datetime import timedelta
import netCDF4
import numpy as np
import xarray as xr

RULES = Path(__file__).resolve().parents[1] / 'rules'
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'src'))
spec = importlib.util.spec_from_file_location('mask_extra_steps', RULES / 'extra_steps.py')
EXTRA = importlib.util.module_from_spec(spec)
spec.loader.exec_module(EXTRA)


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def write_sp(path, hours, values):
    with netCDF4.Dataset(path, 'w') as ds:
        ds.createDimension('time_counter', len(hours))
        ds.createDimension('cell', values.shape[1])
        t = ds.createVariable('time_counter', 'f8', ('time_counter',))
        t.units, t.calendar = 'hours since 2001-01-01 00:00:00', 'gregorian'
        t[:] = hours
        ds.createVariable('sp', 'f4', ('time_counter', 'cell'))[:] = values


def field(times, levels=(100000., 85000., 50000.), cells=2):
    data = np.arange(len(times) * len(levels) * cells, dtype=float).reshape(len(times), len(levels), cells)
    da = xr.DataArray(data, dims=('time', 'pressure_levels', 'cell'),
                      coords={'time': times, 'pressure_levels': list(levels)}, name='ta', attrs={'units': 'K'})
    da['pressure_levels'].attrs['units'] = 'Pa'
    return da


class MaskBelowSurfaceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = str(Path(self.tmp.name) / 'sp.nc')

    def test_snapshot_uses_the_instantaneous_pressure_of_its_own_stamp(self):
        hours = np.arange(6., 6 * 9, 6.)
        sp = np.tile([[101000., 60000.]], (len(hours), 1))
        sp[1, 0] = 95000.  # a low passes cell 0 at the second stamp only
        write_sp(self.path, hours, sp)
        times = [cftime.DatetimeGregorian(2001, 1, 1) + timedelta(hours=float(h)) for h in hours[:3]]
        out = EXTRA.mask_below_surface(field(times), Rule(surface_pressure_file=self.path, surface_pressure_point=True,
                                                          compound_name='atmos.ta.tpt-p3-hxy-air.6hr.glb'))
        self.assertTrue(np.isfinite(out.values[0, 0, 0]))   # 1000 hPa above 1010 hPa surface
        self.assertTrue(np.isnan(out.values[1, 0, 0]))      # 1000 hPa below the 950 hPa low
        self.assertTrue(np.isnan(out.values[:, :2, 1]).all())  # 1000 and 850 hPa below a 600 hPa surface
        np.testing.assert_array_equal(out.values[:, 2, :], field(times).values[:, 2, :])
        self.assertEqual(out.attrs['units'], 'K')

    def test_snapshot_without_matching_pressure_fails(self):
        write_sp(self.path, np.arange(6., 30., 6.), np.full((4, 2), 1e5))
        times = [cftime.DatetimeGregorian(2001, 1, 1, 3)]
        with self.assertRaisesRegex(ValueError, 'no surface pressure at'):
            EXTRA.mask_below_surface(field(times), Rule(surface_pressure_file=self.path, surface_pressure_point=True,
                                                        compound_name='atmos.ta.tpt-p3-hxy-air.6hr.glb'))

    def test_daily_mean_uses_the_mean_of_every_hour_and_requires_all_of_them(self):
        hours = np.arange(0.5, 48., 1.)
        sp = np.full((48, 2), 101000.)
        sp[24:, 0] = np.where(np.arange(24) < 12, 99000., 100500.)  # day 2 mean 997.5 hPa
        write_sp(self.path, hours, sp)
        times = [cftime.DatetimeGregorian(2001, 1, d, 12) for d in (1, 2)]
        rule = Rule(surface_pressure_file=self.path, surface_pressure_point=False,
                    compound_name='atmos.zg.tavg-p19-hxy-air.day.glb')
        out = EXTRA.mask_below_surface(field(times), rule)
        self.assertTrue(np.isfinite(out.values[0, 0, 0]))
        self.assertTrue(np.isnan(out.values[1, 0, 0]))
        write_sp(self.path, hours[:-1], sp[:-1])
        with self.assertRaisesRegex(ValueError, '23 surface pressure samples'):
            EXTRA.mask_below_surface(field(times), rule)


    def test_climatology_uses_the_mean_over_the_years_of_each_month(self):
        paths = []
        for year, low in ((2001, 98000.), (2002, 101000.)):
            path = str(Path(self.tmp.name) / f'sp_{year}.nc')
            sp = np.tile([[102000., 60000.]], (12, 1))
            sp[0, 0] = low       # January of cell 0: 995 hPa in the mean of both years
            sp[6, 0] = 100500.   # July: above 1000 hPa in both
            start = (cftime.DatetimeGregorian(year, 1, 1) - cftime.DatetimeGregorian(2001, 1, 1)).days * 24
            write_sp(path, start + np.arange(12) * 730. + 365., sp)
            paths.append(path)
        times = np.array([np.datetime64(f'2001-{m:02d}-01') for m in range(1, 13)], dtype='datetime64[ns]')
        rule = Rule(surface_pressure_files=paths, compound_name='atmosChem.ch4.tclm-p19-hxy-air.mon.glb')
        out = EXTRA.mask_below_surface(field(times), rule)
        self.assertTrue(np.isnan(out.values[0, 0, 0]))
        self.assertTrue(np.isfinite(out.values[1:, :, 0]).all())
        self.assertTrue(np.isnan(out.values[:, :2, 1]).all())
        np.testing.assert_array_equal(out.values[:, 2], field(times).values[:, 2])
        with self.assertRaisesRegex(ValueError, 'months 1 to 12'):
            EXTRA.mask_below_surface(field(times[:11]), rule)

    def test_pint_unit_names_are_pressure_too(self):
        # the prescribed ch4/n2o p19 levels come out of pint as 'pascal'
        hours = np.arange(0.5, 24., 1.)
        write_sp(self.path, hours, np.tile([[101000., 60000.]], (24, 1)))
        times = [cftime.DatetimeGregorian(2001, 1, 1, 12)]
        rule = Rule(surface_pressure_file=self.path, surface_pressure_point=False,
                    compound_name='atmosChem.ch4.tavg-p19-hxy-air.day.glb')
        for units, factor in (('pascal', 1.0), ('hectopascal', 0.01)):
            da = field(times)
            da = da.assign_coords(pressure_levels=da['pressure_levels'] * factor)
            da['pressure_levels'].attrs['units'] = units
            out = EXTRA.mask_below_surface(da, rule)
            self.assertTrue(np.isnan(out.values[0, :2, 1]).all(), units)
            self.assertTrue(np.isfinite(out.values[0, :, 0]).all(), units)

    def test_single_level_dataset_with_time_bounds(self):
        # ta700/wap500: extract_single_plevel drops the level, set_time_bounds adds time_bnds
        hours = np.arange(12., 3 * 24, 24.)
        write_sp(self.path, hours, np.array([[60000., 101000.]] * 3))
        times = [cftime.DatetimeGregorian(2001, 1, d, 12) for d in (1, 2, 3)]
        ta = xr.DataArray(np.ones((3, 2)), dims=('time', 'cell'), coords={'time': times}, name='ta')
        bnds = xr.DataArray(np.zeros((3, 2)), dims=('time', 'bnds'))
        ds = xr.Dataset({'ta': ta, 'time_bnds': bnds})
        out = EXTRA.mask_below_surface(ds, Rule(surface_pressure_file=self.path, surface_pressure_point=False,
                                                target_plevel=70000, compound_name='atmos.ta.tavg-700hPa-hxy-air.day.glb'))
        self.assertTrue(np.isnan(out['ta'].values[:, 0]).all())   # 700 hPa below a 600 hPa surface
        self.assertFalse(np.isnan(out['ta'].values[:, 1]).any())
        np.testing.assert_array_equal(out['time_bnds'].values, bnds.values)


if __name__ == '__main__':
    unittest.main()
