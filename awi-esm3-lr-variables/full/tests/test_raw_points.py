"""check_points on synthetic end-labelled 3-hourly XIOS files (header and time axis only)."""
import importlib.util
from pathlib import Path
import tempfile
import unittest

import netCDF4
import numpy as np

PATH = Path(__file__).resolve().parents[1]/'rules/raw_adapter.py'
SPEC = importlib.util.spec_from_file_location('tested_raw_points', PATH)
RAW = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RAW)


def write(path, year=2001, steps=None, window=False, cell_methods=None, units='K'):
    hours = np.arange(1, 8761) * 3 if steps is None else np.asarray(steps) * 3
    hours = hours[hours <= 8760]
    with netCDF4.Dataset(path, 'w') as ds:
        ds.createDimension('time', len(hours)); ds.createDimension('cell', 2); ds.createDimension('bnds', 2)
        t = ds.createVariable('time', 'f8', ('time',))
        t.units = f'hours since {year}-01-01'; t.calendar = 'standard'; t.bounds = 'time_bnds'
        t[:] = hours - (1.5 if window else 0)
        b = ds.createVariable('time_bnds', 'f8', ('time', 'bnds'))
        b[:] = np.column_stack([hours - (3 if window else 0), hours])
        v = ds.createVariable('tas', 'f4', ('time', 'cell'))
        v.units = units
        v.cell_methods = cell_methods or ('time: mean' if window else 'time: point')
        v[:] = 280.
    return Path(path)


class CheckPointsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)
        RAW.YEARS = [2001]

    def tearDown(self):
        self.temp.cleanup()

    def test_complete_instants_and_windows_pass(self):
        RAW.check_points([write(self.base/'a.nc')], 'tas', 'K')
        RAW.check_points([write(self.base/'b.nc', window=True)], 'tas', 'K', window=True)

    def test_kind_units_and_coverage_are_checked(self):
        with self.assertRaisesRegex(ValueError, 'is not a 3h instant'):
            RAW.check_points([write(self.base/'c.nc', window=True)], 'tas')
        with self.assertRaisesRegex(ValueError, 'units'):
            RAW.check_points([write(self.base/'d.nc', units='degC')], 'tas', 'K')
        with self.assertRaisesRegex(ValueError, 'Incomplete/duplicate 3-hourly coverage'):
            RAW.check_points([write(self.base/'e.nc', steps=range(1, 2900))], 'tas')
        with self.assertRaises(IndexError):
            RAW.check_points([write(self.base/'f.nc')], 'pr')


if __name__ == '__main__':
    unittest.main()
