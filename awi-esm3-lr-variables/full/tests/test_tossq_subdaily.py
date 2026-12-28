"""tossq is the mean of the squared SST over the day (square_with_subdaily_variance)."""
import importlib.util
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

import netCDF4
import numpy as np
import xarray as xr
import yaml

ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location('custom_steps_tossq', ROOT / 'examples/custom_steps.py')
STEPS = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(STEPS)


class Rule(dict):
    def __init__(self, path, **kw):
        super().__init__(**kw)
        self.inputs = [SimpleNamespace(path=str(path))]


def samples(path, year, values):
    with netCDF4.Dataset(path, 'w') as ds:
        ds.createDimension('time', None)
        ds.createDimension('nod2', values.shape[1])
        t = ds.createVariable('time', 'f8', ('time',))
        t.units = f'seconds since {year}-01-01 00:00:00'
        t.calendar = 'proleptic_gregorian'
        t[:] = 10800 * np.arange(1, values.shape[0] + 1)
        ds.createVariable('sst', 'f4', ('time', 'nod2'))[:] = values


class TossqTests(unittest.TestCase):
    def test_daily_mean_of_the_square(self):
        days, nodes, year = 365, 3, 1990
        rng = np.random.default_rng(1)
        x = 15 + rng.normal(0, 2, (8 * days, nodes)).astype('f4')
        with tempfile.TemporaryDirectory() as tmp:
            samples(Path(tmp) / f'sst_3h_inst.fesom.{year}.nc', year, x)
            daily = x.astype('f8').reshape(days, 8, nodes).mean(1)
            time = xr.cftime_range(f'{year}-01-01 12:00', periods=days, freq='D', calendar='proleptic_gregorian')
            data = xr.DataArray(daily.astype('f4'), dims=('time', 'nod2'), coords={'time': time}, name='sst')
            rule = Rule(tmp, subdaily_file='sst_3h_inst.fesom.{year}.nc', squared_units='degC2',
                        model_variable='sst')
            out = STEPS.square_with_subdaily_variance(data, rule)
        exact = (x.astype('f8') ** 2).reshape(days, 8, nodes).mean(1)
        np.testing.assert_allclose(out.values, exact, rtol=2e-6)
        self.assertEqual(out.attrs['units'], 'degC2')
        self.assertGreater(float(np.abs(out.values - daily ** 2).max()), 1)

    def test_missing_or_short_samples_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            samples(Path(tmp) / 'sst_3h_inst.fesom.1990.nc', 1990, np.ones((8 * 364, 2), 'f4'))
            time = xr.cftime_range('1990-01-01 12:00', periods=365, freq='D', calendar='proleptic_gregorian')
            data = xr.DataArray(np.ones((365, 2), 'f4'), dims=('time', 'nod2'), coords={'time': time})
            rule = Rule(tmp, subdaily_file='sst_3h_inst.fesom.{year}.nc', model_variable='sst')
            with self.assertRaisesRegex(ValueError, 'not 8 samples'):
                STEPS.square_with_subdaily_variance(data, rule)

    def test_both_tossq_products_use_the_subdaily_step(self):
        here = ROOT / 'awi-esm3-lr-variables'
        found = {}
        for path in ('cap7_ocean/cmip7xml_awiesm3-lr_cap7_ocean.yaml', 'lrcs_ocean/cmip7xml_awiesm3-lr_lrcs_ocean.yaml'):
            doc = yaml.safe_load((here / path).read_text())
            pipes = {p['name']: p['steps'] for p in doc['pipelines']}
            for rule in doc['rules']:
                if rule.get('compound_name', '').startswith('ocean.tossq.'):
                    steps = [s for p in rule['pipelines'] for s in pipes[p]]
                    self.assertTrue(any('square_with_subdaily_variance' in s for s in steps), rule['name'])
                    self.assertFalse(any(s.endswith(':compute_square') for s in steps), rule['name'])
                    self.assertEqual(rule['subdaily_file'], 'sst_3h_inst.fesom.{year}.nc')
                    found[rule['compound_name']] = path
        self.assertEqual(set(found), {'ocean.tossq.tavg-u-hxy-sea.day.glb', 'ocean.tossq.tavg-u-hxy-sea.mon.glb'})


if __name__ == '__main__':
    unittest.main()
