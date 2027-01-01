"""Global-mean salinity from the 3D field, and time series written without rounding (F100, 2027-01-01)."""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import xarray as xr
import yaml

FULL = Path(__file__).resolve().parents[1]
REPO = FULL.parents[1]
sys.path[:0] = [str(REPO / 'examples'), str(FULL / 'scripts'), str(REPO / 'src')]
import custom_steps as cs  # noqa: E402
from pycmor.std_lib import files  # noqa: E402
from pycmor.std_lib.chunking import get_encoding_with_chunks, is_time_series  # noqa: E402

DOC = yaml.safe_load((REPO / 'awi-esm3-lr-variables/lrcs_ocean/cmip7xml_awiesm3-lr_lrcs_ocean.yaml').read_text())
COMPOUND = 'ocean.so.tavg-u-hm-sea.mon.glb'


class Rule(dict):
    __getattr__ = dict.__getitem__


class SalinityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        d = Path(self.tmp.name)
        # three layers of 5, 10 and 20 m; the second node has two wet layers
        xr.Dataset({'cell_area': ('ncells', [100.0, 80.0]), 'depth_bnds': ('nlev_bnds', [0.0, 5.0, 15.0, 35.0]),
                    'depth_lev': ('ncells', [2, 1]), 'lat': ('ncells', [0.0, 10.0]),
                    'lon': ('ncells', [0.0, 10.0])}).to_netcdf(d / 'mesh.nc')
        xr.Dataset({'nod_area': (('nz', 'nod2'), [[100.0, 80.0], [90.0, 70.0], [50.0, 0.0], [0.0, 0.0]])}).to_netcdf(
            d / 'diag.nc')
        self.rule = Rule(grid_file=str(d / 'mesh.nc'), volume_area_file=str(d / 'diag.nc'), model_variable='salt',
                         cmor_variable='so')
        self.volume = np.array([[500.0, 400.0], [900.0, 700.0], [1000.0, 0.0]])
        self.salt = np.array([[[34.0, 35.0], [34.5, 35.5], [34.7, np.nan]],
                              [[34.1, 35.1], [34.6, 35.6], [34.8, np.nan]]], 'f4')

    def data(self, salt):
        return xr.DataArray(salt, dims=('time', 'nz1', 'nod2'), name='salt', attrs={'units': 'psu'}).chunk(time=1)

    def test_mean_is_weighted_with_the_model_volume_in_double_precision(self):
        out = cs.global_volume_mean(self.data(self.salt), self.rule)
        want = (np.nan_to_num(self.salt.astype('f8')) * self.volume).sum((1, 2)) / self.volume.sum()
        self.assertEqual((out.dims, out.dtype, out.name), (('time',), np.dtype('f8'), 'salt'))
        np.testing.assert_allclose(out.values, want, rtol=1e-14)
        self.assertEqual(out.attrs['units'], 'psu')
        self.assertIn('sum(so*volcello)/sum(volcello)', out.attrs['processing_note'])

    def test_a_value_outside_the_ocean_does_not_count_and_a_missing_one_inside_is_not_hidden(self):
        salt = self.salt.copy()
        salt[:, 2, 1] = 0.0
        ref = cs.global_volume_mean(self.data(self.salt), self.rule).values
        np.testing.assert_array_equal(cs.global_volume_mean(self.data(salt), self.rule).values, ref)
        salt[1, 0, 0] = np.nan
        self.assertEqual(np.isnan(cs.global_volume_mean(self.data(salt), self.rule).values).tolist(), [False, True])

    def test_other_cells_than_the_mesh_are_refused(self):
        with self.assertRaisesRegex(ValueError, 'the mesh has'):
            cs.global_volume_mean(self.data(self.salt[:, :2]), self.rule)

    def test_the_rule_reads_the_3d_salinity(self):
        rule, = [r for r in DOC['rules'] if r['compound_name'] == COMPOUND]
        self.assertEqual((rule['model_variable'], rule['inputs'][0]['pattern'], rule['grid_label']),
                         ('salt', r'salt\.fesom\.\d{4}\.nc', 'g010'))
        steps, = [p['steps'] for p in DOC['pipelines'] if p['name'] == rule['pipelines'][0]]
        self.assertTrue(steps[2].endswith(':global_volume_mean'))
        surface, = [p['steps'] for p in DOC['pipelines'] if p['name'] == 'global_mean_pipeline']
        self.assertEqual(steps[:2] + steps[3:], surface[:2] + surface[3:])
        review = json.loads((FULL / 'config/scientific_review.json').read_text())
        self.assertEqual([f['id'] for f in review['findings'] if COMPOUND in f['products'] and f['id'] == 'F100'], ['F100'])


class RoundingTests(unittest.TestCase):
    def setUp(self):
        t = np.arange(12.0)
        self.series = xr.Dataset({'so': ('time', np.full(12, 34.698265, 'f4')),
                                  'time_bnds': (('time', 'bnds'), np.stack([t, t + 1], 1))}, {'time': t})
        self.field = xr.Dataset({'tos': (('time', 'ncells'), np.full((12, 4), 17.123456, 'f4'))}, {'time': t})

    def test_only_variables_without_space_are_time_series(self):
        self.assertTrue(is_time_series(self.series['so']))
        self.assertFalse(is_time_series(self.field['tos']))
        self.assertFalse(is_time_series(self.series['time_bnds']))
        self.assertFalse(is_time_series(xr.DataArray(np.zeros(3), dims='lev')))

    def test_encodings_round_fields_only(self):
        rule = SimpleNamespace(_pycmor_cfg=lambda k: {'netcdf_compression_level': 1}.get(k, True))
        for enc in (get_encoding_with_chunks(self.series), files._encoding_from_dask_chunks(self.series, rule)):
            self.assertNotIn('quantize_mode', enc['so'])
        for enc in (get_encoding_with_chunks(self.field), files._encoding_from_dask_chunks(self.field, rule)):
            self.assertEqual((enc['tos']['quantize_mode'], enc['tos']['significant_digits']), ('BitGroom', 5))

    def test_the_file_declares_rounding_only_where_it_happened(self):
        out = files._add_cf_quantization_metadata(self.series.copy(), SimpleNamespace())
        self.assertNotIn('quantization_info', out.variables)
        self.assertNotIn('quantization', out['so'].attrs)
        both = files._add_cf_quantization_metadata(xr.merge([self.series, self.field]), SimpleNamespace())
        self.assertIn('quantization_info', both.variables)
        self.assertEqual(both['tos'].attrs['quantization_nsd'], 5)
        self.assertNotIn('quantization', both['so'].attrs)


if __name__ == '__main__':
    unittest.main()
