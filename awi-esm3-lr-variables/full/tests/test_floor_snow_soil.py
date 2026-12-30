"""Sea floor depth, sinking fluxes at the floor, soil layers and snow depth where snow (2026-12-30)."""
import sys
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import netCDF4
import numpy as np
import xarray as xr
import yaml

ROOT = Path(__file__).resolve().parents[3]
FULL = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'examples'), str(FULL / 'rules'), str(ROOT / 'src')]
import custom_steps as cs  # noqa: E402
import extra_steps  # noqa: E402
import validate_product  # noqa: E402
from pycmor import awiesm3_lr  # noqa: E402

EDGES = np.array([0., 50., 100., 910., 1040., 2000.])
CENTRES = 0.5 * (EDGES[1:] + EDGES[:-1])
# Wet layers per node: floor at 100, 1040 and 2000 m; the last node has a cavity roof at 100 m.
LEV = np.array([2, 4, 5, 5])
NAN = np.nan


class Rule(dict):
    __getattr__ = dict.__getitem__


class FloorTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.grid, self.raw = str(Path(tmp.name) / 'mesh.nc'), str(Path(tmp.name) / 'expC.fesom.2000.nc')
        xr.Dataset(dict(depth_lev=('ncells', LEV), depth_bnds=('edge', EDGES)),
                   coords=dict(depth=CENTRES)).to_netcdf(self.grid)
        flux = np.full((1, 4, 6), 8.)
        for node, floor in enumerate(LEV):
            flux[0, node, floor] = 0  # as REcoM writes it
            flux[0, node, floor + 1:] = NAN
        flux[0, 3, :2], flux[0, 3, 2] = NAN, 0  # cavity roof
        self.flux = xr.DataArray(flux, dims=('time', 'nod2', 'nz1'), coords=dict(nz1=EDGES), name='expC',
                                 attrs=dict(units='mmolC/m2/s'))
        with netCDF4.Dataset(self.raw, 'w') as ds:
            for name, size in (('time', 1), ('nod2', 4), ('nz1', 6)):
                ds.createDimension(name, size)
            t = ds.createVariable('time', 'f8', ('time',))
            t.units = 'days since 2000-01-01'
            t[:] = [15]
            ds.createVariable('nz1', 'f8', ('nz1',))[:] = EDGES
            ds.createVariable('expC', 'f8', ('time', 'nod2', 'nz1'), fill_value=1e20)[:] = np.nan_to_num(flux, nan=1e20)

    def rule(self, **more):
        return Rule(name='x', grid_file=self.grid, model_variable='expC', lr_missing_at_sea_floor=True, **more)

    def test_deptho_is_the_lower_interface_of_the_deepest_layer(self):
        with xr.open_dataset(self.grid) as mesh:
            lr = cs.compute_deptho(mesh, Rule(model_variable='deptho', depth_lev_counts_levels=True))
            hr = cs.compute_deptho(mesh.assign(depth_lev=mesh.depth_lev - 1), Rule(model_variable='deptho'))
        self.assertEqual(lr.values.tolist(), [100., 1040., 2000., 2000.])
        self.assertEqual(hr.values.tolist(), lr.values.tolist())
        self.assertEqual(lr.attrs['units'], 'm')

    def test_the_deepest_layer_is_missing_not_half_the_flux(self):
        out = awiesm3_lr.transform(self.flux, self.rule(lr_interface_midpoints=True))
        out = out.transpose('time', 'nod2', 'nz1').values[0]
        np.testing.assert_array_equal(out[0], [8, NAN, NAN, NAN, NAN])
        np.testing.assert_array_equal(out[2], [8, 8, 8, 8, NAN])
        # Below the cavity roof the layer mean keeps the 0 of the roof.
        np.testing.assert_array_equal(out[3], [NAN, NAN, 4, 8, NAN])

    def test_fixed_depths_do_not_use_the_zero_at_the_floor(self):
        at = {d: extra_steps.transform_and_target_depth(self.flux, self.rule(lr_target_depth=d)).values[0]
              for d in (100., 1000.)}
        np.testing.assert_array_equal(at[100.], [NAN, 8, 8, 0])
        np.testing.assert_allclose(at[1000.], [NAN, NAN, 8, 8])

    def test_a_field_on_other_levels_is_rejected(self):
        with self.assertRaisesRegex(ValueError, 'interfaces'):
            awiesm3_lr.missing_at_sea_floor(self.flux.isel(nz1=slice(0, 5)), self.rule())

    def test_validation_expects_the_same_missing_cells(self):
        base = dict(lr_source_files=[self.raw])
        for more, level, want in ((dict(lr_target_depth=100.), 0, [None, 8, 8, 0]),
                                  (dict(lr_target_depth=1000.), 0, [None, None, 8, 8]),
                                  (dict(lr_interface_midpoints=True), 1, [None, 8, 8, None]),
                                  (dict(lr_interface_midpoints=True), 3, [None, None, 8, 8])):
            for node, value in enumerate(want):
                with self.subTest(more=more, level=level, node=node):
                    got = validate_product.sample_nc(self.rule(**base, **more), 2000, 1, {'nod2': node}, level)
                    if value is None:
                        self.assertTrue(np.ma.is_masked(got) or not np.isfinite(got), got)
                    else:
                        self.assertFalse(np.ma.is_masked(got))
                        self.assertAlmostEqual(float(got), value)

    def test_every_sinking_flux_rule_masks_the_floor(self):
        rules = yaml.safe_load((FULL / 'rules/recom.yaml').read_text())
        rules = rules if isinstance(rules, list) else rules['rules']
        flux = [r for r in rules if r.get('model_variable') in ('expC', 'expCalc', 'expN', 'expSi')]
        self.assertEqual(len(flux), 8)
        self.assertTrue(all(r['lr_missing_at_sea_floor'] for r in flux))


class SoilAndSnowTests(unittest.TestCase):
    def test_slthick_has_the_fifteen_layers_of_the_soil_profiles(self):
        grid = xr.DataArray(np.ones((1, 3)), dims=('time', 'cell'), name='slt', coords=dict(lat=('cell', [1., 2., 3.])))
        out = cs.compute_slthick(grid, Rule(model_variable='slt'))
        self.assertEqual(dict(out['slt'].sizes), dict(depth=15, cell=3))
        np.testing.assert_allclose(out['slt'], 0.1, rtol=1e-6)
        self.assertEqual(out['depth_bnds'].values[[0, 6, 14]].tolist(), [[0, 0.1], [0.6, 0.7], [1.4, 1.5]])

    def test_monthly_snow_depth_is_weighted_over_the_days_with_snow(self):
        time = [datetime(2001, 1, 1, 12) + timedelta(days=i) for i in range(31)]
        snow, ice = np.full((31, 3), NAN), np.full((31, 3), NAN)
        snow[:10, 0], ice[:10, 0] = 0.4, 0.5
        snow[10:20, 0], ice[10:20, 0] = 0.1, 1.0
        snow[20:, 0], ice[20:, 0] = 0.0005, 1.0  # bare ice, less than 1 mm
        snow[:, 1], ice[:, 1] = 0.0, 1.0  # never snow

        def field(values, name):
            return xr.DataArray(values.astype('f4'), dims=('time', 'nod2'), coords=dict(time=time), name=name)
        rule = Rule(model_variable='h_snow', snow_cover_threshold=0.001)
        daily = cs.mask_snow_free(field(snow, 'h_snow'), rule)
        self.assertEqual(np.isfinite(daily.values).sum(0).tolist(), [20, 0, 0])
        self.assertIn('0.001 m', daily.attrs['processing_note'])

        def month(data, _):
            return data.sum('time').expand_dims(time=[time[15]]) / 31
        with patch.object(cs, '_load_secondary_mf', return_value=field(ice, 'a_ice')), \
                patch('pycmor.std_lib.timeaverage.timeavg', side_effect=month):
            out = cs.ice_area_weighted_time_mean(daily, rule)
        self.assertAlmostEqual(float(out[0, 0]), (10 * .4 * .5 + 10 * .1) / (10 * .5 + 10), places=6)
        self.assertTrue(np.isnan(out.values[0, 1:]).all())
        self.assertIn('with more than 0.001 m of snow', out.attrs['processing_note'])

    def test_snow_depth_rules_mask_bare_ice_before_the_time_mean(self):
        base = FULL.parent
        for path in (base / 'core_seaice/cmip7xml_awiesm3-lr_seaice.yaml',
                     base / 'cap7_seaice/cmip7xml_awiesm3-lr_cap7_seaice.yaml'):
            doc = yaml.safe_load(path.read_text())
            rule, = [r for r in doc['rules'] if '.snd.' in r['compound_name']]
            steps, = [p['steps'] for p in doc['pipelines'] if p['name'] == rule['pipelines'][0]]
            mask = next(i for i, s in enumerate(steps) if s.endswith(':mask_snow_free'))
            self.assertEqual(steps[mask + 1], 'pycmor.std_lib.timeaverage.timeavg')


if __name__ == '__main__':
    unittest.main()
