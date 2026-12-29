"""F74-F77: monthly sea-ice means (Pavan, 2026-12-29)."""
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import cftime
import numpy as np
import xarray as xr
import yaml

import full_cmorization as f
from scientific_review import review_document

REPO = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location('seaice_mean_custom', REPO/'examples/custom_steps.py')
CUSTOM = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CUSTOM)
REVIEW = json.loads((Path(__file__).resolve().parents[1]/'config/scientific_review.json').read_text())
CONFIG = {'scientific_profile': REVIEW['profile']}
IDENTITY = {'fesom_sha256': REVIEW['fesom_sha256']}
DREQ = SimpleNamespace(frequency='mon', cell_methods='area: time: mean where sea_ice',
                       table_header=SimpleNamespace(approx_interval=30.))


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def days(n_jan=31, n_feb=28):
    return [cftime.DatetimeGregorian(2001, 1, d, 12) for d in range(1, n_jan+1)] + \
           [cftime.DatetimeGregorian(2001, 2, d, 12) for d in range(1, n_feb+1)]


def field(values, time, name='x'):
    return xr.DataArray(np.asarray(values, dtype='f8'), dims=('time', 'nod2'), coords={'time': time}, name=name)


def rule(**kw):
    return Rule(cmor_variable='x', data_request_variable=DREQ, aice_path='/a', aice_pattern='a', **kw)


class StepTests(unittest.TestCase):
    def setUp(self):
        t = days()
        a = np.full((59, 3), np.nan)
        a[:, 0] = 0.5                 # ice every day
        a[:10, 1] = 0.9               # ice on the first 10 January days only
        a[:10, 1][:5] = 0.1
        self.time, self.a_ice = t, field(a, t, 'a_ice')

    def test_ice_area_weighted_mean(self):
        x = np.where(np.isfinite(self.a_ice.values), 1.0, np.nan)
        x[:5, 1], x[5:10, 1] = 3.0, 1.0
        with patch.object(CUSTOM, '_load_secondary_mf', return_value=self.a_ice):
            out = CUSTOM.ice_area_weighted_time_mean(field(x, self.time), rule())
        self.assertEqual(out.sizes['time'], 2)
        # (5*0.1*3 + 5*0.9*1) / (5*0.1 + 5*0.9) = 6/5; the plain mean would be 2.
        np.testing.assert_allclose(out.values[0], [1.0, 1.2, np.nan])
        np.testing.assert_allclose(out.values[1], [1.0, np.nan, np.nan])

    def test_ice_time_share_and_period_mask(self):
        monthly = [cftime.DatetimeGregorian(2001, 1, 16, 12), cftime.DatetimeGregorian(2001, 2, 15)]
        m_ice = field([[2.0, 3.1, np.nan], [2.0, np.nan, np.nan]], monthly)
        with patch.object(CUSTOM, '_load_secondary_mf', return_value=self.a_ice):
            out = CUSTOM.scale_by_ice_time_share(m_ice, rule())
            np.testing.assert_allclose(out.values, [[2.0, 1.0, np.nan], [2.0, np.nan, np.nan]])
            masked = CUSTOM.mask_where_no_seaice_in_period(field(np.zeros((2, 3)), monthly), rule())
            with self.assertRaisesRegex(ValueError, 'not sent daily'):
                CUSTOM.scale_by_ice_time_share(field([[2.0, np.nan, np.nan]]*2, monthly), rule())
            zero = CUSTOM.zero_where_no_seaice_in_period(field([[2.0, np.nan, np.nan]]*2, monthly), rule())
            np.testing.assert_array_equal(zero.values, [[2.0, np.nan, 0.0], [2.0, 0.0, 0.0]])
            # apnd is a whole-month mean: divide by a_ice with the 21 ice-free days as 0.
            pond = CUSTOM.combine_with_ice_concentration(field([[0.1, 0.05, np.nan]]*2, monthly),
                                                         rule(ice_concentration_operation='divide'))
            np.testing.assert_allclose(pond.values[0], [0.2, 0.05/(5.0/31), np.nan])
        np.testing.assert_array_equal(np.isnan(masked.values), [[False, False, True], [False, True, True]])

    def test_budget_sum_and_cap(self):
        monthly = [cftime.DatetimeGregorian(2001, 1, 16, 12), cftime.DatetimeGregorian(2001, 2, 15)]
        cut = field([[1.0, 2.0, 0.0], [0.0, 0.0, 0.0]], monthly, 'sidc_cut')
        with patch.object(CUSTOM, '_load_secondary_mf', return_value=cut):
            out = CUSTOM.add_secondary_field(field(np.ones((2, 3)), monthly), Rule(addend_path='/a', addend_pattern='c'))
        np.testing.assert_allclose(out.values, [[2, 3, 1], [1, 1, 1]])
        with patch.object(CUSTOM, '_load_secondary_mf', return_value=cut.isel(time=[0])), \
                self.assertRaisesRegex(ValueError, 'different records'):
            CUSTOM.add_secondary_field(field(np.ones((2, 3)), monthly), Rule(addend_path='/a', addend_pattern='c'))
        capped = CUSTOM.clip_to_maximum(field([[356.0, 50.0, np.nan]], monthly[:1]), Rule(clip_maximum=100.))
        np.testing.assert_allclose(capped.values, [[100.0, 50.0, np.nan]])


class ReviewTests(unittest.TestCase):
    def review(self, compound, **fields):
        fields.setdefault('inputs', [dict(path='/exp/outdata/fesom', pattern='x')])
        return review_document({'rules': [dict(compound_name=compound, **fields)]}, IDENTITY, CONFIG)['rules'][0]

    def test_flags(self):
        r = self.review('seaIce.sithick.tavg-u-hxy-si.mon.glb')
        self.assertEqual((r['lr_seaice_mean'], r['aice_path'], r['aice_pattern']),
                         ('ice_area_weighted', '/exp/outdata/fesom', r'a_ice\.fesom\.\d{4}\.nc'))
        r = self.review('seaIce.rlds.tavg-u-hxy-si.mon.glb', aice_path='/fesom', aice_pattern='a_ice')
        self.assertEqual((r['lr_seaice_mean'], r['aice_path']), ('ice_area_weighted', '/fesom'))
        self.assertNotIn('lr_seaice_mean', self.review('seaIce.sithick.tavg-u-hxy-si.day.glb'))
        r = self.review('seaIce.simass.tavg-u-hxy-si.mon.glb', scale_factor=917.)
        self.assertEqual((r['lr_seaice_mean'], r['lr_seaice_mask_period'], r['scale_factor']),
                         ('ice_time_share', True, 910.))
        self.assertEqual(self.review('seaIce.snw.tavg-u-hxy-si.mon.glb')['lr_seaice_mean'], 'ice_free_days_zero')
        self.assertEqual(self.review('seaIce.simpconc.tavg-u-hxy-si.mon.glb', scientific_repairs=['F21'])['clip_maximum'], 100.)

    def test_budget_routes_come_first_and_the_fallback_keeps_gaps(self):
        rules = yaml.safe_load((REPO/'awi-esm3-lr-variables/lrcs_seaice/cmip7xml_awiesm3-lr_lrcs_seaice.yaml').read_text())['rules']
        for name, new, add, old in [('sidconcth', 'sidc_th', None, 'thdgrarea'), ('sidconcdyn', 'sidc_dyn', 'sidc_cut', 'dyngrarea'),
                                    ('sidmassdyn', 'sidm_dyn', 'sidm_cut', 'dyngrice')]:
            routes = [r for r in rules if r['compound_name'].startswith(f'seaIce.{name}.')]
            self.assertEqual([r['model_variable'] for r in routes], [new, old])
            self.assertEqual(routes[0].get('addend_variable'), add)
            mass = name == 'sidmassdyn'
            first, last = (self.review(r['compound_name'], **{k: v for k, v in r.items() if k != 'compound_name'}) for r in routes)
            self.assertEqual(first.get('lr_seaice_mask_period', False), mass)
            self.assertNotIn('lr_seaice_mean', first)
            self.assertEqual(last.get('lr_seaice_mean'), None if mass else 'zero_without_ice')
            self.assertEqual(first.get('scale_factor'), 1.0 if mass else None)

    def test_snm_is_a_loss(self):
        # CMIP7: "Always negative or zero" (F81). The melt term first, the clipped growth rate as fallback.
        doc = yaml.safe_load((REPO/'awi-esm3-lr-variables/lrcs_seaice/cmip7xml_awiesm3-lr_lrcs_seaice.yaml').read_text())
        routes = [r for r in doc['rules'] if r['compound_name'].startswith('seaIce.snm.')]
        self.assertEqual([r['model_variable'] for r in routes], ['sisn_mlt', 'thdgrsnw'])
        first, last = (self.review(r['compound_name'], **{k: v for k, v in r.items() if k != 'compound_name'}) for r in routes)
        self.assertEqual((first['scale_factor'], first['lr_seaice_mask_period']), (1.0, True))
        self.assertEqual((last['scale_factor'], last.get('lr_seaice_mask_period')), (290., None))
        steps, = [p['steps'] for p in doc['pipelines'] if p['name'] == routes[1]['pipelines'][0]]
        self.assertTrue(any(s.endswith(':clip_positive_to_zero') for s in steps))
        self.assertFalse(any(s.endswith(':clip_negative_to_zero') for s in steps))

    def test_clip_positive_to_zero(self):
        data = xr.DataArray([-2., 0., 3., np.nan], dims='x', attrs={'units': 'kg m-2 s-1'}, name='snm')
        out = CUSTOM.clip_positive_to_zero(data, {})
        np.testing.assert_array_equal(out.values, [-2., 0., 0., np.nan])
        self.assertEqual((out.name, out.attrs), ('snm', data.attrs))



class InstallTests(unittest.TestCase):
    CUSTOM = 'script:///repo/examples/custom_steps.py'

    def install(self, steps, **flags):
        doc = dict(rules=[dict(compound_name='seaIce.x.tavg-u-hxy-si.mon.glb', pipelines=['p'], aice_pattern='a', **flags)],
                   pipelines=[dict(name='p', steps=list(steps))])
        f.install_seaice_steps(doc, {'repo': '/repo'})
        self.assertEqual(doc['rules'][0]['pipelines'], ['p_seaice_mean'])
        return [s.replace(self.CUSTOM+':', '') for s in doc['pipelines'][-1]['steps']]

    def test_pipelines(self):
        t = f.TIMEAVG_STEP
        get = 'pycmor.std_lib.generic.get_variable'
        mask = self.CUSTOM+':mask_where_no_seaice'
        self.assertEqual(self.install(['load', get, t, 'save'], lr_seaice_mean='ice_area_weighted'),
                         ['load', get, 'ice_area_weighted_time_mean', 'save'])
        self.assertEqual(self.install(['load', get, self.CUSTOM+':regrid_oifs_to_fesom', mask, t, 'save'],
                                      lr_seaice_mean='ice_area_weighted'),
                         ['load', get, 'reduce_to_ice_concentration_records', 'regrid_oifs_to_fesom', 'mask_where_no_seaice',
                          'ice_area_weighted_time_mean', 'save'])
        self.assertEqual(self.install(['load', get, 'scale', mask, t, 'save'], lr_seaice_mean='ice_time_share',
                                      lr_seaice_mask_period=True),
                         ['load', get, 'scale', 'scale_by_ice_time_share', t, 'mask_where_no_seaice_in_period', 'save'])
        self.assertEqual(self.install(['load', get, 'scale', mask, t, 'save'], lr_seaice_mean='ice_free_days_zero',
                                      lr_seaice_mask_period=True),
                         ['load', get, 'scale', 'nan_to_zero', t, 'mask_where_no_seaice_in_period', 'save'])
        self.assertEqual(self.install(['load', get, 'scale', t, 'save'], addend_pattern='c', lr_seaice_mask_period=True),
                         ['load', get, 'add_secondary_field', 'scale', t, 'mask_where_no_seaice_in_period', 'save'])
        self.assertEqual(self.install(['load', get, self.CUSTOM+':nan_to_zero', t, 'save'], lr_seaice_mean='zero_without_ice'),
                         ['load', get, 'zero_where_no_seaice_in_period', t, 'save'])
        self.assertEqual(self.install(['load', get, 'divide', t, 'save'], clip_maximum=100.),
                         ['load', get, 'divide', t, 'clip_to_maximum', 'save'])

    def test_default_pipeline_and_refusals(self):
        doc = dict(rules=[dict(compound_name='seaIce.sithick.tavg-u-hxy-si.mon.glb', pipelines=['d'],
                               lr_seaice_mean='ice_area_weighted', aice_pattern='a')],
                   pipelines=[dict(name='d', uses='pycmor.core.pipeline.DefaultPipeline')])
        f.install_seaice_steps(doc, {'repo': '/repo'})
        steps = doc['pipelines'][-1]['steps']
        self.assertNotIn(f.TIMEAVG_STEP, steps)
        self.assertIn(self.CUSTOM+':ice_area_weighted_time_mean', steps)
        with self.assertRaisesRegex(ValueError, 'one daily ice mask'):
            self.install(['load', f.TIMEAVG_STEP], lr_seaice_mean='ice_free_days_zero')
        with self.assertRaisesRegex(ValueError, 'no a_ice input'):
            f.install_seaice_steps(dict(rules=[dict(pipelines=['p'], lr_seaice_mean='ice_area_weighted')],
                                        pipelines=[dict(name='p', steps=[f.TIMEAVG_STEP])]), {'repo': '/r'})
        untouched = dict(rules=[dict(pipelines=['p'])], pipelines=[dict(name='p', steps=['x'])])
        f.install_seaice_steps(untouched, {})
        self.assertEqual(untouched['pipelines'], [dict(name='p', steps=['x'])])


if __name__ == '__main__':
    unittest.main()
