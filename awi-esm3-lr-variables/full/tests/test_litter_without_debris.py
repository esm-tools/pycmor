"""LR litter pools lose the coarse woody debris that CMIPoutput.cpp adds to them (Jan, 2026-12-28)."""
import importlib.util
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

import numpy as np
import yaml

import full_cmorization as f


ROOT = Path(__file__).resolve().parents[1]
REPO = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location('litter_custom_steps', REPO / 'examples/custom_steps.py')
CUSTOM = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CUSTOM)
SPEC = importlib.util.spec_from_file_location('litter_raw_adapter', ROOT / 'rules/raw_adapter.py')
RAW = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RAW)

MONTHS = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'
WANT = {
    'land.cLitter.tavg-u-hxy-lnd.mon.glb': 'cLitterCwd_monthly.out',
    'land.cLitterSurf.tavg-u-hxy-lnd.mon.glb': 'cLitterCwd_monthly.out',
    'land.nLitter.tavg-u-hxy-lnd.mon.glb': 'nLitterCwd_monthly.out',
    'land.nLitterSurf.tavg-u-hxy-lnd.mon.glb': 'nLitterCwd_monthly.out',
}


def table(directory, name, rows, decimals=4):
    lines = [f'Lon Lat Year {MONTHS}'] + [
        f'{lon} {lat} 1900 ' + ' '.join(f'{v:.{decimals}f}' for v in values) for lon, lat, values in rows]
    (directory / f'{name}_monthly.out').write_text('\n'.join(lines) + '\n')


def rule(base, name, cwd):
    # The catalogue pattern as the LR plan writes it into the recipes.
    r = SimpleNamespace(inputs=[SimpleNamespace(path=base, pattern_str=f'**/{name}_monthly.out')],
                        name=f'{name}_mon', model_variable='Total', source_units='kg m-2',
                        cwd_file=f'{cwd}_monthly.out')
    r.get = lambda key, default=None: getattr(r, key, default)
    return r


class LitterWithoutDebrisTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name) / '19000101-19041231'
        self.base.mkdir()
        table(self.base, 'cLitter', [(10.0, 50.0, [3.0] * 12), (20.0, 40.0, [1.0] * 12)])
        table(self.base, 'cLitterCwd', [(10.0, 50.0, [2.25] * 12), (20.0, 40.0, [1.0001] * 12)])

    def tearDown(self):
        self.tmp.cleanup()

    def convert(self, name, cwd):
        r = rule(self.base, name, cwd)
        return CUSTOM.subtract_lpjguess_cwd(CUSTOM.load_lpjguess_monthly(None, r), r)['Total']

    def test_litter_minus_coarse_woody_debris(self):
        value = self.convert('cLitter', 'cLitterCwd')
        np.testing.assert_allclose(value.values[:, 0], 0.75)
        self.assertTrue((value.values[:, 1] == 0.0).all())
        self.assertEqual(value.attrs['units'], 'kg m-2')

    def test_more_debris_than_litter_is_an_error(self):
        table(self.base, 'cLitterCwd', [(10.0, 50.0, [3.5] * 12), (20.0, 40.0, [0.0] * 12)])
        with self.assertRaisesRegex(ValueError, 'down to'):
            self.convert('cLitter', 'cLitterCwd')

    def test_nitrogen_allows_only_its_own_rounding(self):
        table(self.base, 'nLitter', [(10.0, 50.0, [0.01] * 12), (20.0, 40.0, [0.01] * 12)], decimals=6)
        table(self.base, 'nLitterCwd', [(10.0, 50.0, [0.009] * 12), (20.0, 40.0, [0.010001] * 12)], decimals=6)
        self.assertTrue((self.convert('nLitter', 'nLitterCwd').values[:, 1] == 0.0).all())
        table(self.base, 'nLitterCwd', [(10.0, 50.0, [0.009] * 12), (20.0, 40.0, [0.010002] * 12)], decimals=6)
        with self.assertRaisesRegex(ValueError, 'down to'):
            self.convert('nLitter', 'nLitterCwd')

    def test_plan_pins_the_debris_table_too(self):
        rep = f.module(REPO / 'examples/repoint_hr_year.py', 'litter_repointer')
        doc = {'inherit': {}, 'rules': [{'compound_name': 'land.cLitter.tavg-u-hxy-lnd.mon.glb',
               'inputs': [{'path': self.tmp.name, 'pattern': '**/cLitter_monthly.out'}],
               'cwd_file': 'cLitterCwd_monthly.out'}]}
        files = f.dependencies(doc, 1900, rep)
        self.assertIn(self.base / 'cLitterCwd_monthly.out', files)
        (self.base / 'cLitterCwd_monthly.out').unlink()
        doc['rules'][0]['inputs'][0]['pattern'] = '**/cLitter_monthly.out'
        with self.assertRaisesRegex(ValueError, 'MISSING_SECONDARY'):
            f.dependencies(doc, 1900, rep)

    def test_every_lr_litter_pool_subtracts_its_debris(self):
        seen = {}
        for path in sorted((REPO / 'awi-esm3-lr-variables').glob('*/cmip7xml*.yaml')):
            doc = yaml.safe_load(path.read_text())
            pipelines = {p['name']: p for p in doc.get('pipelines') or []}
            for r in doc['rules']:
                names = r.get('pipelines') or (doc.get('inherit') or {}).get('pipelines') or []
                steps = [s for name in names for s in pipelines.get(name, {}).get('steps', [])]
                if r['compound_name'] in WANT:
                    self.assertTrue(steps[0].endswith(':load_lpjguess_monthly'), r['name'])
                    self.assertTrue(steps[1].endswith(':subtract_lpjguess_cwd'), r['name'])
                    seen[r['compound_name']] = r['cwd_file']
                else:
                    self.assertFalse(any(s.endswith(':subtract_lpjguess_cwd') for s in steps), r['name'])
        self.assertEqual(seen, WANT)

    def test_raw_route_does_not_publish_litter_with_debris(self):
        for compound in WANT:
            with self.assertRaisesRegex(ValueError, 'SUPERSEDED'):
                RAW.materialize({'compound_name': compound, 'pipelines': ['lr_lpj']}, {})


if __name__ == '__main__':
    unittest.main()
