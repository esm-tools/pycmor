"""LR nVeg, nLand and fNloss are summed from their parts (Jan, 2026-12-29, F78); F79 stays unpublished."""
import importlib.util
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest

import numpy as np
import yaml

import full_cmorization as f


ROOT = Path(__file__).resolve().parents[1]
REPO = Path(__file__).resolve().parents[3]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


CUSTOM = load('nitrogen_custom_steps', REPO / 'examples/custom_steps.py')
RAW = load('nitrogen_raw_adapter', ROOT / 'rules/raw_adapter.py')

MONTHS = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'
VEG = ['nLeaf', 'nRoot', 'nStem', 'nOther']
WANT = {
    'land.nVeg.tavg-u-hxy-lnd.mon.glb': VEG,
    'land.nLand.tavg-u-hxy-lnd.mon.glb': VEG + ['nLitter', 'nSoil', 'nProduct', 'nMineral'],
    'land.fNloss.tavg-u-hxy-lnd.mon.glb': ['fNgas', 'fNleach'],
}


def table(directory, name, rows):
    lines = [f'Lon Lat Year {MONTHS}'] + [
        f'{lon} {lat} 1900 ' + ' '.join(f'{v:.6f}' for v in values) for lon, lat, values in rows]
    (directory / f'{name}_monthly.out').write_text('\n'.join(lines) + '\n')


class NitrogenTotalsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.base = Path(self.tmp.name) / '19000101-19041231'
        self.base.mkdir()
        for i, name in enumerate(VEG):
            table(self.base, name, [(10.0, 50.0, [0.1 * 2**i] * 12), (20.0, 40.0, [0.01 * m for m in range(12)])])

    def tearDown(self):
        self.tmp.cleanup()

    def convert(self, **extra):
        r = SimpleNamespace(inputs=[SimpleNamespace(path=self.base, pattern_str='**/nLeaf_monthly.out')],
                            name='nVeg_mon', model_variable='Total', source_units='kg m-2', **extra)
        r.get = lambda key, default=None: getattr(r, key, default)
        return CUSTOM.add_lpjguess_tables(CUSTOM.load_lpjguess_monthly(None, r), r)['Total']

    def test_every_part_is_added_once(self):
        value = self.convert(add_files=[f'{n}_monthly.out' for n in VEG[1:]])
        np.testing.assert_allclose(value.values[:, 0], 1.5)
        np.testing.assert_allclose(value.values[:, 1], 0.04 * np.arange(12))
        self.assertEqual(value.attrs['units'], 'kg m-2')

    def test_parts_with_other_cells_are_an_error(self):
        table(self.base, 'nRoot', [(10.0, 50.0, [0.1] * 12), (30.0, 40.0, [0.1] * 12)])
        with self.assertRaisesRegex(ValueError, 'same cells and months'):
            self.convert(add_files=['nRoot_monthly.out'])
        with self.assertRaisesRegex(ValueError, 'needs add_files'):
            self.convert()

    def test_plan_pins_every_part(self):
        rep = f.module(REPO / 'examples/repoint_hr_year.py', 'nitrogen_repointer')
        doc = {'inherit': {}, 'rules': [{'compound_name': 'land.nVeg.tavg-u-hxy-lnd.mon.glb',
               'inputs': [{'path': self.tmp.name, 'pattern': '**/nLeaf_monthly.out'}],
               'add_files': [f'{n}_monthly.out' for n in VEG[1:]]}]}
        files = f.dependencies(doc, 1900, rep)
        self.assertLessEqual({self.base / f'{n}_monthly.out' for n in VEG}, set(files))
        (self.base / 'nOther_monthly.out').unlink()
        doc['rules'][0]['inputs'][0]['pattern'] = '**/nLeaf_monthly.out'
        with self.assertRaisesRegex(ValueError, 'MISSING_SECONDARY'):
            f.dependencies(doc, 1900, rep)

    def test_recipes_add_the_right_parts(self):
        seen = {}
        for path in sorted((REPO / 'awi-esm3-lr-variables').glob('*/cmip7xml*.yaml')):
            doc = yaml.safe_load(path.read_text())
            pipelines = {p['name']: p for p in doc.get('pipelines') or []}
            for r in doc['rules']:
                names = r.get('pipelines') or (doc.get('inherit') or {}).get('pipelines') or []
                steps = [s for name in names for s in pipelines.get(name, {}).get('steps', [])]
                sums = any(s.endswith(':add_lpjguess_tables') for s in steps)
                self.assertEqual(sums, r['compound_name'] in WANT, r['name'])
                if sums:
                    self.assertTrue(steps[1].endswith(':add_lpjguess_tables'), r['name'])
                    first = r['inputs'][0]['pattern'].rsplit('/', 1)[1]
                    seen[r['compound_name']] = [n.replace('_monthly.out', '') for n in [first] + r['add_files']]
        self.assertEqual(seen, WANT)

    def test_raw_route_does_not_publish_the_wrong_totals(self):
        for compound in WANT:
            with self.assertRaisesRegex(ValueError, 'SUPERSEDED'):
                RAW.materialize({'compound_name': compound, 'pipelines': ['lr_lpj']}, {})

    def test_wrong_litter_fluxes_stay_blocked(self):
        findings = json.loads((ROOT / 'config/scientific_review.json').read_text())['findings']
        blocked = {p for r in findings if r['id'] == 'F79' for p in r['products'] if r['action'] == 'blocked_invalid_mapping'}
        self.assertEqual(blocked, {f'land.{v}.tavg-u-hxy-lnd.mon.glb' for v in ('fLitterSoil', 'fNLitterSoil', 'fLitterFire', 'fVegFire')})


if __name__ == '__main__':
    unittest.main()
