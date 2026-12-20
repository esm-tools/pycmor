import unittest
from pathlib import Path

import yaml

RULES = Path(__file__).resolve().parents[2] / 'lrcs_seaice/cmip7xml_awiesm3-lr_lrcs_seaice.yaml'
BUDGET = {
    'sidmassgrowthwat': 'sidm_gwat', 'sidmassgrowthbot': 'sidm_gbot', 'sidmassgrowthsi': 'sidm_si',
    'sidmassmelttop': 'sidm_mtop', 'sidmassmeltbot': 'sidm_mbot',
    'sisndmassdyn': 'sisn_dyn', 'sisndmasssi': 'sisn_si',
}


class SeaIceBudgetRuleTests(unittest.TestCase):
    def setUp(self):
        self.rules = yaml.safe_load(RULES.read_text())['rules']

    def test_budget_terms_read_their_fesom_stream_unscaled(self):
        by_name = {r['name']: r for r in self.rules}
        for name, stream in BUDGET.items():
            rule = by_name[name]
            self.assertEqual(rule['compound_name'], f'seaIce.{name}.tavg-u-hxy-si.mon.glb')
            self.assertEqual(rule['model_variable'], stream)
            self.assertIn(stream, rule['inputs'][0]['pattern'])
            self.assertEqual(rule['scale_factor'], 1.0)
            self.assertEqual(rule['scaled_units'], 'kg m-2 s-1')

    def test_sidmassth_prefers_the_budget_sum_and_falls_back_to_thdgrice(self):
        routes = [r for r in self.rules if r['compound_name'] == 'seaIce.sidmassth.tavg-u-hxy-si.mon.glb']
        self.assertEqual([r['model_variable'] for r in routes], ['sidm_th', 'thdgrice'])
        self.assertEqual([r['scale_factor'] for r in routes], [1.0, 910.0])
        self.assertEqual(len({r.get('grid_label') for r in routes}), 1)  # one grid: first READY wins


if __name__ == '__main__':
    unittest.main()
