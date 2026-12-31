"""Falling snow in cli, clivi and clwvi, no copied stratiform cloud, sublimation over sea ice (2026-12-31)."""
import json
import sys
import unittest
from pathlib import Path

import numpy as np
import xarray as xr
import yaml

FULL = Path(__file__).resolve().parents[1]
REPO = FULL.parents[1]
sys.path[:0] = [str(REPO / 'examples'), str(FULL / 'scripts'), str(REPO / 'src')]
import custom_steps as cs  # noqa: E402
from scientific_review import review_document  # noqa: E402

LR = REPO / 'awi-esm3-lr-variables'
REVIEW = json.loads((FULL / 'config/scientific_review.json').read_text())
CONFIG = {'scientific_profile': REVIEW['profile']}
IDENTITY = {'fesom_sha256': REVIEW['fesom_sha256']}
REQUEST = json.loads((REPO / 'src/pycmor/data/cmip7/all_var_info.json').read_text())['Compound Name']
SNOW = {'atmos.cli.tavg-al-hxy-u.mon.glb': ['cli', 'cswc'],
        'atmos.clivi.tavg-u-hxy-u.mon.glb': ['tciw', 'tcsw'],
        'atmos.clwvi.tavg-u-hxy-u.mon.glb': ['tclw', 'tciw', 'tcsw'],
        'atmos.clivi.tavg-u-hxy-u.day.glb': ['clivi', 'tcsw'],
        'atmos.clwvi.tavg-u-hxy-u.day.glb': ['tclw', 'clivi', 'tcsw']}


class Rule(dict):
    __getattr__ = dict.__getitem__


def documents():
    for path in ('core_atm/cmip7xml_awiesm3-lr_atmos.yaml', 'cap7_atm/cmip7xml_awiesm3-lr_cap7_atm.yaml',
                 'lrcs_seaice/cmip7xml_awiesm3-lr_lrcs_seaice.yaml'):
        yield yaml.safe_load((LR / path).read_text())


def routes(compound):
    return [(r, d) for d in documents() for r in d['rules'] if r['compound_name'] == compound]


class SnowTests(unittest.TestCase):
    def test_the_rule_with_snow_comes_first_and_the_other_says_what_is_missing(self):
        for compound, terms in SNOW.items():
            with self.subTest(compound):
                (first, doc), (last, _) = routes(compound)
                self.assertEqual(first['summed_variables'], terms)
                # one input per term, so a run without the snow cannot use this rule
                self.assertEqual(len(first['inputs']), len(terms))
                self.assertIn(terms[-1], first['inputs'][-1]['pattern'])
                # a rule comment replaces the request comment, so it has to repeat it
                for rule, text in ((first, 'Falling snow is included,'), (last, 'Falling snow is not included,')):
                    comment = rule['variable_attributes']['comment']
                    self.assertTrue(comment.startswith(REQUEST[compound]['comment'].strip() + ' ' + text), comment)
                self.assertNotIn('cswc', str(last['inputs']) + str(last.get('second_input_pattern')))
                self.assertEqual([first.get(k) for k in ('grid_label', 'grid', 'ps_pattern')],
                                 [last.get(k) for k in ('grid_label', 'grid', 'ps_pattern')])
                steps, = [p['steps'] for p in doc['pipelines'] if p['name'] == first['pipelines'][0]]
                self.assertTrue(steps[1].endswith(':sum_variables'))
                self.assertEqual(any(s.endswith(':add_hybrid_sigma_coordinate') for s in steps), '.cli.' in compound)

    def test_the_snow_is_added(self):
        data = xr.Dataset({n: ('cell', np.array(v), {'units': 'kg m-2'})
                           for n, v in dict(tclw=[1., 0.], tciw=[2., 0.], tcsw=[4., 3.]).items()})
        rule = Rule(model_variable='tclw', summed_variables=SNOW['atmos.clwvi.tavg-u-hxy-u.mon.glb'])
        np.testing.assert_array_equal(cs.sum_variables(data, rule), [7., 3.])
        with self.assertRaisesRegex(ValueError, 'not in input'):
            cs.sum_variables(data.drop_vars('tcsw'), rule)

    def test_no_copies_of_the_total_cloud(self):
        excluded = yaml.safe_load((FULL / 'config/exclusions.yaml').read_text())['exclusions']
        for name in ('cls', 'clis', 'clws'):
            compound = f'atmos.{name}.tavg-al-hxy-u.mon.glb'
            self.assertEqual(routes(compound), [])
            self.assertEqual(excluded[compound]['category'], 'not_simulated')
            with self.assertRaisesRegex(ValueError, 'SCIENTIFIC_MAPPING_DISABLED: F99'):
                review_document({'rules': [dict(compound_name=compound)]}, IDENTITY, CONFIG)

    def test_sublimation_over_sea_ice_is_the_fesom_term(self):
        (rule, _), = routes('seaIce.sbl.tavg-u-hxy-si.mon.glb')
        self.assertEqual((rule['model_variable'], rule['scale_factor']), ('sisn_sbl', 1.0))
        self.assertIn('sisn_sbl', rule['inputs'][0]['pattern'])
        out = review_document({'rules': [rule]}, IDENTITY, CONFIG)['rules'][0]
        self.assertTrue(out['lr_seaice_mask_period'])
        self.assertLessEqual({'F58', 'F97'}, {r['id'] for r in out['lr_scientific_review']})


if __name__ == '__main__':
    unittest.main()
