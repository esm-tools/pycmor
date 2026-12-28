"""huss day/mon from hourly dewpoint and pressure; cLitterLut withdrawn (Jan, 2026-12-28)."""
import json
from pathlib import Path
import unittest

from scientific_review import review_document


LR = Path(__file__).resolve().parents[2]
REVIEW = json.loads((LR/'full/config/scientific_review.json').read_text())
PROFILE = 'awiesm3-v3.5.2-cc-94377dfc'
IDENTITY = dict(fesom_sha256=REVIEW['compatible_profiles'][PROFILE]['fesom_sha256'], vector_frame='geographic')
CONFIG = dict(scientific_profile=PROFILE)


def reviewed(compound, first, second):
    rule = dict(compound_name=compound, inputs=[dict(path='/run/outdata/oifs', pattern=first)],
                second_input_pattern=second, grid_label='g271')
    return review_document({'rules': [rule]}, IDENTITY, CONFIG)['rules'][0]


class HumidityAndLitterReviewTests(unittest.TestCase):
    def test_daily_and_monthly_huss_start_from_the_hourly_fields(self):
        for frequency in ('day', 'mon'):
            rule = reviewed(f'atmos.huss.tavg-h2m-hxy-u.{frequency}.glb',
                            r'atm_remapped_1m_2d_.*\.nc', r'atm_remapped_1m_sp_.*\.nc')
            self.assertEqual(rule['inputs'][0]['pattern'], r'atmos_1h_sfc_2d_.*\.nc')
            self.assertEqual(rule['second_input_pattern'], r'atmos_1h_sfc_sp_.*\.nc')
            self.assertEqual(rule['grid_label'], 'g235')
            self.assertIn('hourly mean dewpoint and surface pressure', rule['variable_attributes']['comment'])

    def test_point_huss_keeps_its_own_inputs(self):
        rule = reviewed('atmos.huss.tpt-h2m-hxy-u.3hr.glb', r'atmos_3h_pt_2d_.*\.nc', r'atmos_3h_pt_sp_.*\.nc')
        self.assertEqual(rule['inputs'][0]['pattern'], r'atmos_3h_pt_2d_.*\.nc')
        self.assertEqual(rule['grid_label'], 'g271')

    def test_litter_on_land_use_tiles_is_withdrawn(self):
        with self.assertRaisesRegex(ValueError, 'SCIENTIFIC_MAPPING_DISABLED: F69'):
            review_document({'rules': [dict(compound_name='land.cLitterLut.tpt-u-hxy-multi.yr.glb')]},
                            IDENTITY, CONFIG)

    def test_lai_on_land_use_tiles_and_npp_parts_are_withdrawn(self):
        for compound, finding in (('land.laiLut.tavg-u-hxy-multi.mon.glb', 'F70'),
                                  ('land.nppLeaf.tavg-u-hxy-lnd.mon.glb', 'F71'),
                                  ('land.nppRoot.tavg-u-hxy-lnd.mon.glb', 'F71'),
                                  ('land.nppStem.tavg-u-hxy-lnd.mon.glb', 'F71'),
                                  ('land.nppOther.tavg-u-hxy-lnd.mon.glb', 'F71')):
            with self.assertRaisesRegex(ValueError, f'SCIENTIFIC_MAPPING_DISABLED: {finding}'):
                review_document({'rules': [dict(compound_name=compound)]}, IDENTITY, CONFIG)


if __name__ == '__main__':
    unittest.main()
