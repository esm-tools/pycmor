from pathlib import Path
import tempfile
import unittest

from run_kind import atmosphere_only


class RunKindTests(unittest.TestCase):
    def run_dir(self, fesom_output=False, amip=False):
        root = Path(tempfile.mkdtemp())
        (root/'outdata/oifs').mkdir(parents=True)
        if fesom_output:
            (root/'outdata/fesom').mkdir()
            (root/'outdata/fesom/temp.fesom.1850.nc').touch()
        if amip:
            (root/'bin/amip').mkdir(parents=True)
        return root

    def test_coupled_run(self):
        self.assertFalse(atmosphere_only(self.run_dir(fesom_output=True), {}))
        self.assertFalse(atmosphere_only(self.run_dir(fesom_output=True), {'atmosphere_only': False}))

    def test_confirmed_atmosphere_only_run(self):
        self.assertTrue(atmosphere_only(self.run_dir(amip=True), {'atmosphere_only': True}))

    def test_setting_must_match_the_run(self):
        with self.assertRaisesRegex(ValueError, 'holds FESOM output'):
            atmosphere_only(self.run_dir(fesom_output=True, amip=True), {'atmosphere_only': True})
        with self.assertRaisesRegex(ValueError, 'no amip component'):
            atmosphere_only(self.run_dir(), {'atmosphere_only': True})
        with self.assertRaisesRegex(ValueError, 'set atmosphere_only true'):
            atmosphere_only(self.run_dir(amip=True), {})
        with self.assertRaisesRegex(ValueError, 'true or false'):
            atmosphere_only(self.run_dir(amip=True), {'atmosphere_only': 'yes'})

    def test_empty_fesom_directory_is_no_output(self):
        root = self.run_dir(amip=True)
        (root/'outdata/fesom').mkdir()
        self.assertTrue(atmosphere_only(root, {'atmosphere_only': True}))


if __name__ == '__main__':
    unittest.main()


class AtmosphereOnlyExclusionTests(unittest.TestCase):
    EXP = Path('/runs/AWI-ESM3-CC-LR-CMIP7-amip')
    CONFIG = {'mesh_dir': '/input/fesom2/core3', 'basin_mask_file': '/input/fesom2/core3/basin_mask.nc'}

    def route(self, *paths, grid_file='/input/fesom2/core3/mesh.nc'):
        rule = {'inputs': [{'path': p, 'pattern': 'x'} for p in paths], 'grid_file': grid_file}
        return {'doc': {'rules': [rule]}, 'inputs': list(paths) + [grid_file]}

    def exclusion(self, compound, good, routes=()):
        import full_cmorization as f
        return f.atmosphere_only_exclusion(compound, good, list(routes), self.EXP, self.CONFIG)

    def test_openifs_sea_ice_cover_stays_although_its_tier_names_the_mesh(self):
        good = self.route(str(self.EXP/'outdata/oifs'))
        self.assertIsNone(self.exclusion('seaIce.siconca.tavg-u-hxy-u.mon.glb', good))
        self.assertIsNone(self.exclusion('atmos.tas.tavg-h2m-hxy-u.mon.glb', good))

    def test_ocean_grid_and_fesom_products_are_not_applicable(self):
        mesh = self.route('/input/fesom2/core3')
        for compound in ('ocean.areacello.ti-u-hxy-u.fx.glb', 'landIce.sftflf.ti-u-hxy-u.fx.glb'):
            self.assertIn('NOT_APPLICABLE', self.exclusion(compound, mesh))
        self.assertIn('NOT_APPLICABLE', self.exclusion('ocean.tos.tavg-u-hxy-sea.mon.glb', None,
                                                       [{'reason': 'UNMAPPED'}]))

    def test_product_whose_routes_all_lack_fesom_output(self):
        routes = [{'reason': f'MISSING_INPUT: {self.EXP}/outdata/fesom/fw\\.fesom\\.1850\\.nc$'}]
        self.assertIn('NOT_APPLICABLE', self.exclusion('landIce.sftflf.tavg-u-hxy-u.mon.glb', None, routes))
        other = [{'reason': 'MISSING_INPUT: atm_remapped_1m_xyz'}]
        self.assertIsNone(self.exclusion('atmos.xyz.tavg-u-hxy-u.mon.glb', None, other))
