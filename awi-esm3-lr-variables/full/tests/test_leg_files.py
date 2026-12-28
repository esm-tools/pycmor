"""A leg's staged files after its run directory is gone (leg_files)."""
from pathlib import Path
import tempfile
import unittest

import netCDF4
import numpy as np

import leg_files

FORT4 = """&NAMRIP
 TSTEP={tstep},
/
&NAMGFL
 YO3_NL%LGP=.TRUE.,
/
&NAMCLDP
 LCLDBUD_TIMEINT=.FALSE.,
/
! leg {leg}
"""


def weights(path, comment):
    with netCDF4.Dataset(path, 'w') as ds:
        ds.history = comment  # bytes differ, arrays do not
        ds.createDimension('n', 3)
        ds.createVariable('weight', 'f8', ('n',))[:] = [0.25, 0.5, 0.25]


class LegFileTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.exp = Path(self.tmp.name) / 'exp'
        for leg in ('18500101-18541231', '19000101-19041231'):
            work = self.exp / f'run_{leg}' / 'work'
            work.mkdir(parents=True)
            (work / 'grids.nc').write_bytes(b'grid')
            (work / 'namelist.config').write_text(f'leg {leg}')
            (work / 'fort.4').write_text(FORT4.format(tstep=3600, leg=leg))
            weights(work / 'xios_interpolation_weights_fesom_nod2_nodes_reg.nc', leg)
        for sub, name in (('config/fesom', 'namelist.config_18550101-18591231'),
                          ('restart/oasis3mct', 'grids.nc')):
            (self.exp / sub).mkdir(parents=True, exist_ok=True)
        (self.exp / 'config/fesom/namelist.config_18550101-18591231').write_text('leg 1855')
        (self.exp / 'restart/oasis3mct/grids.nc').write_bytes(b'grid')
        (self.exp / 'config/oifs').mkdir(parents=True)
        (self.exp / 'config/oifs/fort.4_18600101-18641231').write_text(FORT4.format(tstep=3600, leg='1860'))
        leg_files.configure(Path(self.tmp.name) / 'digests.json')

    def tearDown(self):
        self.tmp.cleanup()

    def test_run_directory_first_then_the_legs_archived_copy(self):
        self.assertEqual(leg_files.leg_file(self.exp, '18500101-18541231', 'namelist.config'),
                         self.exp / 'run_18500101-18541231/work/namelist.config')
        self.assertEqual(leg_files.leg_file(self.exp, '18550101-18591231', 'namelist.config').read_text(),
                         'leg 1855')

    def test_a_per_leg_file_without_its_copy_is_missing_not_borrowed(self):
        # The run directory path, so the caller reports the missing input as before.
        path = leg_files.leg_file(self.exp, '18600101-18641231', 'namelist.config')
        self.assertEqual(path, self.exp / 'run_18600101-18641231/work/namelist.config')
        self.assertFalse(path.exists())

    def test_static_files_come_from_any_agreeing_copy(self):
        self.assertEqual(leg_files.leg_file(self.exp, '18550101-18591231', 'grids.nc').read_bytes(), b'grid')
        # Weights differ in bytes, not in the arrays the workflow reads.
        self.assertTrue(leg_files.leg_file(self.exp, '18550101-18591231',
                                           'xios_interpolation_weights_fesom_nod2_nodes_reg.nc').is_file())
        # fort.4 copies differ in dates, not in the settings that are read.
        import oifs_namelist
        fort4 = leg_files.leg_file(self.exp, '18650101-18691231', 'fort.4')
        self.assertEqual(oifs_namelist.identity(fort4)['oifs_tstep'], 3600.0)
        self.assertTrue((Path(self.tmp.name) / 'digests.json').is_file())

    def test_disagreeing_copies_stop_the_planning(self):
        (self.exp / 'run_19000101-19041231/work/grids.nc').write_bytes(b'other grid')
        with self.assertRaisesRegex(ValueError, 'experiment copies differ'):
            leg_files.leg_file(self.exp, '18550101-18591231', 'grids.nc')
        (self.exp / 'config/oifs/fort.4_18600101-18641231').write_text(FORT4.format(tstep=1800, leg='1860'))
        with self.assertRaisesRegex(ValueError, 'experiment copies differ'):
            leg_files.leg_file(self.exp, '18650101-18691231', 'fort.4')

    def test_a_fort4_change_in_a_later_leg_leaves_the_bracketed_legs_alone(self):
        # Like esm-hist: the last leg (and the current config/oifs/fort.4) differ.
        (self.exp / 'config/oifs/fort.4_19100101-19141231').write_text(FORT4.format(tstep=1800, leg='1910'))
        (self.exp / 'config/oifs/fort.4').write_text(FORT4.format(tstep=1800, leg='current'))
        import oifs_namelist
        fort4 = leg_files.leg_file(self.exp, '18650101-18691231', 'fort.4')
        self.assertEqual(oifs_namelist.identity(fort4)['oifs_tstep'], 3600.0)
        # Between disagreeing neighbours, or past the last dated copy, nothing stands in.
        with self.assertRaisesRegex(ValueError, 'experiment copies differ'):
            leg_files.leg_file(self.exp, '19050101-19091231', 'fort.4')
        with self.assertRaisesRegex(ValueError, 'experiment copies differ'):
            leg_files.leg_file(self.exp, '19150101-19191231', 'fort.4')

    def test_the_branch_restart_comes_from_the_experiment_restarts(self):
        restart = self.exp / 'restart/fesom/fesom.1855-01-01.ice.restart'
        restart.mkdir(parents=True)
        self.assertEqual(leg_files.leg_file(self.exp, '18550101-18591231', 'fesom.{year}-01-01.ice.restart',
                                            year=1855), restart)


if __name__ == '__main__':
    unittest.main()
