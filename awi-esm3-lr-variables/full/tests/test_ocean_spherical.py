"""Regression checks for masked XIOS overlap weights on the second ocean grid."""
from copy import deepcopy
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import netCDF4
import numpy as np
from scipy.sparse import csr_matrix

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'rules'))
import ocean_spherical


class OceanSphericalTests(unittest.TestCase):
    def test_wet_overlap_is_renormalized_for_each_slice_without_extrapolation(self):
        # Three source cells overlap two target cells. The third target is land.
        weights = csr_matrix([[.25, .75, 0], [0, .5, .5], [0, 0, 0]])
        fields = np.array([[4., 8., np.nan], [np.nan, np.nan, 6.], [np.nan, np.nan, np.nan]])
        with patch.object(ocean_spherical, 'matrix', return_value=weights), \
                patch.object(ocean_spherical, 'LAT', np.zeros(1)), \
                patch.object(ocean_spherical, 'LON', np.zeros(3)):
            result = ocean_spherical.map_block(fields, 'weights')
        expected = [[7., 8., np.nan], [np.nan, 6., np.nan], [np.nan, np.nan, np.nan]]
        np.testing.assert_allclose(result[:, 0], expected, equal_nan=True)

    def run_with(self, root, lat, lon, regular=True):
        fesom = Path(root) / 'outdata/fesom'
        fesom.mkdir(parents=True)
        native = Path(root) / 'mesh.nc'
        native.touch()
        weights = Path(root) / 'weights.nc'
        weights.touch()
        if regular:
            with netCDF4.Dataset(fesom / 'fw.fesom.gr.1990.nc', 'w') as ds:
                for name, values in (('lat', lat), ('lon', lon)):
                    ds.createDimension(name, len(values))
                    ds.createVariable(name, 'f8', (name,))[:] = values
        doc = {'rules': [{'name': 'so_day', 'compound_name': 'ocean.so.tavg-ol-hxy-sea.day.glb', 'pipelines': ['p']}],
               'pipelines': [{'name': 'p', 'steps': ['a', 'pycmor.std_lib.timeaverage.timeavg']}],
               'inherit': {'year_start': 1990, 'grid_file': str(native)}}
        before, inputs = deepcopy(doc), set()
        leg = type(sys)('leg_files')
        leg.leg_file = lambda *args: weights
        with patch.dict(sys.modules, leg_files=leg):
            ocean_spherical.configure(doc, root, 'leg', {}, inputs)
        return doc, before, inputs

    def test_half_degree_output_gets_the_g131_copy(self):
        with tempfile.TemporaryDirectory() as root:
            doc, _, inputs = self.run_with(root, ocean_spherical.LAT, ocean_spherical.LON)
        self.assertEqual([r.get('grid_label') for r in doc['rules']], [None, 'g131'])
        self.assertEqual(len(inputs), 3)

    def test_one_degree_output_keeps_the_native_file_only(self):
        with tempfile.TemporaryDirectory() as root:
            doc, before, inputs = self.run_with(root, np.arange(-89.5, 90.), np.arange(.5, 360.))
        self.assertEqual(doc, before)
        self.assertEqual(inputs, set())

    def test_missing_regular_output_is_still_an_error(self):
        with tempfile.TemporaryDirectory() as root, self.assertRaisesRegex(ValueError, 'Missing required'):
            self.run_with(root, [], [], regular=False)
