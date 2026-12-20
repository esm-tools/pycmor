import importlib.util
from pathlib import Path
import unittest

import numpy as np

SPEC = importlib.util.spec_from_file_location(
    'lr_ocean_validation_grid', Path(__file__).resolve().parents[1] / 'rules/ocean_validation.py')
ocean_validation = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ocean_validation)


def grid(lat, lon):
    return {'lat': np.asarray(lat, dtype=float), 'lon': np.asarray(lon, dtype=float)}


class OceanGridCheckTests(unittest.TestCase):
    def setUp(self):
        self.mesh = grid([0.0, 45.0, 89.9587617086204], [10.0, 20.0, -4.030005351608408])

    def test_longitude_noise_next_to_the_pole_passes(self):
        # historical 1850, node 96790: XIOS stored -4.023830 for -4.030005.
        ocean_validation.check_grid(grid([0.0, 45.0, 89.9587617086204], [10.0, 20.0, -4.023829936981201]),
                                    self.mesh)

    def test_same_longitude_offset_at_the_equator_fails(self):
        with self.assertRaisesRegex(ValueError, 'node order'):
            ocean_validation.check_grid(grid([0.0, 45.0, 89.9587617086204], [10.0062, 20.0, -4.03]), self.mesh)

    def test_swapped_nodes_fail(self):
        with self.assertRaisesRegex(ValueError, 'node order'):
            ocean_validation.check_grid(grid([45.0, 0.0, 89.9587617086204], [20.0, 10.0, -4.03]), self.mesh)


if __name__ == '__main__':
    unittest.main()
