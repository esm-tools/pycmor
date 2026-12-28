"""The ps formula term is the mean over each output interval, never the nearest instant."""

import importlib.util
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import xarray as xr

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "src"))
from pycmor.std_lib import set_time_bounds  # noqa: E402


class Rule(SimpleNamespace):
    def get(self, key, default=None):
        return getattr(self, key, default)


def rule(frequency, cell_methods="area: mean time: mean", interval=30.0):
    return Rule(
        approx_interval=interval,
        time_method="mean",
        data_request_variable=SimpleNamespace(frequency=frequency, cell_methods=cell_methods),
    )


class PsTimeAxisTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location("ps_custom", REPO / "examples/custom_steps.py")
        cls.custom = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.custom)

    def hourly(self, start="2001-01-01 00:30", periods=8760):
        times = pd.date_range(start, periods=periods, freq="h")
        # value = hours since the start of the year, so a window mean is its centre hour
        return xr.DataArray(np.arange(periods, dtype=float) + 0.5, dims="time", coords={"time": times}, name="sp")

    def target(self, times, r):
        da = xr.DataArray(np.zeros(len(times)), dims="time", coords={"time": times}, name="ta")
        return set_time_bounds(da, r).to_dataset()

    def test_monthly_target_without_bounds_gets_the_interval_mean(self):
        r = rule("mon")
        ds = self.target(pd.date_range("2001-01-01", periods=12, freq="MS") + pd.Timedelta(days=14), r)
        self.assertNotIn("time_bnds", ds.variables)  # what add_hybrid_sigma_coordinate sees
        ps = self.custom._average_onto_time_axis(self.hourly(), ds, r)
        hours = np.cumsum([0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]) * 24
        np.testing.assert_allclose(ps.values, 0.5 * (hours[:-1] + hours[1:]))
        self.assertTrue((ps["time"].values == ds["time"].values).all())

    def test_daily_target_uses_every_hour_of_the_day(self):
        r = rule("day", interval=1.0)
        ds = self.target(pd.date_range("2001-01-01 12:00", periods=365, freq="D"), r)
        ps = self.custom._average_onto_time_axis(self.hourly(), ds, r)
        np.testing.assert_allclose(ps.values, 24 * np.arange(365) + 12)

    def test_interval_without_samples_is_an_error_not_a_nearest_sample(self):
        r = rule("mon")
        ds = self.target(pd.date_range("2001-01-01", periods=12, freq="MS") + pd.Timedelta(days=14), r)
        with self.assertRaisesRegex(ValueError, "no surface pressure sample"):
            self.custom._average_onto_time_axis(self.hourly(periods=24 * 31), ds, r)

    def test_point_target_on_the_source_axis_is_returned_unchanged(self):
        src = self.hourly()
        ds = xr.Dataset(coords={"time": src["time"]})
        self.assertIs(self.custom._average_onto_time_axis(src, ds, rule("1hr", "area: mean time: point", 1 / 24)), src)

    def test_point_target_off_the_source_axis_fails(self):
        src = self.hourly()
        ds = xr.Dataset(coords={"time": src["time"].values[:5] + np.timedelta64(10, "m")})
        with self.assertRaisesRegex(ValueError, "no sample at every target instant"):
            self.custom._average_onto_time_axis(src, ds, None)


if __name__ == "__main__":
    unittest.main()
