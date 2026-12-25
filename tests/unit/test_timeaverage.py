"""Tests for time averaging functionality."""

from types import SimpleNamespace

import cftime
import numpy as np
import pandas as pd
import pytest
import xarray as xr

import pycmor.std_lib.timeaverage
from pycmor.std_lib.timeaverage import _days_in_year, timeavg


@pytest.fixture
def sample_data():
    """Create sample data for testing."""
    # Create a year of daily data
    dates = pd.date_range("2023-01-01", "2023-12-31", freq="D")
    values = np.random.rand(len(dates))
    # Create chunked data array
    return xr.DataArray(values, coords={"time": dates}, dims=["time"]).chunk({"time": 30})  # Chunk by month


@pytest.fixture
def sample_rule():
    """Create a sample rule for testing."""

    class MockTable:
        def __init__(self, table_id, approx_interval, frequency=None):
            self.table_id = table_id if table_id is not None else "Unknown"
            self.approx_interval = approx_interval
            # If frequency is not provided, derive it from table_id
            self.frequency = frequency if frequency is not None else table_id

    class MockDataRequestVariable:
        def __init__(self, table):
            self.table = table
            self.table_header = table  # Add this line to provide table_header
            self.frequency = table.frequency

    class MockRule(dict):
        def __init__(self, table_id="Amon", approx_interval="30", frequency=None):
            super().__init__()
            self.data_request_variable = MockDataRequestVariable(MockTable(table_id, approx_interval, frequency))
            self.adjust_timestamp = None

    return MockRule


def test_instantaneous_sampling(sample_data, sample_rule):
    """Test instantaneous sampling (first value of each period)."""
    rule = sample_rule("AmonPt", "30")  # Monthly instantaneous
    result = timeavg(sample_data, rule)

    # Should have 12 monthly values
    assert len(result) == 12
    # Each value should be the first value of the month
    assert pd.Timestamp("2023-01-01") in result.time.values
    assert pd.Timestamp("2023-02-01") in result.time.values


def _six_hourly(start_hour=6, n=40):
    times = xr.date_range(
        f"3150-01-01T{start_hour:02d}:00", periods=n, freq="6h", calendar="proleptic_gregorian", use_cftime=True
    )
    values = np.random.default_rng(0).random((n, 3)).astype("float32")
    values[5, 1] = np.nan
    return xr.DataArray(values, coords={"time": times}, dims=["time", "cell"])


def test_instantaneous_on_target_step_skips_resample(sample_rule):
    """6-hourly point samples on the 6 h bins: the result is the input, as .first() would give."""
    da = _six_hourly()
    assert pycmor.std_lib.timeaverage._samples_on_bins(da, "6h")
    result = timeavg(da, sample_rule("6hrPt", "0.25"))
    expected = da.resample(time="6h").first()
    xr.testing.assert_identical(result.drop_attrs(), expected.drop_attrs())


@pytest.mark.parametrize("start_hour,drop", [(3, None), (6, 7)])
def test_instantaneous_off_bins_or_gappy_keeps_resample(sample_rule, start_hour, drop):
    """Samples between bin starts, or a missing step, still go through the resample."""
    da = _six_hourly(start_hour)
    if drop is not None:
        da = da.drop_isel(time=drop)
    assert not pycmor.std_lib.timeaverage._samples_on_bins(da, "6h")
    result = timeavg(da, sample_rule("6hrPt", "0.25"))
    expected = da.resample(time="6h").first()
    xr.testing.assert_identical(result.drop_attrs(), expected.drop_attrs())


def test_mean_default_offset(sample_data, sample_rule):
    """Without an offset, a mean sits at the middle of its interval (CMIP, wcrp TIME001)."""
    rule = sample_rule("Amon", "30")  # Monthly mean
    result = timeavg(sample_data, rule)

    # Should have 12 monthly values
    assert len(result) == 12
    # the middle of a month: noon on the 16th of January, midnight on the 15th of February
    times = pd.DatetimeIndex(result.time.values)
    assert times[0].strftime("%Y-%m-%d %H:%M:%S") == "2023-01-16 12:00:00"
    assert times[1].strftime("%Y-%m-%d %H:%M:%S") == "2023-02-15 00:00:00"


@pytest.mark.parametrize(
    "offset,expected_date",
    [
        (0.0, "2023-01-01"),  # Start of month
        (0.5, "2023-01-16 12:00:00"),  # Middle of a 31-day month
        (1.0, "2023-01-31"),  # End of month
        ("first", "2023-01-01"),  # Start of month
        ("mid", "2023-01-16 12:00:00"),  # Middle of a 31-day month
        ("last", "2023-01-31"),  # End of month
        ("14d", "2023-01-15"),  # Fixed 14 days offset
    ],
)
def test_mean_with_different_offsets(sample_data, sample_rule, offset, expected_date):
    """Test mean with various offset specifications."""
    rule = sample_rule("Amon", "30")  # Monthly mean
    rule["adjust_timestamp"] = offset
    result = timeavg(sample_data, rule)

    # Check January timestamp
    jan_time = pd.Timestamp(result.time.values[0])
    if offset in (0.5, "mid"):
        assert jan_time.strftime("%Y-%m-%d %H:%M:%S") == expected_date
    else:
        assert jan_time.strftime("%Y-%m-%d") == expected_date


def test_climatology_monthly(sample_data, sample_rule):
    """Test monthly climatology."""
    rule = sample_rule("AmonC", "30", frequency="monC")
    result = timeavg(sample_data, rule)

    # Should have 12 values (one per month)
    assert len(result) == 12
    # Should have month coordinate
    assert "month" in result.coords


def test_climatology_hourly(sample_data, sample_rule):
    """Test hourly climatology."""
    # Create hourly data first
    hourly_dates = pd.date_range("2023-01-01", "2023-01-07", freq="h")
    hourly_values = np.random.rand(len(hourly_dates))
    hourly_data = xr.DataArray(hourly_values, coords={"time": hourly_dates}, dims=["time"]).chunk(
        {"time": 24}
    )  # Chunk by day

    rule = sample_rule("AmonCM", "30", frequency="1hrCM")
    result = timeavg(hourly_data, rule)

    # Should have 24 values (one per hour)
    assert len(result) == 24
    # Should have hour coordinate
    assert "hour" in result.coords


def _hourly_temperature(calendar="standard"):
    """Two months of hourly data whose daily extremes differ from day to day."""
    time = xr.date_range(
        "2023-01-01", "2023-02-28 23:00", freq="h", calendar=calendar, use_cftime=calendar != "standard"
    )
    values = np.random.default_rng(0).normal(280.0, 5.0, len(time))
    return xr.DataArray(values, coords={"time": time}, dims=["time"], name="tas").chunk({"time": 240})


def _rule_with_cell_methods(sample_rule, cell_methods, *args, **kwargs):
    rule = sample_rule(*args, **kwargs)
    rule.data_request_variable.cell_methods = cell_methods
    return rule


@pytest.mark.parametrize("calendar", ["standard", "noleap"])
@pytest.mark.parametrize("source", ["daily", "hourly"])
@pytest.mark.parametrize("method,reduction", [("maximum", "max"), ("minimum", "min")])
def test_monthly_mean_of_daily_extremes(sample_rule, method, reduction, source, calendar):
    """tmaxavg/tminavg: the extreme is taken within each day, the month is a mean."""
    hourly = _hourly_temperature(calendar)
    extremes = getattr(hourly.values.reshape(-1, 24), reduction)(axis=1)
    daily = hourly[::24].copy(data=extremes).chunk({"time": 10})
    rule = _rule_with_cell_methods(
        sample_rule, f"area: mean time: {method} within days time: mean over days", "Amon", "30", frequency="mon"
    )
    result = timeavg(daily if source == "daily" else hourly, rule)

    assert rule.time_method == "MEAN"
    np.testing.assert_allclose(result.values, [extremes[:31].mean(), extremes[31:].mean()])
    # stamped like any other monthly mean, in the middle of the month
    stamps = [t.strftime("%Y-%m-%d %H") for t in result.indexes["time"]]
    assert stamps == ["2023-01-16 12", "2023-02-15 00"]


@pytest.mark.parametrize("method,reduction", [("maximum", "max"), ("minimum", "min")])
def test_daily_extremes_from_hourly(sample_rule, method, reduction):
    """tmax/tmin: a daily rule still gets the extreme of the day."""
    hourly = _hourly_temperature()
    rule = _rule_with_cell_methods(sample_rule, f"area: mean time: {method}", "day", "1", frequency="day")
    result = timeavg(hourly, rule)

    assert rule.time_method == method.upper()
    np.testing.assert_array_equal(result.values, getattr(hourly.values.reshape(-1, 24), reduction)(axis=1))


def test_time_point_cell_methods(sample_data, sample_rule):
    """``time: point`` is still treated as an instant."""
    rule = _rule_with_cell_methods(sample_rule, "area: mean time: point", "Amon", "30", frequency="mon")
    result = timeavg(sample_data, rule)

    assert rule.time_method == "INSTANTANEOUS"
    # stamped at the start of the month, not in the middle like a mean
    assert result.indexes["time"][1] == pd.Timestamp("2023-02-01")


FREQUENCY_TIME_METHOD = {
    "fx": "MEAN",
    "1hr": "MEAN",
    "3hr": "MEAN",
    "6hr": "MEAN",
    "day": "MEAN",
    "mon": "MEAN",
    "yr": "MEAN",
    "dec": "MEAN",
    "1hrPt": "INSTANTANEOUS",
    "subhrPt": "INSTANTANEOUS",
    "6hrPt": "INSTANTANEOUS",
    "3hrPt": "INSTANTANEOUS",
    "monPt": "INSTANTANEOUS",
    "yrPt": "INSTANTANEOUS",
    "1hrCM": "CLIMATOLOGY",
    "monC": "CLIMATOLOGY",
}


@pytest.mark.parametrize("frequency_name, expected", FREQUENCY_TIME_METHOD.items())
def test__get_time_method(frequency_name, expected):
    answer = pycmor.std_lib.timeaverage._get_time_method(frequency_name)
    assert answer == expected


def test__frequency_from_approx_interval_decade():
    assert pycmor.std_lib.timeaverage._frequency_from_approx_interval("3650") == "10YS"  # Decade conversion


def test__frequency_from_approx_interval_year():
    # Test that 365 days is interpreted as 1 year
    result = pycmor.std_lib.timeaverage._frequency_from_approx_interval("365")
    assert result in ("YS", "1YS")  # Both formats are acceptable

    # Test that 365 days is interpreted as 1 year (explicit check)
    assert pycmor.std_lib.timeaverage._frequency_from_approx_interval("365") in (
        "YS",
        "1YS",
    )

    # Test that 1095 days (3 years) is interpreted as 3 years
    assert pycmor.std_lib.timeaverage._frequency_from_approx_interval("1095") == "3YS"


def test__frequency_from_approx_interval_month():
    # Test that 30 days is interpreted as 1 month
    result = pycmor.std_lib.timeaverage._frequency_from_approx_interval("30")
    assert result in ("MS", "1MS")  # Both formats are acceptable

    # Test that 60 days is interpreted as 2 months
    assert pycmor.std_lib.timeaverage._frequency_from_approx_interval("60") == "2MS"


def test__frequency_from_approx_interval_day():
    assert pycmor.std_lib.timeaverage._frequency_from_approx_interval("1") in {
        "D",
        "1D",
    }  # One day


def test__frequency_from_approx_interval_hour():
    assert pycmor.std_lib.timeaverage._frequency_from_approx_interval("0.04167") in {
        "h",
        "1h",
    }  # Approximately one hour in days
    assert (
        pycmor.std_lib.timeaverage._frequency_from_approx_interval("0.08333") == "2h"
    )  # Approximately two hours in days
    assert pycmor.std_lib.timeaverage._frequency_from_approx_interval("0.5") == "12h"  # Half a day in hours


def test__frequency_from_approx_interval_minute():
    assert pycmor.std_lib.timeaverage._frequency_from_approx_interval("0.000694") in {
        "m",
        "1m",
    }  # Approximately one minute in days
    assert (
        pycmor.std_lib.timeaverage._frequency_from_approx_interval("0.001388") == "2m"
    )  # Approximately two minutes in days
    assert (
        pycmor.std_lib.timeaverage._frequency_from_approx_interval("0.020833") == "30m"
    )  # Approximately half an hour in minutes


def test__frequency_from_approx_interval_second():
    assert pycmor.std_lib.timeaverage._frequency_from_approx_interval("0.000011574") in {
        "s",
        "1s",
    }  # Approximately one second in days
    assert (
        pycmor.std_lib.timeaverage._frequency_from_approx_interval("0.00002314") == "2s"
    )  # Approximately two seconds in days
    assert not (
        pycmor.std_lib.timeaverage._frequency_from_approx_interval("0.000694") == "60s"
    )  # Approximately one minute in seconds, should give back min, since it can round up.


@pytest.mark.skip(reason="not supported.")
def test__frequency_from_approx_interval_millisecond():
    assert (
        pycmor.std_lib.timeaverage._frequency_from_approx_interval("1.1574e-8") == "ms"
    )  # Approximately one millisecond in days
    assert (
        pycmor.std_lib.timeaverage._frequency_from_approx_interval("2.3148e-8") == "2ms"
    )  # Approximately two milliseconds in days


def test__invalid_interval():
    with pytest.raises(ValueError):
        pycmor.std_lib.timeaverage._frequency_from_approx_interval("not_a_number")


@pytest.mark.parametrize(
    "start, expected",
    [
        (pd.Timestamp("2000-01-01"), 366),
        (pd.Timestamp("2001-01-01"), 365),
        (cftime.DatetimeNoLeap(2000, 1, 1), 365),
        (cftime.Datetime360Day(2000, 1, 1), 360),
    ],
)
def test__days_in_year_without_the_xarray_accessor(start, expected):
    """The fallback for xarray older than 2024.10, as on Python 3.9."""
    assert _days_in_year(SimpleNamespace(dt=object()), start) == expected


@pytest.mark.parametrize("calendar", ["standard", "noleap", "360_day"])
def test__days_in_year_fallback_agrees_with_xarray(calendar):
    start = xr.date_range("2000-01-01", periods=1, calendar=calendar, use_cftime=calendar != "standard")[0]
    time = xr.DataArray([start], dims="time", name="time")
    if not hasattr(time.dt, "days_in_year"):
        pytest.skip("xarray without dt.days_in_year")
    assert _days_in_year(SimpleNamespace(dt=object()), start) == _days_in_year(time, start)
