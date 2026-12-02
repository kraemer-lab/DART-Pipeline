"""ERA5 metrics utility tests"""

from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import numpy.testing as npt
import pytest
import xarray as xr

from dart_pipeline.metrics.era5.util import (
    add_bias_corrected_tp,
    balance_weekly_dataarray,
    get_date_range_for_years,
    precipitation_weekly_dataset,
    temperature_daily_dataset,
)

params = {"ystart": 2020, "yend": 2020, "data_path": Path("tests/data")}


def test_temperature_daily_dataset(singapore_region):
    ds = temperature_daily_dataset(singapore_region, **params)
    assert {"t2m", "mn2t24", "mx2t24"} < set(ds.variables)
    assert ds.valid_time.min() == np.datetime64("2020-01-01")
    assert ds.valid_time.max() == np.datetime64("2020-12-31")
    assert (ds.mn2t24 < ds.t2m).all()
    assert (ds.mx2t24 > ds.t2m).all()


def test_precipitation_weekly_dataset(singapore_region):
    ds = precipitation_weekly_dataset(singapore_region, **params)
    print(ds)
    # Check that both extrema are Mondays
    assert ds.valid_time.min() == np.datetime64("2020-01-06")
    assert ds.valid_time.max() == np.datetime64("2020-12-28")
    # check that dataset is weekly
    assert ds.valid_time[1] == np.datetime64("2020-01-13")


def test_balance_weekly_dataarray(singapore_region):
    da = balance_weekly_dataarray(singapore_region, **params)
    # Check balance extrema
    npt.assert_approx_equal(da.min().item(), 0.001613094)
    npt.assert_approx_equal(da.max().item(), 0.22384445)


@pytest.mark.parametrize(
    "window,expected", [(0, date(2019, 1, 1)), (40, date(2018, 11, 22))]
)
def test_get_date_range_for_years_non_aligned_weeks(window, expected):
    assert get_date_range_for_years(2019, 2020, window=window, align_weeks=False) == (
        expected,
        date(2020, 12, 31),
    )


@pytest.mark.parametrize(
    "window,expected", [(0, date(2019, 1, 7)), (42, date(2018, 11, 26))]
)
def test_get_date_range_for_years_aligned_weeks(window, expected):
    assert get_date_range_for_years(2019, 2020, window=window, align_weeks=True) == (
        expected,
        date(2021, 1, 3),
    )


@patch("dart_pipeline.metrics.era5.util.get_path")
def test_add_bias_corrected_tp_subregion_uses_iso3(mock_get_path, tmp_path):
    mock_get_path.side_effect = lambda *parts: tmp_path.joinpath(*parts)
    subregion = SimpleNamespace(name="HCM", iso3="VNM")
    coords = {"valid_time": [np.datetime64("2020-01-01")], "latitude": [10.5]}
    accum = xr.Dataset({"tp": (("valid_time", "latitude"), [[1.0]])}, coords=coords)

    # Not found: dataset returned unaltered
    assert "tp_bc" not in add_bias_corrected_tp(accum.copy(), subregion, 2020)  # type: ignore

    # tp_corrected files are stored by ISO3, not by subregion name
    folder = tmp_path / "sources" / "VNM" / "era5"
    folder.mkdir(parents=True)
    tp_bc = xr.DataArray([[2.0]], coords=coords, dims=("valid_time", "latitude"))
    tp_bc.to_netcdf(folder / "VNM-2020-era5.accum.tp_corrected.nc")
    ds = add_bias_corrected_tp(accum.copy(), subregion, 2020)  # type: ignore
    assert ds.tp_bc.item() == 2.0
