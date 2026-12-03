"""Tests for the raster used to weight ERA5 zonal aggregation"""

import pickle
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pytest
import rioxarray  # noqa: F401
import xarray as xr

from dart_pipeline.metrics.era5 import run_task
from dart_pipeline.metrics.era5.core_daily import metric_path_daily
from dart_pipeline.metrics.era5.weights import (
    DEFAULT_WEIGHTS,
    WeightsSpec,
    as_weights_spec,
    describe_age_groups,
    parse_weights,
)

NODATA = -99999.0


def write_raster(path: Path, values, nodata: float | None = None, bands: int = 1):
    "Writes a small EPSG:4326 GeoTIFF, values is a 2x3 array"
    data = np.asarray(values, dtype="float32")
    dims: tuple[str, ...] = ("y", "x")
    coords = {"y": [2.0, 1.5], "x": [103.0, 103.5, 104.0]}
    if bands > 1:
        data = np.stack([data] * bands)
        dims = ("band", "y", "x")
        coords["band"] = list(range(1, bands + 1))
    da = xr.DataArray(data, dims=dims, coords=coords).rio.write_crs("EPSG:4326")
    if nodata is not None:
        da = da.rio.write_nodata(nodata)
    da.rio.to_raster(path)
    return path


@pytest.fixture
def scratch_path(tmp_path):
    "Patches get_path() in the weights module to use a temporary folder"

    def fake_get_path(section, *args):
        folder = tmp_path.joinpath(section, *args[:-1])
        folder.mkdir(parents=True, exist_ok=True)
        return folder / args[-1]

    with patch("dart_pipeline.metrics.era5.weights.get_path", fake_get_path):
        yield tmp_path


@pytest.mark.parametrize("weights", [None, "pop_count"])
def test_parse_weights_default(weights):
    spec = parse_weights(weights)
    assert spec == DEFAULT_WEIGHTS
    assert spec.is_default
    # default weights keep the existing output paths
    assert spec.subdir == ()
    assert spec.description == "worldpop.pop_count"


@pytest.mark.parametrize(
    "sex,age,label,ages",
    [
        ("t", "0-14", "age_sex_t_0-14", (0, 1, 5, 10)),
        (None, None, "age_sex_fm_0+", (0, 1, *range(5, 95, 5))),
        ("m,f", 5, "age_sex_fm_5-9", (5,)),
        ("f", "0-4,65+", "age_sex_f_0-4,65+", (0, 1, 65, 70, 75, 80, 85, 90)),
        ("t", "0", "age_sex_t_0", (0,)),
    ],
)
def test_parse_weights_age_sex(sex, age, label, ages):
    spec = parse_weights("age_sex", sex, age)
    assert spec.kind == "age_sex"
    assert spec.ages == ages
    assert spec.label == label
    assert spec.subdir == (label,)
    assert not spec.is_default


def test_parse_weights_age_sex_description():
    spec = parse_weights("age_sex", "f,m", "0-14")
    assert spec.description == "worldpop.age_sex_structure sex=f,m age=0-14"


def test_parse_weights_file(tmp_path):
    spec = parse_weights(str(tmp_path / "${iso3_lower}_pop.v2_$year.tif"))
    assert spec.kind == "file"
    # folder names cannot contain dots, see get_path()
    assert spec.label == "iso3_lower_pop_v2_year"
    assert spec.subdir == ("iso3_lower_pop_v2_year",)
    assert spec.description == f"file {tmp_path}/${{iso3_lower}}_pop.v2_$year.tif"


def test_parse_weights_file_relative_path_made_absolute(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert parse_weights("pop.tif").template == str(tmp_path / "pop.tif")


@pytest.mark.parametrize(
    "weights,sex,age,match",
    [
        ("age_sex", "f,t", None, "t \\(both\\) already includes"),
        ("age_sex", "x", None, "Invalid sex"),
        ("age_sex", None, "abc", "Invalid age"),
        (None, "t", None, "use them with weights=age_sex"),
        ("pop_count", None, "0-14", "use them with weights=age_sex"),
        ("/data/pop.tif", "t", None, "use them with weights=age_sex"),
        ("agesex", None, None, "Invalid weights='agesex'"),
        ("/data/pop_$month.tif", None, None, "unknown template variables"),
        ("/data/pop_$.tif", None, None, "must be followed by"),
        ("/data/__.tif", None, None, "could not make a folder name"),
    ],
)
def test_parse_weights_invalid(weights, sex, age, match):
    with pytest.raises(ValueError, match=match):
        parse_weights(weights, sex, age)


@pytest.mark.parametrize(
    "ages,expected",
    [
        ([0, 1, 5, 10], "0-14"),
        ([10, 0, 1], "0-4,10-14"),
        ([85, 90], "85+"),
        ([1], "1-4"),
    ],
)
def test_describe_age_groups(ages, expected):
    assert describe_age_groups(ages) == expected


def test_weights_spec_can_be_pickled():
    "Specs are passed to worker processes"
    spec = parse_weights("age_sex", "t", "0-14")
    assert pickle.loads(pickle.dumps(spec)) == spec


def test_as_weights_spec():
    spec = parse_weights("age_sex", "t", "0-14")
    assert as_weights_spec(None) == DEFAULT_WEIGHTS
    assert as_weights_spec(spec) is spec
    # sub-processors such as era5.spi would write to the default output path
    with pytest.raises(
        ValueError, match="only supported by 'dart-pipeline process era5'"
    ):
        as_weights_spec("age_sex")  # type: ignore


@patch("dart_pipeline.metrics.era5.weights.get_worldpop")
def test_pop_count_raster(mock_get_worldpop, singapore_region):
    assert (
        DEFAULT_WEIGHTS.raster(singapore_region, 2020) is mock_get_worldpop.return_value
    )
    mock_get_worldpop.assert_called_once_with(singapore_region, 2020, nodata_impute=0)


def test_file_raster(tmp_path, singapore_region):
    write_raster(
        tmp_path / "sgp_pop_2020.tif", [[1, 2, NODATA], [4, 5, 6]], nodata=NODATA
    )
    spec = parse_weights(str(tmp_path / "${iso3_lower}_pop_$year.tif"))
    spec.fetch(singapore_region, 2020)
    da = spec.raster(singapore_region, 2020)
    assert da.dims == ("latitude", "longitude")
    # cells without data have weight 0
    np.testing.assert_array_equal(da.values, [[1, 2, 0], [4, 5, 6]])
    with pytest.raises(FileNotFoundError, match="year=2021"):
        spec.fetch(singapore_region, 2021)


def test_file_raster_must_have_one_band(tmp_path, singapore_region):
    write_raster(tmp_path / "pop.tif", [[1, 2, 3], [4, 5, 6]], bands=2)
    spec = parse_weights(str(tmp_path / "pop.tif"))
    with pytest.raises(ValueError, match="single band"):
        spec.raster(singapore_region, 2020)


def test_age_sex_raster(tmp_path, scratch_path, singapore_region):
    rasters = tmp_path / "rasters"
    rasters.mkdir()

    def fake_age_sex_path(region, year, sex, age):
        # value of each cell encodes the sex and age group
        value = {"f": 100, "m": 200}[sex] + age
        values = [[value, value, NODATA], [value, value, value]]
        return write_raster(rasters / f"{sex}_{age}_{year}.tif", values, NODATA)

    spec = parse_weights("age_sex", "f,m", "0-4")  # age groups 0 and 1
    with patch(
        "dart_pipeline.metrics.era5.weights.get_worldpop_age_sex_path",
        side_effect=fake_age_sex_path,
    ) as mock_path:
        spec.fetch(singapore_region, 2020)
        assert mock_path.call_count == 4
        spec.fetch(singapore_region, 2020)
        # the sum is stored, so the rasters are only read once
        assert mock_path.call_count == 4
        da = spec.raster(singapore_region, 2020)

    expected = (100 + 0) + (100 + 1) + (200 + 0) + (200 + 1)
    np.testing.assert_array_equal(da.values, [[expected, expected, 0], [expected] * 3])
    assert (
        scratch_path
        / "scratch/SGP/worldpop/sgp_age_sex_fm_0-4_2020_CN_1km_R2025A_UA_v1.tif"
    ).exists()
    # no temporary files are left behind
    assert len(list((scratch_path / "scratch/SGP/worldpop").iterdir())) == 1


def test_age_sex_raster_year_out_of_range(scratch_path, singapore_region):
    with pytest.raises(ValueError, match="only available for 2015-2030"):
        parse_weights("age_sex", "t").fetch(singapore_region, 2014)


def test_metric_path_daily_subdir():
    default = metric_path_daily("VNM", 2, 2020, "2m_temperature", "mean")
    path = metric_path_daily(
        "VNM", 2, 2020, "2m_temperature", "mean", ("age_sex_t_0-14",)
    )
    assert path == default.parent / "age_sex_t_0-14" / default.name


@pytest.mark.parametrize("default", [True, False])
@patch("dart_pipeline.metrics.era5.spi.process_spi")
@patch("dart_pipeline.metrics.era5.get_path")
@patch("dart_pipeline.metrics.era5.get_region")
def test_run_task_writes_to_weights_subfolder(
    mock_get_region, mock_get_path, mock_process_spi, default, tmp_path
):
    region = MagicMock()
    region.name = "VNM"
    region.admin = 2
    mock_get_region.return_value.admin.return_value = region
    mock_get_path.side_effect = lambda section, *args: tmp_path.joinpath(section, *args)
    mock_process_spi.return_value = xr.DataArray([1.0], dims="time", name="spi")
    (tmp_path / "output/VNM/era5/age_sex_t_0-14").mkdir(parents=True)

    spec = DEFAULT_WEIGHTS if default else parse_weights("age_sex", "t", "0-14")
    with patch("dart_pipeline.metrics.era5.AdministrativeLevel", MagicMock):
        output = run_task("VNM-2-2020-era5.spi", weights=spec)

    folder = tmp_path / "output/VNM/era5"
    if not default:
        folder = folder / "age_sex_t_0-14"
    assert output == folder / "VNM-2-2020-era5.spi.weekly_sum.nc"
    assert mock_process_spi.call_args.kwargs["weights"] == spec
    assert xr.open_dataarray(output).attrs["DART_weights"] == spec.description


def test_weights_spec_fields_are_immutable():
    spec = WeightsSpec()
    with pytest.raises(AttributeError):
        spec.kind = "file"  # type: ignore


@patch("dart_pipeline.metrics.era5.get_dataset_pool")
def test_process_era5_rejects_invalid_weights_before_processing(mock_pool):
    from dart_pipeline.metrics.era5 import process_era5

    with pytest.raises(ValueError, match="t \\(both\\) already includes"):
        process_era5(MagicMock(), "2016-2024", weights="age_sex", sex="f,t")
    mock_pool.assert_not_called()
