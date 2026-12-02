"""
Common methods to calculate standardised precipitation index and
standardised precipitation-evaporation index
"""

import datetime
import functools
import logging
import operator
import os
import sys
import warnings
from collections import Counter
from pathlib import Path
from typing import Literal

import metpy.calc as mp
import numpy as np
import pandas as pd
import scipy.stats
import xarray as xr
import xclim
from geoglue.cds import (
    CdsDataset,
    DatasetPool,
    ReanalysisSingleLevels,
)
from geoglue.region import ZonedBaseRegion
from geoglue.util import (
    find_unique_time_coord,
    get_first_monday,
    get_last_sunday,
    read_ncdf,
)
from metpy.units import units

from ...paths import get_path
from .list_metrics import VARIABLES

logger = logging.getLogger(__name__)


def prompt_cdsapi_key():
    if os.getenv("CDSAPI_URL") and os.getenv("CDSAPI_KEY"):
        return
    rc = Path(os.getenv("CDSAPI_RC", "~/.cdsapirc")).expanduser()
    if rc.exists():
        return
    # Prompt user to enter cdsapi key
    print("""Error: Climate Data Store key not found
You can obtain a key at https://cds.climate.copernicus.eu/how-to-api
""")
    key = input("Enter key: ")
    if key:
        rc.write_text(f"""url: https://cds.climate.copernicus.eu/api
key: {key.strip()}
""")
        return
    else:
        print("No key entered, quitting.")
        sys.exit(1)


def specific_humidity(ds: xr.Dataset) -> xr.DataArray:
    return (
        mp.specific_humidity_from_dewpoint(ds.sp * units.pascal, ds.d2m * units.kelvin)
        * 1000
        * units("g/kg")
    )


def relative_humidity_from_arrays(t2m: xr.DataArray, d2m: xr.DataArray) -> xr.DataArray:
    da = (
        mp.relative_humidity_from_dewpoint(t2m * units.kelvin, d2m * units.kelvin)
        * 100
        * units.percent
    )
    return da.clip(0, 100)


def relative_humidity(ds: xr.Dataset) -> xr.DataArray:
    return relative_humidity_from_arrays(ds.t2m, ds.d2m)


def pprint_ms(
    ms: dict[str, list[str]], existing_ms: dict[str, list[str]] | None = None
) -> str:
    "Pretty print metric statistic combinations"
    if existing_ms is None:
        return "\n\t" + "\n\t".join(
            functools.reduce(
                operator.iadd,
                [
                    [f"[make] era5.{metric}.daily_{stat}" for metric in ms[stat]]
                    for stat in ms
                ],
                [],
            )
        )
    else:
        out = []
        for stat, value in ms.items():
            for metric in value:
                if metric in existing_ms[stat]:
                    out.append(f"[skip] era5.{metric}.daily_{stat}")
                else:
                    out.append(f"[make] era5.{metric}.daily_{stat}")
        return "\n\t" + "\n\t".join(out)


Grid = tuple[int, float, float, int, float, float]


@functools.cache
def _read_grid(path: Path, mtime_ns: int) -> Grid:
    """
    Latitude/longitude sizes and endpoints, cached until the file changes.
    `mtime_ns` is used as cache key
    """
    with read_ncdf(path) as ds:
        lat, lon = ds.latitude.values, ds.longitude.values
    return (
        lat.size,
        float(lat[0]),
        float(lat[-1]),
        lon.size,
        float(lon[0]),
        float(lon[-1]),
    )


def _pprint_grid(grid: Grid) -> str:
    nlat, lat0, lat1, nlon, lon0, lon1 = grid
    return f"{nlat}x{nlon}, latitude {lat0} to {lat1}, longitude {lon0} to {lon1}"


def assert_consistent_grid(pool: DatasetPool) -> None:
    """Raises ValueError if files in the pool are not all on the same grid

    xarray outer-joins mismatched grids when concatenating years, which pads
    them with NaN, so fail early and name the files that need fetching again
    """
    grids = {
        datafile: _read_grid(datafile, datafile.stat().st_mtime_ns)
        for datafile in pool.paths
    }
    if not grids:
        return
    most_common_grid = Counter(grids.values()).most_common(1)[0][0]
    if mismatched := sorted(
        (p.name, g) for p, g in grids.items() if g != most_common_grid
    ):
        files = "\n".join(f"\t{name}: {_pprint_grid(g)}" for name, g in mismatched)
        raise ValueError(
            f"ERA5 files in {pool.folder} are not all on the same grid, "
            f"expected {_pprint_grid(most_common_grid)}, found:\n{files}\n"
            "\tDelete these files and fetch them again with "
            "`uv run dart-pipeline get era5 <ISO3> <year>`"
        )


def get_dataset_pool(
    region: ZonedBaseRegion, data_path: Path | None = None
) -> DatasetPool:
    dataset_pool = ReanalysisSingleLevels(
        region, VARIABLES, path=data_path or get_path("sources", region.iso3, "era5")
    ).get_dataset_pool()
    assert_consistent_grid(dataset_pool)
    return dataset_pool


def gamma_func(data, a, scale):
    return scipy.stats.gamma.cdf(data, a=a, scale=scale)


def norminv(data):
    return scipy.stats.norm.ppf(data, loc=0, scale=1)


def tp_corrected_path(region: str, year: int) -> Path:
    return get_path(
        "sources", region, "era5", f"{region}-{year}-era5.accum.tp_corrected.nc"
    )


def missing_tp_corrected_files(region_name: str, years: set[int]) -> list[Path]:
    out = []
    for year in years:
        if not (path := tp_corrected_path(region_name, year)).exists():
            out.append(path)
    return out


def add_bias_corrected_tp(
    accum: xr.Dataset, region: ZonedBaseRegion, year: int
) -> xr.Dataset:
    """Adds bias corrected precipitation as ``tp_bc``, if the file exists

    tp_corrected files are stored by ISO3 code, like the ERA5 source data,
    so a subregion such as HCM uses the VNM file.
    """
    path = tp_corrected_path(region.iso3, year)  # type: ignore
    try:
        tp_corrected = xr.open_dataarray(path)
    except FileNotFoundError:
        logger.info(f"No tp_corrected file found for {region.name}-{year}: {path}")
        return accum
    accum["tp_bc"] = tp_corrected
    return accum


def assert_data_available_for_weekly_reduce(
    region: ZonedBaseRegion, ystart: int, yend: int, data_path: Path | None = None
) -> None:
    "Asserts that sufficient data is available for weekly_reduce() call"
    negative_longitude = "-" in region.tz  # noqa: F841

    pool = get_dataset_pool(region, data_path)
    pool_years = pool.years + pool.part_years

    # Always get one year around requested range as weeks may overlap contiguous years
    ystart -= 1
    if yend not in pool.part_years:
        yend += 1

    # if negative_longitude:
    #     yend += 1  # time shifting requires data from succeeding year
    # else:
    #     ystart -= 1  # time shifting requires data from preceding year

    if missing := set(range(ystart, yend + 1)) - set(pool_years):
        raise FileNotFoundError(f"""Missing data for {region.name} for years: {missing}
For methods requiring weekly aggregations, we require a year before and
after the end of the requested period as weeks do not overlap 1:1 with years.
Timezone offsets may require an extra year on either end, depending upon
whether the timezone is negative (extra year required at end of period), or
positive (extra year required at beginning of period).""")


def parse_year_range(date: str, warn_duration_less_than_years: int) -> tuple[int, int]:
    try:
        ystart, yend = date.split("-")
        ystart = int(ystart)
        yend = int(yend)
    except ValueError:
        raise ValueError("Specify date as a year range, e.g. 2000-2020")
    if ystart >= yend:
        raise ValueError(f"Year end {yend} must be greater than year start {ystart}")
    if yend - ystart < warn_duration_less_than_years:
        warnings.warn(
            f"Using dataset spanning <{warn_duration_less_than_years} years for parameter estimation is not recommended"
        )
    return ystart, yend


def temperature_stat_daily(cds: CdsDataset) -> xr.Dataset:
    "Daily statistics for temperature from CdsDataset"

    t2m: xr.DataArray = cds.instant.t2m
    t2m_da_lst = [
        t2m.resample(valid_time="D").mean("valid_time"),
        t2m.resample(valid_time="D").min("valid_time"),
        t2m.resample(valid_time="D").max("valid_time"),
    ]

    for da in t2m_da_lst:
        da.attrs["standard_name"] = "air_temperature"

    return xr.Dataset(
        {"t2m": t2m_da_lst[0], "mn2t24": t2m_da_lst[1], "mx2t24": t2m_da_lst[2]}
    )


def get_date_range_for_years(
    ystart: int, yend: int, window: int = 0, align_weeks: bool = False
) -> tuple[datetime.date, datetime.date]:
    """Gets date range in years corresponding to a time window

    Parameters
    ----------
    ystart
        First year to include
    yend
        Last year to include
    window
        Window of days to include at the beginning of the time period. This is to
        ensure that rolling means with a positive window do not return NA values
        at the start of the period
    align_weeks
        Whether to align start and end dates with Mondays and Sundays (last day
        of week), respectively. Off by default. If set to True, `window` *must*
        be a multiple of 7.

    Returns
    -------
    Tuple of start and end dates
    """
    if align_weeks and window % 7 != 0:
        raise ValueError("When align_weeks=True, window must be a multiple of 7")
    if not align_weeks:
        return datetime.date(ystart, 1, 1) - datetime.timedelta(
            days=window
        ), datetime.date(yend, 12, 31)
    return get_first_monday(ystart) - datetime.timedelta(days=window), get_first_monday(
        yend + 1
    ) - datetime.timedelta(days=1)


def get_date_range_for_partial_yend(
    ystart: int, end_date: datetime.date, window: int = 0, align_weeks: bool = False
) -> tuple[datetime.date, datetime.date]:
    if align_weeks and window % 7 != 0:
        raise ValueError("When align_weeks=True, window must be a multiple of 7")
    if not align_weeks:
        return datetime.date(ystart, 1, 1) - datetime.timedelta(days=window), end_date

    return get_first_monday(ystart) - datetime.timedelta(days=window), get_last_sunday(
        end_date
    )


def temperature_daily_dataset(
    region: ZonedBaseRegion,
    ystart: int,
    yend: int,
    window: int = 1,
    align_weeks: bool = False,
    data_path: Path | None = None,
) -> xr.Dataset:
    """
    Returns daily dataset of temperature for a iso3 code for a closed,
    inclusive range of years, aligned with weeks beginning on Monday, such that
    resampling with W-MON returns values representing full weeks.

    The returned dataset has the following variables:
    - t2m: weekly mean of the daily mean temperature
    - mx2t24: weekly mean of the daily maximum temperature
    - mn2t24: weekly mean of the daily minimum temperature
    """
    pool = get_dataset_pool(region, data_path)
    assert_data_available_for_weekly_reduce(region, ystart, yend, data_path)
    cds0 = pool[ystart - 1]
    ds = temperature_stat_daily(cds0)
    for year in range(ystart, yend + 1):
        cdsy = pool[year]
        ds_y = temperature_stat_daily(cdsy)
        ds = xr.concat([ds, ds_y], dim="valid_time")

    if yend in pool.part_years:
        last_timepoint = cdsy.instant.valid_time.values.max()
        tend = get_last_sunday(pd.Timestamp(last_timepoint).date())
        start_date, end_date = get_date_range_for_partial_yend(
            ystart, tend, 7 * (window - 1), align_weeks
        )
    else:
        start_date, end_date = get_date_range_for_years(
            ystart, yend, 7 * (window - 1), align_weeks
        )

    return ds.sel(valid_time=slice(start_date.isoformat(), end_date.isoformat()))


def precipitation_weekly_dataset(
    region: ZonedBaseRegion,
    ystart: int,
    yend: int,
    window: int = 1,
    data_path: Path | None = None,
) -> xr.Dataset:
    """
    Returns weekly dataset of precipitation for a iso3 code for a
    closed, inclusive range of years.

    The returned dataset has the following variables:
    - tp: weekly sum of the total daily precipitation
    """
    pool = get_dataset_pool(region, data_path)
    avail_years = set(pool.years + pool.part_years)  # allow partial years here also
    required_years = set(
        range(ystart - 1, yend + 1)
    )  # one extra year required for windowed data
    if not required_years <= avail_years:
        raise ValueError(
            f"Required years not available in DatasetPool for {region.name!r}:\n"
            f"\t{required_years - avail_years}\n"
            "\tUse `dart-pipeline get era5 VNM <year>` to download these"
        )
    # Create the initial dataset with a window to enable rolling means
    # to return a non-NA value for the first week of the year
    ds = pool.weekly_reduce(ystart, "accum", window=window - 1)
    variables = set(ds.variables) - set(ds.coords)
    to_drop = variables - {"tp"}  # drop variables other than 'tp'
    ds = ds.drop_vars(to_drop)
    tdim = find_unique_time_coord(ds)
    for year in range(ystart + 1, yend + 1):
        ds = xr.concat(
            [ds, pool.weekly_reduce(year, "accum").drop_vars(to_drop)], dim=tdim
        )
    return ds


def corrected_precipitation_weekly_dataset(
    region: ZonedBaseRegion,
    ystart: int,
    yend: int,
    window: int = 1,
    data_path: Path | None = None,
) -> xr.Dataset:
    """
    Returns weekly dataset of bias corrected precipitation for a iso3 code for a
    closed, inclusive range of years.

    The returned dataset has the following variables:
    - tp_bc: weekly sum of the total daily precipitation
    """
    # Need to get the previous year in case of window > 1
    da = xr.open_dataarray(tp_corrected_path(region.iso3, ystart - 1))

    # Create daily dataset from all years
    for y in range(ystart, yend + 1):
        da_y = xr.open_dataarray(tp_corrected_path(region.iso3, y))
        da = xr.concat([da, da_y], dim="valid_time")

    # Create daily dataset from all years
    # Optionally go up to yend + 1 to bring in some days from the succeeding year
    # for cases when Sundays are not 31 December (end of week aligns
    # with end of year)
    get_date_range = None
    spillover_path = tp_corrected_path(region.iso3, yend + 1)
    if spillover_path.exists():
        da_spillover = xr.open_dataarray(spillover_path)
        da = xr.concat([da, da_spillover], dim="valid_time")
        get_date_range = get_date_range_for_years
    else:
        # if spill over does not exists -> yend is a partial year
        last_timepoint = da.valid_time.values.max()
        get_date_range = get_date_range_for_partial_yend
        yend = get_last_sunday(pd.Timestamp(last_timepoint).date())

    # Crop to start timeseries on Mondays, with appropriate offset if window > 1
    start_date, end_date = get_date_range(
        ystart, yend, 7 * (window - 1), align_weeks=True
    )
    ds = xr.Dataset({"tp_bc": da}).sel(
        valid_time=slice(start_date.isoformat(), end_date.isoformat())
    )
    return ds.resample(valid_time="W-MON", closed="left", label="left").sum()


def fit_gamma_distribution(
    ds: xr.Dataset | xr.DataArray, window: int, dimension: str
) -> xr.Dataset:
    ds_ma = ds.rolling({dimension: window}, center=False).mean().dropna(dimension)
    # Nat log of moving averages
    ds_In = np.log(ds_ma)
    ds_In = ds_In.where(~np.isinf(ds_In))
    ds_mu = ds_ma.mean(dimension)

    # Overall mean of moving averages
    ds_mu = ds_ma.mean(dimension)

    # Summation of Natural log of moving averages
    ds_sum = ds_In.sum(dimension)

    # size of the dataset independently of the location of time position
    n = len(ds_In[dimension]) - (window - 1)

    A = np.log(ds_mu) - (ds_sum / n)
    alpha = (1 / (4 * A)) * (1 + (1 + ((4 * A) / 3)) ** 0.5)
    beta = ds_mu / alpha
    return xr.Dataset({"alpha": alpha, "beta": beta})


def balance_weekly_dataarray(
    region: ZonedBaseRegion,
    ystart: int,
    yend: int,
    window: int = 1,
    data_path: Path | None = None,
    bias_correct: bool = False,
) -> xr.DataArray:
    """
    Returns weekly dataset of potential evapotranspiration for a iso3 code for
    a closed, inclusive range of years.

    The returned dataset has the following variables:
    * balance: difference between total precipitation and potential evapotranspiration
    """
    temp = temperature_daily_dataset(
        region,
        ystart,
        yend,
        window=window,
        align_weeks=True,
        data_path=data_path,
    ).rename({"valid_time": "time"})
    pevt = xclim.indicators.convert.potential_evapotranspiration(
        tasmin=temp.mn2t24, tasmax=temp.mx2t24, tas=temp.t2m
    )["evspsblpot"]
    # closed and label MUST be identical with that obtained from
    # precipitation_weekly_dataset, which in turn must be aligned
    # with geoglue.cds.weekly_reduce
    pevt = pevt.resample(time="W-MON", closed="left", label="left").sum()

    # Resample precipitation to weekly sum
    precipitation_weekly_func = (
        corrected_precipitation_weekly_dataset
        if bias_correct
        else precipitation_weekly_dataset
    )
    ds_precip = precipitation_weekly_func(
        region, ystart, yend, window=window, data_path=data_path
    ).rename({"valid_time": "time"})
    assert ds_precip.time.min() == pevt.time.min()
    assert ds_precip.time.max() == pevt.time.max()
    tp_col = "tp_bc" if bias_correct else "tp"
    balance = (ds_precip[tp_col] - pevt).rename("balance")
    return balance.rename({"time": "valid_time"})


def standardized_precipitation(
    var: Literal["spi", "spei", "spi_corrected", "spei_corrected"],
    ds: xr.Dataset,
    ds_ref: xr.Dataset,
    window: int,
    dimension: str,
) -> xr.DataArray:
    """
    The goal of this function is to measure SPI or SPIE by introducing
    precipitation/ precipitation - potential evapotranspiration data. In order
    to measure SPI, first we need to measure the parameters of a gamma
    distribution using historical data, and then adjust the precipitation data
    to that distribution.

    Parameters
    ----------
    ds
       Data we want to adjust. Depending upon the choice of ``var``, certain
       columns must be present. If var="SPI", ds and ds_ref must contain tp
       (total_precipitation) if var="SPEI" ds and ds_ref must contain the
       product of precipitation - potential evapotranspiration
    ds_ref
       The historical dataset that we will use to obtain the gamma parameters
    window
       The time window length used to measure SPI.
    dimension
       The dimension over which to compute the rolling mean and gamma parameters
    var
       The variable name to be adjusted ('tp' for precipitation,
       'tp_bc' for corrected precipitation) 'balance' for measuring
       SPEI

    ds and ds_ref must contain the same variable (tp for measuring SPI and
    precipitation - potential evapotranspiration if for SPEI)

    Returns
    -------
    The standardized precipitation index (SPI) or SPEI for the given variable.
    """
    tp = "tp" if not var.endswith("_corrected") else "tp_bc"
    match var.removeprefix("bc_"):
        case "spi":
            params = fit_gamma_distribution(
                ds_ref[tp], window=window, dimension=dimension
            )
        case "spei":
            params = fit_gamma_distribution(ds_ref, window=window, dimension=dimension)
    ds_ma = ds.rolling(time=window, center=False).mean()

    def gamma_func(data, a, scale):
        return scipy.stats.gamma.cdf(data, a=a, scale=scale)

    gamma = xr.apply_ufunc(gamma_func, ds_ma, params.alpha, params.beta, join="outer")  # type: ignore
    # standardized precipitation index (inverse of CDF)
    norminv = functools.partial(scipy.stats.norm.ppf, loc=0, scale=1)
    norm_spi = xr.apply_ufunc(norminv, gamma, join="outer")

    var_without_suffix: Literal["spi", "spei"] = var.removesuffix("_corrected")  # type: ignore
    match var_without_suffix:
        case "spi":
            return norm_spi[tp].rename(var)
        case "spei":
            return norm_spi.rename(var)
