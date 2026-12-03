# Configuration

While `dart-pipeline` can process individual data sources, for convenience, we
provide a
[`config.sh`](https://github.com/kraemer-lab/DART-Pipeline/blob/main/config.sh)
that can be used by a set of [Bash
scripts](https://github.com/kraemer-lab/DART-Pipeline/tree/main/scripts) to run
the pipeline. This simplifies calling the pipeline by allowing all the options
to be defined in one place. The configuration file has the following settings.
that are used for data selection, resolution, and optional bias correction
during pipeline execution.

## Configuration Parameters

ISO3
: Three-letter ISO country code.
  **Example**: `VNM` (Vietnam)

ADMIN
: Administrative level for spatial aggregation.
  **Options**: `1`, `2`, or `3`

TEMPORAL_RESOLUTION
: Time resolution for processing core climate parameters such as temperature (`t2m`), relative humidity (`r`), and maximum temperature (`mx2t24`).
  **Options**: `daily`, `weekly`
  **Default**: `weekly`
  Note: SPI and SPEI are always computed at a weekly resolution. At daily resolution, outputs are not concatenated into single files due to resolution mismatches.

START_YEAR
: First year of the study period.
  **Example**: `2001`

END_YEAR
: Last year of the study period.
  **Example**: `2019`
  Note: Data is also fetched one year before and after this period to align with ISO week requirements.

INDEX_START_YEAR
: Start year for SPI and SPEI gamma parameter estimation.
  Defaults to `START_YEAR`, can be overridden if necessary for statistical robustness.

INDEX_END_YEAR
: End year for SPI and SPEI gamma parameter estimation.
  Defaults to `END_YEAR`.

WEIGHTS
: Raster that weather data is resampled to and that weights its aggregation
  to administrative regions. Passed to `dart-pipeline process era5` as
  `weights=`.
  **Options**:
  - `pop_count`: WorldPop population count
  - `age_sex`: sum of [WorldPop age and sex structures](https://hub.worldpop.org/geodata/listing?id=139),
    selected with `WEIGHTS_SEX` and `WEIGHTS_AGE`. Only available for 2015-2030
  - path to a raster file. The path can contain `$year`, `$iso3` and
    `$iso3_lower`, which are replaced for each year. Use single quotes, e.g.
    `WEIGHTS='/data/pop_$year.tif'`

  **Default**: `pop_count`
  Note: outputs for weights other than `pop_count` are written to a subfolder
  of `output/ISO3/era5` named after the weights, such as `age_sex_t_0-14`, so
  that they do not replace outputs made with other weights.

WEIGHTS_SEX
: Only for `WEIGHTS=age_sex`. Sexes to include: `f,m` (female and male), `f`,
  `m`, or `t` (both, a separate WorldPop raster). `t` cannot be combined with
  `f` or `m`.
  **Default**: `f,m`

WEIGHTS_AGE
: Only for `WEIGHTS=age_sex`. Comma separated ages or age ranges, such as
  `0-14` or `0-4,65+`. WorldPop age groups are <1, 1-4, 5-9, ..., 85-89 and
  90+, so a range is widened to whole age groups: `0-5` selects ages 0-9.
  **Default**: all ages

BC_ENABLE
: Enables or disables bias correction.
  **Values**: `1` (enabled), anything else disables it.

BC_PRECIP_REF
: Reference dataset for total precipitation, used in bias correction.
  **Example**: Dataset such as [REMOCLIC. 2016](https://search.diasjp.net/en/dataset/VnGP_010) that provides a reference precipitation dataset (for Vietnam)

BC_CLIP_PRECIP_PERCENTILE
: Percentile at which reference data is clipped for precipitation bias correction. This
  is done to reduce the effect of outliers in bias correction using quantile mapping.
  **Default**: 0.99

BC_HISTORICAL_FORECAST
: Historical forecast dataset from ECMWF MARS service.
  **Notes**: This is used for correcting forecast data. This data is not open-access.

BC_HISTORICAL_OBS
: Historical observation dataset used for bias correction. Must include:
  - `t2m`: 2-meter air temperature
  - `r`: Relative humidity
  - `tp`: Total precipitation
  **Notes**: This can be generated using `uv run dart-pipeline process era5.prep_bias_correct`


Note that data is always fetched one year prior to and one year after the
included period (`_fetch_start_year` and `_fetch_end_year` in the script). This
is so that we can perform ISO week alignment for calculation of standardised
indices such as SPI and SPEI.

Once the configuration is setup, individual scripts can be called as follows

```shell
bash scripts/scriptname.sh config.sh
```
This will read variables from the configuration file
