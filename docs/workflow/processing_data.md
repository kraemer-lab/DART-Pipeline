# Processing data

The `scripts/process_weather.sh` script pprocesses weather data for a configured
region and time range. This includes:

- Fitting gamma parameters for SPI and SPEI
- Running SPI and SPEI calculations
- Processing core weather variables at weekly or daily resolution
- Optionally applying bias correction
- Concatenating output when using weekly resolution

## Overview

This script serves as the main processor in the climate data pipeline. It reads configuration options, determines whether bias correction should be applied, and uses `dart-pipeline` to generate final weather datasets.

## Usage

```bash
./scripts/process_weather.sh path/to/config.sh
```

## Data storage

The processing pipeline creates the following outputs:

- `output/ISO3/era5`: Zonally aggregated dataset for weather variables,
  including SPI and SPEI. If at weekly resolution, these files are concatenated
  into one file: `ISO3-ADMIN-Y1-YN-era5.nc`.
- `output/ISO3/worldpop`: Population counts, zonally aggregated, stored as
  `ISO3-ADMIN-YYYY-worldpop.pop_count.nc`, one for each year.

## Weighting

Weather data is resampled to the grid of a weights raster and then aggregated
to administrative regions, weighted by that raster. By default this is the
WorldPop population count. Set `WEIGHTS` in the [configuration](configuration.md),
or pass `weights=` to `dart-pipeline process era5`, to use another raster:

```bash
# children aged 0-14, both sexes
uv run dart-pipeline process era5 VNM-2 2016-2024 weights=age_sex sex=t age=0-14

# a raster for each year, $year is replaced by dart-pipeline
uv run dart-pipeline process era5 VNM-2 2016-2024 weights='/data/pop_$year.tif'
```

WorldPop age and sex rasters are downloaded if needed. To download them in
advance, run `scripts/fetch_age_sex.sh config.sh sex=t age=0-14`.

Outputs for weights other than `pop_count` are written to a subfolder of
`output/ISO3/era5` named after the weights, such as
`output/VNM/era5/age_sex_t_0-14/VNM-2-2016-2024-era5.core_weekly.nc`. The
weights are recorded in the `DART_weights` attribute of each output file.
Gamma parameters for SPI and SPEI do not depend on the weights, so they are
always stored in `output/ISO3/era5` and shared between weights.

Only `dart-pipeline process era5` takes `weights=`. Sub-processors such as
`era5.spi` or `era5.core_weekly`, when run on their own, always use WorldPop
population.
