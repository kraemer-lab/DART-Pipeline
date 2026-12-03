#!/bin/bash
# Process weather data
#
# Fit SPI and SPEI gamma parameters
# Run SPI and SPEI calculations for each year from start_year to end_year
#
# Run rest of the processing (core.weekly or core.daily)
# Concatenate output into one file (if weekly timestep)
#
# Aggregation is weighted by the raster set in WEIGHTS (with WEIGHTS_SEX and
# WEIGHTS_AGE for age_sex), see config.sh. Defaults to `worldpop.pop_count`.
#

set -eou pipefail

if [ "$#" -ne 1 ]; then
    echo "usage: $(basename "$0") config.sh"
    exit 1
fi

# shellcheck disable=SC1090
. "$1"

_res="${TEMPORAL_RESOLUTION:-weekly}"

if [ "$_res" != "daily" ] &&  [ "$_res" != "weekly" ]; then
    echo "error: invalid TEMPORAL_RESOLUTION, must be one of 'daily' or 'weekly'"
    exit 1
fi

"$(dirname "$0")/remove_superseded_part_files.sh" "$1"

# Special reassignment for HCM/VNM region
_region="$ISO3"
if [[ "$ISO3" == HCM* ]]; then
  ISO3=VNM
fi

# Raster used to weight aggregation, WEIGHTS is optional for older config files
_weights_args=(weights="${WEIGHTS:-pop_count}")
if [ -n "${WEIGHTS_SEX:-}" ]; then
    _weights_args+=(sex="$WEIGHTS_SEX")
fi
if [ -n "${WEIGHTS_AGE:-}" ]; then
    _weights_args+=(age="$WEIGHTS_AGE")
fi

# Recompute outputs that already exist, OVERWRITE is optional for older config files
_overwrite_args=()
if [ "${OVERWRITE:-0}" -eq 1 ]; then
    _overwrite_args+=(overwrite)
fi

echo "Processing ERA5 weather for $_region-$ADMIN (ISO3: $ISO3) ${START_YEAR}-${END_YEAR}, ${_weights_args[*]} ${_overwrite_args[*]}"

# shellcheck disable=SC2154
if [ "$BC_ENABLE" -eq 1 ]; then
    uv run dart-pipeline process era5 "$_region-$ADMIN" "${START_YEAR}-${END_YEAR}" \
        temporal_resolution="$TEMPORAL_RESOLUTION" "${_weights_args[@]}" "${_overwrite_args[@]}"
else
    uv run dart-pipeline process era5 "$_region-$ADMIN" "${START_YEAR}-${END_YEAR}" \
        temporal_resolution="$TEMPORAL_RESOLUTION" "${_weights_args[@]}" "${_overwrite_args[@]}" skip_correction
fi
