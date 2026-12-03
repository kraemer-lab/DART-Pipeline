import logging
import os
import re
import string
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Literal

import xarray as xr
from geoglue.region import BaseRegion
from geoglue.util import read_geotiff

from ...paths import get_path
from ..worldpop import (
    WORLDPOP_AGE_GROUPS,
    age_group_end,
    get_worldpop,
    get_worldpop_age_sex_path,
    parse_age_groups,
    parse_sexes,
    worldpop_age_sex_year,
)

logger = logging.getLogger(__name__)

WeightsKind = Literal["pop_count", "age_sex", "file"]

FILE_TEMPLATE_VARIABLES = {"year", "iso3", "iso3_lower"}

WEIGHTS_USAGE = (
    "use weights=pop_count (WorldPop population count, the default), "
    "weights=age_sex with optional sex= and age= (WorldPop age and sex "
    "structures, 2015-2030), or weights=<path to a raster file>, where the "
    "path can contain $year, $iso3 and $iso3_lower, "
    "e.g. weights='/data/${iso3_lower}_pop_$year.tif'"
)


def describe_age_groups(ages: Sequence[int]) -> str:
    """Describes WorldPop age groups as inclusive age ranges

    Consecutive age groups are merged, so ``[0, 1, 5, 10]`` is ``0-14`` and
    ``[0, 1, 65, 70, 75, 80, 85, 90]`` is ``0-4,65+``.
    """
    runs: list[list[int]] = []
    for age in sorted(ages):
        i = WORLDPOP_AGE_GROUPS.index(age)
        if runs and WORLDPOP_AGE_GROUPS.index(runs[-1][-1]) == i - 1:
            runs[-1].append(age)
        else:
            runs.append([age])
    parts = []
    for run in runs:
        start, end = run[0], age_group_end(run[-1])
        if end is None:
            parts.append(f"{start}+")
        else:
            parts.append(str(start) if start == end else f"{start}-{end}")
    return ",".join(parts)


def _file_label(template: str) -> str:
    "Folder name for a weights raster file, from its file name"
    stem = Path(template).stem
    stem = re.sub(r"[${}]", "", stem)
    # no dots, as get_path() treats a last argument with a dot as a file name
    return re.sub(r"[^A-Za-z0-9_+,-]+", "_", stem).strip("_")


@lru_cache(maxsize=2)
def _read_weights(path: str) -> xr.DataArray:
    "Reads a weights raster, cells without data have weight 0"
    da = read_geotiff(path)
    if set(da.dims) != {"latitude", "longitude"}:
        raise ValueError(
            f"Weights raster must have a single band, got dimensions {da.dims}: {path}"
        )
    return da.fillna(0)


@dataclass(frozen=True)
class WeightsSpec:
    """Selects the raster used to weight ERA5 zonal aggregation

    Use :func:`parse_weights` to make one from command line parameters.
    The class is immutable and can be pickled, so that it can be passed to
    worker processes.

    Attributes
    ----------
    kind : str
        ``pop_count`` (WorldPop population count), ``age_sex`` (sum of
        WorldPop age and sex structures) or ``file`` (a raster file)
    sexes : tuple[str, ...]
        For ``age_sex``, the sexes to sum: ``f`` and ``m``, or ``t``
    ages : tuple[int, ...]
        For ``age_sex``, the first ages of the age groups to sum
    template : str
        For ``file``, path to the raster, can contain ``$year``, ``$iso3``
        and ``$iso3_lower``
    """

    kind: WeightsKind = "pop_count"
    sexes: tuple[str, ...] = ()
    ages: tuple[int, ...] = ()
    template: str = ""

    @property
    def is_default(self) -> bool:
        return self.kind == "pop_count"

    @property
    def label(self) -> str:
        "Short name of the weights, such as ``age_sex_t_0-14``"
        match self.kind:
            case "pop_count":
                return "pop_count"
            case "age_sex":
                ages = describe_age_groups(self.ages)
                return f"age_sex_{''.join(self.sexes)}_{ages}"
            case "file":
                return _file_label(self.template)

    @property
    def subdir(self) -> tuple[str, ...]:
        """Subfolder of the ERA5 output and scratch folders for these weights

        Empty for the default weights, so that the default output paths do
        not change.
        """
        return () if self.is_default else (self.label,)

    @property
    def description(self) -> str:
        "Description of the weights, stored in the DART_weights attribute"
        match self.kind:
            case "pop_count":
                return "worldpop.pop_count"
            case "age_sex":
                return (
                    f"worldpop.age_sex_structure sex={','.join(self.sexes)} "
                    f"age={describe_age_groups(self.ages)}"
                )
            case "file":
                return f"file {self.template}"

    def fetch(self, region: BaseRegion, year: int) -> None:
        """Makes sure that the weights raster for a year is available

        Downloads WorldPop data if needed and makes the summed age and sex
        raster. Call this for every year before starting parallel processing,
        so that worker processes only read files.
        """
        match self.kind:
            case "pop_count":
                get_worldpop(region, year, nodata_impute=0)  # type: ignore
            case "age_sex":
                self._age_sex_path(region, year)
            case "file":
                self._file_path(region, year)

    def raster(self, region: BaseRegion, year: int) -> xr.DataArray:
        """Returns the weights raster for a year

        Cells without data have weight 0.
        """
        match self.kind:
            case "pop_count":
                return get_worldpop(region, year, nodata_impute=0)  # type: ignore
            case "age_sex":
                return _read_weights(str(self._age_sex_path(region, year)))
            case "file":
                return _read_weights(str(self._file_path(region, year)))

    def _file_path(self, region: BaseRegion, year: int) -> Path:
        assert region.iso3 is not None
        path = Path(
            string.Template(self.template).substitute(
                year=year, iso3=region.iso3.upper(), iso3_lower=region.iso3.lower()
            )
        )
        if not path.exists():
            raise FileNotFoundError(f"Weights raster not found for {year=}: {path}")
        return path

    def _age_sex_path(self, region: BaseRegion, year: int) -> Path:
        """Returns the path to the sum of the selected age and sex rasters

        The sum is computed once and stored in the scratch folder.
        """
        assert region.iso3 is not None
        year = worldpop_age_sex_year(str(year))
        iso3 = region.iso3.upper()
        output = get_path(
            "scratch",
            iso3,
            "worldpop",
            f"{iso3.lower()}_{self.label}_{year}_CN_1km_R2025A_UA_v1.tif",
        )
        if output.exists():
            return output
        logger.info(
            "Summing %d WorldPop age and sex rasters for %s, year %d (%s)",
            len(self.sexes) * len(self.ages),
            iso3,
            year,
            self.description,
        )
        import rioxarray  # noqa: F401, registers the .rio accessor

        total: xr.DataArray | None = None
        # rasters must share a grid, fail rather than drop cells that differ
        with xr.set_options(arithmetic_join="exact"):
            for sex in self.sexes:
                for age in self.ages:
                    da = read_geotiff(get_worldpop_age_sex_path(region, year, sex, age))
                    total = da.fillna(0) if total is None else total + da.fillna(0)
        assert total is not None
        # ERA5 tasks for the same year can read this file at the same time,
        # so write to a temporary file and rename it
        fd, tmp = tempfile.mkstemp(dir=output.parent, suffix=".tif")
        os.close(fd)
        try:
            total.astype("float32").rio.to_raster(tmp)
            os.replace(tmp, output)
        finally:
            Path(tmp).unlink(missing_ok=True)
        return output


DEFAULT_WEIGHTS = WeightsSpec()


def parse_weights(
    weights: str | None = None,
    sex: str | None = None,
    age: str | int | None = None,
) -> WeightsSpec:
    """Parses the ``weights``, ``sex`` and ``age`` parameters of ``process era5``

    Parameters
    ----------
    weights : str | None
        One of:

        - ``pop_count`` or None: WorldPop population count, the default
        - ``age_sex``: sum of WorldPop age and sex structures, selected with
          ``sex`` and ``age``. Only available from 2015 to 2030
        - path to a raster file. The path can contain ``$year``, ``$iso3``
          and ``$iso3_lower``, which are replaced for each year. Quote the
          path in the shell so that ``$year`` is not expanded
    sex : str | None
        Only for ``weights=age_sex``: comma separated sexes, ``f`` (female),
        ``m`` (male) or ``t`` (both). Default is ``f,m``. ``t`` cannot be
        combined with ``f`` or ``m``, as this would count people twice
    age : str | int | None
        Only for ``weights=age_sex``: ages to include, such as ``0-14`` or
        ``0-4,65+``, see :func:`dart_pipeline.metrics.worldpop.parse_age_groups`.
        Default is all ages

    Returns
    -------
    WeightsSpec
    """
    if weights is not None and not isinstance(weights, str):
        raise ValueError(f"Invalid {weights=}, {WEIGHTS_USAGE}")
    if weights != "age_sex" and (sex is not None or age is not None):
        raise ValueError(
            f"sex= and age= select WorldPop age and sex structures, use them "
            f"with weights=age_sex (got weights={weights or 'pop_count'})"
        )
    if weights is None or weights == "pop_count":
        return DEFAULT_WEIGHTS
    if weights == "age_sex":
        sexes = parse_sexes(sex)
        if "t" in sexes and len(sexes) > 1:
            raise ValueError(
                f"Invalid {sex=} for weights=age_sex: t (both) already includes "
                "female and male, use sex=t or sex=f,m"
            )
        return WeightsSpec(
            "age_sex", sexes=tuple(sexes), ages=tuple(parse_age_groups(age))
        )

    if not Path(weights).suffix:
        raise ValueError(f"Invalid {weights=}, {WEIGHTS_USAGE}")
    template = str(Path(weights).expanduser().absolute())
    if not string.Template(template).is_valid():
        raise ValueError(
            f"Invalid {weights=}: $ must be followed by year, iso3 or iso3_lower"
        )
    identifiers = set(string.Template(template).get_identifiers())
    if unknown := identifiers - FILE_TEMPLATE_VARIABLES:
        raise ValueError(
            f"Invalid {weights=}: unknown template variables {sorted(unknown)}, "
            f"only $year, $iso3 and $iso3_lower can be used"
        )
    spec = WeightsSpec("file", template=template)
    if not spec.label:
        raise ValueError(
            f"Invalid {weights=}: could not make a folder name from the file name"
        )
    return spec


def as_weights_spec(weights: WeightsSpec | None) -> WeightsSpec:
    """Returns weights passed to an ERA5 sub-processor, default if None

    Only ``process era5`` takes the ``weights`` parameter from the command
    line, as it writes outputs for other weights to a separate folder. A
    sub-processor such as ``process era5.spi`` would write them to the default
    path, so a string from the command line is not accepted.
    """
    if weights is None:
        return DEFAULT_WEIGHTS
    if isinstance(weights, WeightsSpec):
        return weights
    raise ValueError(
        f"weights={weights!r} is only supported by 'dart-pipeline process era5'"
    )
