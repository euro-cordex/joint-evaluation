import cordex as cx
import cf_xarray as cfxr
import xarray as xr
import xesmf as xe
from warnings import warn
import numpy as np
import pandas as pd
import os
import cftime
from evaltools.source import get_source_collection, open_and_sort
import matplotlib.pyplot as plt
from datetime import datetime
from scipy.stats import rankdata

import cmocean

default_attrs_ = [
    "project_id",
    "domain_id",
    "institution_id",
    "driving_source_id",
    "driving_experiment_id",
    "driving_variant_label",
    "source_id",
    "version_realization",
    "frequency",
    "variable_id",
    "version",
]

var_dic = {
    "tas": {
        "variable": "tas",
        "name": "Temperature BIAS [K]",
        "diff": "abs",
        "aggr": "mean",
        "levels": [-5, -4, -3, -2, -1, -0.5, 0.5, 1, 2, 3, 4, 5],
        "cmap": "RdBu_r",
        "units": "K",
        "datasets": ["era5", "cerra"],
    },
    "pr": {
        "variable": "pr",
        "name": "Precipitation BIAS [%]",
        "diff": "rel",
        "aggr": "mean",
        "levels": [
            -100,
            -90,
            -80,
            -70,
            -60,
            -50,
            -40,
            -30,
            -20,
            -10,
            10,
            20,
            30,
            40,
            50,
            60,
            70,
            80,
            90,
            100,
        ],
        "cmap": "BrBG",
        "units": "%",
        "datasets": ["era5", "cerra-land", "rocio-ibeb"],
    },
    "psl": {
        "variable": "psl",
        "name": "Sea-level pressure BIAS [hp]",
        "diff": "rel",
        "aggr": "mean",
        "levels": np.arange(-6, 7, 1),
        "cmap": "RdBu_r",
        "units": "hpa",
        "datasets": ["era5", "cerra"],
    },
    "pr95": {
        "variable": "pr",
        "name": "Precipitation 95%-P [%]",
        "diff": "rel",
        "aggr": "P95",
    },
    "tas95": {
        "variable": "tas",
        "name": "Temperature 95%-P [K]",
        "diff": "abs",
        "aggr": "P95",
    },
}

e_obs_dic = {
    "tas": {"cmap": cmocean.cm.thermal, "levels": np.arange(264, 303, 3), "units": "K"},
    "pr": {
        "cmap": cmocean.cm.rain,
        "levels": [0, 30, 60, 90, 120, 150, 210, 270, 330, 360, 420, 480],
        "units": "mm",
    },
}

import numpy as np
from matplotlib.colors import (
    ListedColormap,
    BoundaryNorm,
    LinearSegmentedColormap,
)

# ============================================================
# TAS: blue -> green -> yellow -> orange -> red
tas_base_cmap = LinearSegmentedColormap.from_list(
    "tas_custom",
    [
        "#025BAA",  # dark blue
        "#006BB7",  # blue
        "#0094DE",  # cyan
        "#7BB5E2",  # light blue
        "#39B54A",  # green
        "#C2DB2B",  # yellow-green
        "#F7ED05",  # yellow
        "#FFCE00",  # yellow-orange
        "#F77E1F",  # orange
        "#EF4221",  # red
        "#BC4E36",  # brick red
        "#9C5A5A",  # muted red
        "#83534A",  # dark brown
    ],
)
tas_levels = np.arange(264, 303, 3)
tas_colors = tas_base_cmap(
    np.linspace(0, 1, len(tas_levels) - 1)
)
tas_cmap = ListedColormap(tas_colors)
tas_cmap.set_over("#C62828")
tas_cmap.set_under("#0B1452") 
tas_norm = BoundaryNorm(
    tas_levels,
    ncolors=tas_cmap.N,
    clip=False,
)

pr_base_cmap = LinearSegmentedColormap.from_list(
    "pr_custom",
    [
        "#F35323",  # red
        "#F98F1B",  # orange
        "#FFC210",  # yellow-orange
        "#FEF400",  # yellow
        "#C2D82D",  # yellow-green
        "#9AB948",  # olive green
        "#73945A",  # green
        "#BBBBDB",  # lavender
        "#609CD4",  # light blue
        "#066CBC",  # blue
        "#293493",  # dark blue
    ],
)

pr_levels = [
    0, 30, 60, 90, 120, 150,
    210, 270, 330, 360, 420, 480
]

pr_colors = pr_base_cmap(
    np.linspace(0, 1, len(pr_levels) - 1)
)

pr_cmap = ListedColormap(pr_colors)
pr_cmap.set_under("#FFFFFF")
pr_cmap.set_over("#001F5B") 
pr_norm = BoundaryNorm(
    pr_levels,
    ncolors=pr_cmap.N,
    clip=False,
)

e_obs_dic = {
    "tas": {
        "cmap": tas_cmap,
        "norm": tas_norm,
        "levels": tas_levels,
        "units": "K",
    },

    "pr": {
        "cmap": pr_cmap,
        "norm": pr_norm,
        "levels": pr_levels,
        "units": "mm",
    },
}

def get_eobs_cmap(variable, season):
    
    if variable == "tas":

        tas_base_cmap = LinearSegmentedColormap.from_list(
            "tas_custom",
            [
                "#025BAA",  # dark blue
                "#006BB7",  # blue
                "#0094DE",  # cyan
                "#7BB5E2",  # light blue
                "#39B54A",  # green
                "#C2DB2B",  # yellow-green
                "#F7ED05",  # yellow
                "#FFCE00",  # yellow-orange
                "#F77E1F",  # orange
                "#EF4221",  # red
                "#BC4E36",  # brick red
                "#9C5A5A",  # muted red
                "#83534A",  # dark brown
            ],
        )

        if season == 'DJF':
            levels = np.arange(252, 291, 3)
        elif season == 'MAM':
            levels = np.arange(258, 297, 3)
        elif season == 'JJA':
            levels = np.arange(264, 303, 3)
        elif season == 'SON':
            levels = np.arange(258, 297, 3)
        
        colors = tas_base_cmap(
            np.linspace(0, 1, len(levels) - 1)
        )

        cmap = ListedColormap(colors)

        cmap.set_under("#0B1452")
        cmap.set_over("#C62828")

        norm = BoundaryNorm(
            levels,
            ncolors=cmap.N,
            clip=False,
        )

        return {
            "cmap": cmap,
            "norm": norm,
            "levels": levels,
            "units": "K",
        }

    elif variable == "pr":

        pr_base_cmap = LinearSegmentedColormap.from_list(
            "pr_custom",
            [
                "#F35323",
                "#F98F1B",
                "#FFC210",
                "#FEF400",
                "#C2DB2B",
                "#9AB948",
                "#73945A",
                "#BBBBDB",
                "#609CD4",
                "#066CBC",
                "#293493",
            ],
        )

        levels = [
            0, 30, 60, 90, 120, 150,
            210, 270, 330, 360, 420, 480
        ]

        colors = pr_base_cmap(
            np.linspace(0, 1, len(levels) - 1)
        )

        cmap = ListedColormap(colors)

        cmap.set_under("#FFFFFF")
        cmap.set_over("#001F5B")

        norm = BoundaryNorm(
            levels,
            ncolors=cmap.N,
            clip=False,
        )

        return {
            "cmap": cmap,
            "norm": norm,
            "levels": levels,
            "units": "mm",
        }


variable_mapping = {
    "cerra": {"tas": "t2m", "pr": "tp"},
    "cerra-land": {"tas": "tas", "pr": "tp"},
    "era5": {"tas": "t2m", "pr": "tp"},
    'rocio-ibeb': {"pr": "precipitation"},
}

# List of models that need regridding although they are on rotated pole
special_case = ["WRF451Q", "RegCM5-0", "HadREM3-GA7-05"]


def is_special_case(dset_id):
    return any(source_id in dset_id.split(".") for source_id in special_case)


def load_obs(variable, dataset, frequency = 'mon', add_fx=True, mask=True):
    root = f"/mnt/CORDEX_CMIP6_tmp/aux_data/{dataset}/{frequency}/{variable}/"

    if dataset in ["cerra", "cerra-land", "era5"]:
        ds = xr.open_mfdataset(
            np.sort(list(traverseDir(root))), concat_dim="valid_time", combine="nested"
        )
        ds = ds.rename({"valid_time": "time"})
        #ds = fix_360_longitudes(ds, lonname="longitude")
    elif dataset == 'rocio-ibeb':
        ds = xr.open_mfdataset(
            np.sort(list(traverseDir(root))), concat_dim="time", combine="nested"
        )
        ds = ds.isel(height=0)
        ds = ds.resample(time="ME").mean().compute()
        ds["lon"] = ds["lon"].isel(time=800, drop=True)
        ds["lat"] = ds["lat"].isel(time=800, drop=True)
        
    if add_fx is True:
        files_fx = list(traverseDir(f"/mnt/CORDEX_CMIP6_tmp/aux_data/{dataset}/fx/"))
        files_fx = [f for f in files_fx if "fixed" in f]
        for fx in ["orog", "sftlf", "areacella"]:
            file_fx = [f for f in files_fx if fx in f]
            if file_fx:
                ds_fx = xr.open_dataset(file_fx[0])
                #ds_fx = fix_360_longitudes(ds_fx, lonname="longitude")
                #ds_fx, ds = xr.align(ds_fx, ds, join="inner")
                print(f"merging {dataset} with {fx}")
                ds[fx] = ds_fx[fx]
        if mask is True:
            sftlf = ds["sftlf"]
            ds["mask"] = sftlf > 0
    return ds


def add_bounds(ds):
    if "longitude" not in ds.cf.bounds and "latitude" not in ds.cf.bounds:
        ds = cx.transform_bounds(ds, trg_dims=("vertices_lon", "vertices_lat"))
    lon_bounds = ds.cf.get_bounds("longitude")
    lat_bounds = ds.cf.get_bounds("latitude")
    bounds_dim = [dim for dim in lon_bounds.dims if dim not in ds.indexes][0]
    # reshape bounds for xesmf
    ds = ds.assign_coords(
        lon_b=cfxr.bounds_to_vertices(
            lon_bounds, bounds_dim=bounds_dim, order="counterclockwise"
        ),
        lat_b=cfxr.bounds_to_vertices(
            lat_bounds, bounds_dim=bounds_dim, order="counterclockwise"
        ),
    )
    return ds


def mask_with_sftlf(ds, sftlf=None):
    if sftlf is None and "sftlf" in ds:
        sftlf = ds["sftlf"]
        # for var in ds.data_vars:
        #    if var != "sftlf":
        #        ds[var] = ds[var].where(sftlf > 0)
        ds["mask"] = sftlf > 0
    else:
        warn("sftlf not found in dataset")
    return ds


def open_datasets(
    variables,
    frequency="mon",
    mask=True,
    add_fx=None,
    merge_fx=True,
    add_missing_bounds=True,
    rewrite_grid=True,
    apply_fixes=True,
    **kwargs,
):
    if merge_fx is True and add_fx is None:
        add_fx = ["orog", "sftlf", "sfturf"]
    cat = get_source_collection(variables, frequency, add_fx=add_fx, **kwargs)
    dsets = open_and_sort(cat, merge_fx=merge_fx, apply_fixes=apply_fixes)
    if rewrite_grid is True:
        for dset_id, ds in dsets.items():
            if not is_special_case(dset_id):
                print(f"Rewriting coordinates for {dset_id}")
                try:
                    dsets[dset_id] = rewrite_coords(ds)
                except Exception as e:
                    warn(f"Error rewriting coordinates for {dset_id}: {e}")
                    # dsets[dset_id] = ds
    if mask is True:
        for ds in dsets.values():
            mask_with_sftlf(ds)
    if add_missing_bounds is True:
        for dset_id, ds in dsets.items():
            dsets[dset_id] = add_bounds(ds)
    return dsets


def create_cordex_grid(domain_id):
    grid = cx.domain(domain_id, bounds=True, mip_era="CMIP6")
    # grid["lon"].attrs = {}
    # grid["vertices_lat"].attrs = {}
    lon_b = cfxr.bounds_to_vertices(
        grid.vertices_lon, bounds_dim="vertices", order="counterclockwise"
    )
    lat_b = cfxr.bounds_to_vertices(
        grid.vertices_lat, bounds_dim="vertices", order="counterclockwise"
    )
    return grid.assign_coords(lon_b=lon_b, lat_b=lat_b)


def create_regridder(source, target, method="bilinear"):
    regridder = xe.Regridder(source, target, method=method, unmapped_to_nan=True)
    return regridder

def regrid(ds, regridder, mask_after_regrid=False):
    ds_regrid = regridder(ds)
    if mask_after_regrid:
        for var in ds.data_vars:
            if var not in ["orog", "sftlf", "areacella"]:
                ds_regrid[var] = ds_regrid[var].where(ds_regrid["sftlf"] > 0.0)
    return ds_regrid

def regrid_dsets(dsets, target_grid, method="bilinear"):
    for dset_id, ds in dsets.items():
        try:
            mapping = ds.cf["grid_mapping"].grid_mapping_name
        except KeyError as e:
            warn(f"KeyError: {e} for {dset_id}")
            mapping = "rotated_latitude_longitude"
        if mapping != "rotated_latitude_longitude" or is_special_case(dset_id):
            print(f"regridding {dset_id} with grid_mapping: {mapping}")
            regridder = create_regridder(ds, target_grid, method=method)
            print(regridder)
            dsets[dset_id] = regrid(ds, regridder)
    return dsets

#def regrid_dsets(dsets, target_grid, method="bilinear"):
#    for dset_id, ds in dsets.items():
#        regridder = create_regridder(ds, target_grid, method=method)
#        dsets[dset_id] = regrid(ds, regridder)
#    return dsets

def mask_invalid(ds, vars=None, threshold=0.1):
    if isinstance(vars, str):
        vars = [vars]
    if vars is None:
        var = list(ds.data_vars)
    for var in vars:
        var_nan = ds[var].isnull().sum(dim="time") / ds.time.size
        #ds[var] = ds[var].where(var_nan < threshold)
        ds['mask'] = var_nan < threshold
    return ds


def rewrite_coords(ds, coords="all"):
    if ds.cf["grid_mapping"].grid_mapping_name == "rotated_latitude_longitude":
        ds = ds.cx.rewrite_coords(coords=coords)
    return ds


#def rewrite_coords(ds, coords="all"):
#    if ds.cf["grid_mapping"].grid_mapping_name == "rotated_latitude_longitude":
#        ds = ds.cx.rewrite_coords(coords=coords)
#    return ds


def height_temperature_correction(model_elev, obs_elev):
    """
    Height correction for temperature
    """
    lapse_rate = 0.0065  # °C per meter
    # Apply correction (adjust model temp to obs elevation)
    return lapse_rate * (obs_elev - model_elev)


def seasonal_mean(da):
    """Optimized function to calculate seasonal averages from time series of monthly means

    based on: https://xarray.pydata.org/en/stable/examples/monthly-means.html
    """
    # Get number od days for each month
    month_length = da.time.dt.days_in_month
    # Calculate the weights by grouping by 'time.season'.
    weights = (
        month_length.groupby("time.season") / month_length.groupby("time.season").sum()
    )

    # Test that the sum of the weights for each season is 1.0
    # np.testing.assert_allclose(weights.groupby("time.season").sum().values, np.ones(4))

    # Calculate the weighted average
    return (
        (da * weights).groupby("time.season").sum(dim="time", skipna=True, min_count=1)
    )


def regional_mean(ds, regions=None, weights=None, aggr=None):
    """
    Compute the regional mean of a dataset over specified regions.

    Parameters:
    ds (xarray.Dataset): The dataset to compute the regional mean for.
    regions (regionmask.Regions): The regions to compute the mean over.

    Returns:
    xarray.Dataset: The regional mean values.
    """
    mask = 1.0
    if "lon" in ds.coords:
        x = "lon"
        y = "lat"
    elif "longitude" in ds.coords:
        x = "longitude"
        y = "latitude"
    if weights is None:
        weights = xr.ones_like(ds[x])
    if regions:
        mask = regions.mask_3D(ds[x], ds[y], drop=False)
    if aggr == "mean":
        result = ds.cf.weighted(mask * weights).mean(dim=("X", "Y"), skipna=True)
    elif aggr == "P95":
        ds = np.abs(ds)
        ds = ds.where(mask)
        result = ds.cf.quantile(0.95, dim=["X", "Y"], skipna=True)

    return result


def regional_means(dsets, regions=None, aggr=None, join = "outer"):
    """
    Compute the regional means for multiple datasets over specified regions.

    Parameters:
    dsets (dict): A dictionary of datasets to compute the regional means for.
    regions (regionmask.Regions): The regions to compute the means over.

    Returns:
    xarray.Dataset: The concatenated regional mean values for all datasets.
    """
    concat_dim = xr.DataArray(list(dsets.keys()), dims="iid", name="iid")
    return xr.concat(
        [regional_mean(ds, regions, None, aggr) for ds in dsets.values()],
        dim=concat_dim,
        coords="minimal",
        compat="override",
        join=join, # Included because some models have different time calendar.
    )

def standardize_unit(ds, variable):
    if variable == "tas":
        ds = convert_celsius_to_kelvin(ds, variable)
    elif variable == "pr":
        ds = convert_precipitation_to_mm(ds, variable)
    return ds


def convert_celsius_to_kelvin(ds, variable, threshold=200):
    """
    Converts all temperature variables in an xarray Dataset from degrees Celsius to Kelvin
    based on the 'units' attribute, value magnitude, or 'standard_name' attribute.

    Parameters:
        ds (xarray.Dataset): The input dataset.
        threshold (float): A heuristic threshold (default=200) to assume temperatures
                           below this value might be in Celsius.

    Returns:
        xarray.Dataset: A new dataset with converted temperature values.
    """
    ds = ds.copy()  # Avoid modifying the original dataset

    for var in ds.data_vars:
        if var == variable:
            units = ds[var].attrs.get("units", "").lower()
            standard_name = ds[var].attrs.get("standard_name", "").lower()

            # Check if units explicitly indicate Celsius
            if units in ["c", "°c", "celsius", "degc"]:
                ds[var] = ds[var] + 273.15
                ds[var].attrs["units"] = "K"
                print("Convert celsius to kelvin")

            # If no unit attribute exists, check standard_name for temperature-related terms
            elif standard_name in [
                "air_temperature",
                "sea_surface_temperature",
                "surface_temperature",
            ]:
                if ds[var].max().compute() < threshold:  # Likely in °C
                    ds[var] = ds[var] + 273.15
                    ds[var].attrs["units"] = "K"
                    print("Convert celsius to kelvin")

    return ds


def convert_precipitation_to_mm(ds, variable):
    """
    Converts all precipitation variables in an xarray Dataset to millimeters (mm)
    based on the 'units' attribute or 'standard_name' attribute.

    Parameters:
        ds (xarray.Dataset): The input dataset.

    Returns:
        xarray.Dataset: A new dataset with converted precipitation values.
    """
    ds = ds.copy()  # Avoid modifying the original dataset

    for var in ds.data_vars:
        if var == variable:
            units = ds[var].attrs.get("units", "").lower()
            # standard_name = ds[var].attrs.get("standard_name", "").lower()

            # Check if units explicitly indicate meters (m) or kilograms per meter per second squared (kg/m/s²)
            if units in ["m", "meters"]:
                ds[var] = ds[var] * 1000  # Convert from meters to millimeters
                ds[var].attrs["units"] = "mm"
                print("Convert precipitation from meters to millimeters (mm).")

            elif units in ["kg m-2 s-1", "kg/m/s2"]:
                # Precipitation rate in kg/m/s² can be converted to mm/s by multiplying by 1000
                ds[var] = ds[var] * 86400  # Convert kg/m/s² to mm/day
                ds[var].attrs["units"] = "mm"
                print("Convert precipitation from kg/m/s² to mm/day.")

    return ds


def check_equal_period(ds, period):
    years_in_ds = np.unique(ds.time.dt.year.values)
    expected_years = np.arange(int(period.start), int(period.stop) + 1)
    return np.all(np.isin(expected_years, years_in_ds))


def fix_360_longitudes(dataset: xr.Dataset, lonname: str = "lon", reindex = False) -> xr.Dataset:
    """
    Fix longitude values.

    Function to transform datasets where longitudes are in (0, 360) to (-180, 180).

    Parameters
    ----------
    dataset (xarray.Dataset): data stored by dimensions
    lonname (str): name of the longitude dimension

    Returns
    -------
    dataset (xarray.Dataset): data with the new longitudes
    """
    lon = dataset[lonname]
    if lon.max().values > 180 and lon.min().values >= 0:
        dataset[lonname] = dataset[lonname].where(lon <= 180, other=lon - 360)
        if reindex:
            #dataset = dataset.reindex(**{lonname: sorted(dataset[lonname])})
            lon_1d = np.ravel(dataset[lonname].values)  # aplana cualquier dimensión extra
            lon_sorted = np.sort(lon_1d)
            dataset = dataset.reindex({lonname: lon_sorted})
    return dataset


def traverseDir(root):
    for dirpath, dirnames, filenames in os.walk(root):
        for file in filenames:
            if file.endswith(".nc"):
                yield os.path.join(dirpath, file)


# def select_period(ds: xr.DataArray) -> xr.DataArray:
#    """
#    Add a new dimension 'period' based on the time coordinate.
#
#    Parameters:
#    - data: xarray DataArray with a 'time' dimension
#    - period: dictionary mapping periods
#
#    Returns:
#    - DataArray with a new 'period' dimension added
#    """
#
#    # Create a list of seasons based on the 'time' coordinate
#    period_dim = {}
#    for period in periods.items():
#        mask = ds["time"].dt.month.isin(months)
#        season_dim[season] = ds.where(mask, np.nan)
#
#    season_da = xr.concat(
#        list(season_dim.values()),
#        dim="season",
#        coords="minimal",
#        compat="override",
#    )
#
#    season_da.coords["season"] = ["winter", "spring", "summer", "fall"]
#
#    return season_da


def select_season(ds: xr.DataArray) -> xr.DataArray:
    """
    Add a new dimension 'season' based on the month of the time coordinate.

    Parameters:
    - data: xarray DataArray with a 'time' dimension
    - season_months: dictionary mapping season names to lists of months (1-12)

    Returns:
    - DataArray with a new 'season' dimension added
    """

    season_months = {
        "winter": [12, 1, 2],
        "spring": [3, 4, 5],
        "summer": [6, 7, 8],
        "fall": [9, 10, 11],
    }

    # Create a list of seasons based on the 'time' coordinate
    season_dim = {}
    for season, months in season_months.items():
        mask = ds["time"].dt.month.isin(months)
        season_dim[season] = ds.where(mask, np.nan)

    season_da = xr.concat(
        list(season_dim.values()),
        dim="season",
        coords="minimal",
        compat="override",
    )

    season_da.coords["season"] = ["winter", "spring", "summer", "fall"]

    return season_da


class TaylorDiagram(object):
    """Taylor diagram.

    Plot model standard deviation and correlation to reference (data)
    sample in a single-quadrant polar plot, with r=stddev and
    theta=arccos(correlation).

    __version__ = "Time-stamp: <2012-02-21 15:52:15 ycopin>"
    __author__ = "Yannick Copin <yannick.copin@...547...>"
    Taylor diagram (Taylor, 2001) implementation.
    Source: http://www-pcmdi.llnl.gov/about/staff/Taylor/CV/Taylor_diagram_primer.htm

    """

    def __init__(
        self,
        refstd,
        fig=None,
        rect=111,
        label="_",
        srange=(0, 2.5),
        rlocs=np.concatenate(
            [[0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9], [0.95, 0.99]]
        ),
    ):
        """Set up Taylor diagram axes, i.e. single quadrant polar
        plot, using `mpl_toolkits.axisartist.floating_axes`.

        Parameters:

        * refstd: reference standard deviation to be compared to
        * fig: input Figure or None
        * rect: subplot definition
        * label: reference label
        * srange: stddev axis extension, in units of *refstd*
        * rlocs: correlation values
        """

        from matplotlib.projections import PolarAxes
        import mpl_toolkits.axisartist.floating_axes as FA
        import mpl_toolkits.axisartist.grid_finder as GF

        self.refstd = refstd  # Reference standard deviation
        self.rlocs = rlocs

        tr = PolarAxes.PolarTransform()

        # Correlation labels
        tlocs = np.arccos(rlocs)  # Conversion to polar angles
        gl1 = GF.FixedLocator(tlocs)  # Positions
        tf1 = GF.DictFormatter(dict(zip(tlocs, map(str, rlocs))))

        # Standard deviation axis extent (in units of reference stddev)
        self.smin = srange[0] * self.refstd
        self.smax = srange[1] * self.refstd

        ghelper = FA.GridHelperCurveLinear(
            tr,
            extremes=(0, np.pi / 2, self.smin, self.smax),  # 1st quadrant
            grid_locator1=gl1,
            tick_formatter1=tf1,
        )

        if fig is None:
            fig = plt.figure()  # noqa

        ax = FA.FloatingSubplot(fig, rect, grid_helper=ghelper)
        fig.add_subplot(ax)

        # Adjust axes
        ax.axis["top"].set_axis_direction("bottom")  # "Angle axis"
        ax.axis["top"].toggle(ticklabels=True, label=True)
        ax.axis["top"].major_ticklabels.set_axis_direction("top")
        ax.axis["top"].label.set_axis_direction("top")
        ax.axis["top"].label.set_text("Temporal Correlation")

        ax.axis["left"].set_axis_direction("bottom")  # "X axis"
        ax.axis["left"].label.set_text("Normalized Standard Deviation")

        ax.axis["right"].set_axis_direction("top")  # "Y axis"
        ax.axis["right"].toggle(ticklabels=True)
        ax.axis["right"].major_ticklabels.set_axis_direction("left")

        ax.axis["bottom"].set_visible(False)  # Useless

        self._ax = ax  # Graphical axes
        self.ax = ax.get_aux_axes(tr)  # Polar coordinates

        # Add reference point and stddev contour
        plot_reference = False
        if plot_reference is True:
            (lx,) = self.ax.plot([0], self.refstd, "k*", ls="", ms=10, label=label)
            # Collect sample points for latter use (e.g. legend)
            self.samplePoints = [lx]

        else:
            self.samplePoints = []

        t = np.linspace(0, np.pi / 2)
        r = np.zeros_like(t) + self.refstd
        self.ax.plot(t, r, "k--", label="_")

        for v in [0.5, 1, 1.5, 2]:
            t = np.linspace(0, np.pi / 2)
            r = np.zeros_like(t) + v
            self.ax.plot(t, r, "k--", linewidth=0.5)

    def add_sample(self, stddev, corrcoef, *args, **kwargs):
        """Add sample (*stddev*,*corrcoeff*) to the Taylor
        diagram. *args* and *kwargs* are directly propagated to the
        `Figure.plot` command."""

        (la,) = self.ax.plot(
            np.arccos(corrcoef), stddev, *args, **kwargs
        )  # (theta,radius)
        # l, = self.ax.scatter(np.arccos(corrcoef), stddev,
        #                  *args, **kwargs) # (theta,radius)

        self.samplePoints.append(la)

        return la

    def add_grid(self, *args, **kwargs):
        """Add a grid."""

        self.ax.grid(*args, **kwargs)

    def add_correlation_lines(self, **kwargs):
        """Draw radial lines indicating correlation values."""
        rlocs = [0.2, 0.4, 0.6, 0.8, 0.9]
        for r in rlocs:
            theta = np.arccos(r)
            self.ax.plot(
                [theta, theta],
                [self.smin, self.smax],
                color="gray",
                linestyle="--",
                linewidth=0.4,
                **kwargs,
            )

    def add_contours(self, levels=5, **kwargs):
        """Add constant centered RMS difference contours, defined by
        *levels*."""

        rs, ts = np.meshgrid(
            np.linspace(self.smin, self.smax), np.linspace(0, np.pi / 2)
        )
        # Compute centered RMS difference
        rms = np.sqrt(self.refstd**2 + rs**2 - 2 * self.refstd * rs * np.cos(ts))

        contours = self.ax.contour(ts, rs, rms, levels, **kwargs)

        return contours

def check_time(ds, dim='time', tol=None):
    """
    Checks if an xarray DataArray has monotonic and continuous time.
    Works for cftime or numpy datetime64.

    Parameters:
    - ds: xarray.DataArray
    - dim: name of the time dimension (default 'time')
    - tol: tolerance in seconds for fixed-frequency series (optional)

    Returns:
    - dict with keys 'monotonic', 'continuous', and 'inferred_frequency'
    """
    times = ds[dim].values

    # Monotonically increasing
    monotonic = np.all(times[1:] > times[:-1])

    continuous = False
    inferred_freq = None

    # Try to infer frequency and check continuity
    try:
        # If times are cftime objects, convert to pandas Timestamps where possible
        if isinstance(times[0], cftime.datetime):
            # Convert to datetime using the year, month, day, etc.
            times_for_pandas = pd.to_datetime(
                [pd.Timestamp(t.year, t.month, t.day,
                              t.hour, t.minute, t.second) for t in times]
            )
        else:
            times_for_pandas = pd.to_datetime(times)

        ts = pd.Series(np.arange(len(times_for_pandas)), index=times_for_pandas)
        inferred_freq = pd.infer_freq(ts.index)
    except Exception:
        # If frequency cannot be inferred, check continuity with constant timedelta
        diffs = np.diff([t.toordinal() if isinstance(t, cftime.datetime) 
                         else t.astype('O') for t in times])
        if tol is None:
            tol = np.timedelta64(1, 's')
        continuous = np.all(np.abs(diffs - diffs[0]) <= tol)
    else:
        # If frequency is known, check continuity using pandas date_range
        expected_range = pd.date_range(start=times_for_pandas[0], 
                                       end=times_for_pandas[-1], freq=inferred_freq)
        continuous = len(expected_range) == len(times_for_pandas)

    return {'monotonic': monotonic,
            'continuous': continuous,
            'inferred_frequency': inferred_freq}

def plot_regional_biases(**kwargs):

    regs = kwargs["regs"]
    nregs = kwargs["nregs"]
    seasons = kwargs["seasons"]
    variable = kwargs["variable"]
    index = kwargs["index"]
    eur_colors = kwargs["eur_colors"]
    list_model_version = kwargs["list_model_version"]
    df_CMIP6_fp = kwargs["df_CMIP6_fp"]
    df_CMIP6_sp = kwargs["df_CMIP6_sp"]
    df_CMIP5_fp = kwargs["df_CMIP5_fp"]
    df_CMIP5_sp = kwargs["df_CMIP5_sp"]
    df_obs_fp = kwargs["df_obs_fp"]
    df_obs_sp = kwargs["df_obs_sp"]
    df_CMIP6_fp_fair = kwargs["df_CMIP6_fp_fair"]
    df_CMIP6_sp_fair = kwargs["df_CMIP6_sp_fair"]
    df_CMIP5_fp_fair = kwargs["df_CMIP5_fp_fair"]
    df_CMIP5_sp_fair = kwargs["df_CMIP5_sp_fair"]
    save_figure_path = kwargs["save_figure_path"]
    reference_regions = kwargs["reference_regions"]
    
    print(regs)
    default_color = "#fb6a4a"
    
    fig, axes = plt.subplots(2, 2, figsize=(12, 8), sharex=True, sharey=True)
    axes = axes.flatten()
    
    handles = []
    labels = []
    
    for i, region in enumerate(regs):
        ax = axes[i]
    
        df_CMIP6_region_fp = df_CMIP6_fp[df_CMIP6_fp["abbrevs"] == region]
        df_CMIP5_region_fp = df_CMIP5_fp[df_CMIP5_fp["abbrevs"] == region]
        df_obs_region_fp = df_obs_fp[df_obs_fp["abbrevs"] == region]
    
        df_CMIP6_region_sp = df_CMIP6_sp[df_CMIP6_sp["abbrevs"] == region]
        df_CMIP5_region_sp = df_CMIP5_sp[df_CMIP5_sp["abbrevs"] == region]
        df_obs_region_sp = df_obs_sp[df_obs_sp["abbrevs"] == region]
    
        df_CMIP6_region_fp["season_num"] = df_CMIP6_region_fp["season"].apply(
            lambda x: seasons.index(x)
        )
        df_CMIP6_region_sp["season_num"] = df_CMIP6_region_sp["season"].apply(
            lambda x: seasons.index(x)
        )
    
        df_CMIP5_region_fp["season_num"] = df_CMIP5_region_fp["season"].apply(
            lambda x: seasons.index(x)
        )
        df_CMIP5_region_sp["season_num"] = df_CMIP5_region_sp["season"].apply(
            lambda x: seasons.index(x)
        )
        df_obs_region_fp["season_num"] = df_obs_region_fp["season"].apply(
            lambda x: seasons.index(x)
        )
        df_obs_region_sp["season_num"] = df_obs_region_sp["season"].apply(
            lambda x: seasons.index(x)
        )
    
        df_CMIP5_region_fp["season_shifted"] = (
            df_CMIP5_region_fp["season_num"]
            - 0.3
            + np.random.uniform(-0.045, 0.05, size=len(df_CMIP5_region_fp["season_num"]))
        )
        df_CMIP6_region_fp["season_shifted"] = (
            df_CMIP6_region_fp["season_num"]
            - 0.1
            + np.random.uniform(-0.045, 0.045, size=len(df_CMIP6_region_fp["season_num"]))
        )
        df_CMIP6_region_sp["season_shifted"] = (
            df_CMIP6_region_sp["season_num"]
            + 0.1
            + np.random.uniform(-0.045, 0.045, size=len(df_CMIP6_region_sp["season_num"]))
        )
        df_obs_region_fp["season_shifted"] = df_obs_region_fp["season_num"] + 0.3
        df_obs_region_sp["season_shifted"] = df_obs_region_sp["season_num"] + 0.4
    
        
        for idx, row in df_CMIP6_region_fp.iterrows():
            dset_id = row["dset_id"]
            dset_id_in_table = dset_id in list_model_version
            color = (
                eur_colors[list_model_version == dset_id].color.values[0]
                if dset_id_in_table
                else default_color
            )
            parent = (
                eur_colors[list_model_version == dset_id].apply(
                    lambda row: f"{row.parent}_{row.parent_version}", axis=1).values[0]
                if dset_id_in_table
                else None
            )
    
            scatter = ax.scatter(
                row["season_shifted"],
                row[variable],
                color=color,
                edgecolors='lightgray',
                linewidths=0.1,
                facecolor=color,
                marker="o",
                s=55,
            )
    
            if dset_id not in labels:
                handles.append(scatter)
                labels.append(dset_id)
    
            if parent is not None:
                row_cmip5 = df_CMIP5_region_fp[df_CMIP5_region_fp["dset_id"] == parent]
                if not row_cmip5.empty:
                    row_cmip5 = row_cmip5[row_cmip5["season"] == row.season].iloc[0]
                    ax.plot(
                        [row_cmip5["season_shifted"], row["season_shifted"]],
                        [row_cmip5[variable], row[variable]],
                        color=color,
                        linestyle="-",
                        zorder=0,
                    )
    
        for idx, row in df_CMIP6_region_sp.iterrows():
            dset_id = row["dset_id"]
            dset_id_in_table = dset_id in list_model_version
            color = (
                eur_colors[list_model_version == dset_id].color.values[0]
                if dset_id_in_table
                else default_color
            )
            parent = (
                eur_colors[list_model_version == dset_id].apply(
                    lambda row: f"{row.parent}_{row.parent_version}", axis=1).values[0]
                if dset_id_in_table
                else None
            )
    
            scatter = ax.scatter(
                row["season_shifted"],
                row[variable],
                color=color,
                edgecolors='lightgray',
                linewidths=0.1,
                facecolor=color,
                marker="o",
                s=55,
            )
    
            if dset_id not in labels:
                handles.append(scatter)
                labels.append(dset_id)
    
        for idx, row in df_CMIP5_region_fp.iterrows():
            dset_id = row["dset_id"]
            dset_id_in_table = dset_id in list_model_version
            color = (
                eur_colors[list_model_version == dset_id].color.values[0]
                if dset_id_in_table
                else default_color
            )
    
            scatter = ax.scatter(
                row["season_shifted"],
                row[variable],
                color=color,
                edgecolors=color,
                facecolor="none",
                marker="o",
                s=55,
            )
    
            if dset_id not in labels:
                handles.append(scatter)
                labels.append(dset_id)
    
        for idx, row in df_obs_region_fp.iterrows():
            dset_id = row["dset_id"]
            if "era5" in dset_id:
                marker = "^"
            elif dset_id in ['cerra', 'cerra-land']:
                marker = "s"
            elif "rocio-ibeb" in dset_id:
                marker = 'X' if region == 'IP' else ''
            scatter = ax.scatter(
                row["season_shifted"],
                row[variable],
                color='dimgray',
                edgecolors='dimgray',
                facecolor="none",
                marker=marker,
                s=55,
            )
    
            if dset_id not in labels:
                handles.append(scatter)
                labels.append(dset_id)
    
        for idx, row in df_obs_region_sp.iterrows():
            dset_id = row["dset_id"]
            if "era5" in dset_id:
                marker = "^"
            elif dset_id in ['cerra', 'cerra-land']:
                marker = "s"
            elif "rocio-ibeb" in dset_id:
                marker = 'X' if region == 'IP' else ''
            scatter = ax.scatter(
                row["season_shifted"],
                row[variable],
                color='dimgray',
                edgecolors='dimgray',
                facecolor="none",
                marker=marker,
                s=55,
            )
    
            if dset_id not in labels:
                handles.append(scatter)
                labels.append(dset_id)
    
        axes[0].set_ylabel(var_dic[index]["name"], fontsize = 12)
        axes[2].set_ylabel(var_dic[index]["name"], fontsize = 12)
        # Add region label in the top-left corner of each subplot
        ax.text(
            0.05,
            0.95,
            region,
            transform=ax.transAxes,
            fontsize=12,
            verticalalignment="top",
            horizontalalignment="left",
            color="black",
            weight="bold",
        )
    
        ax.set_xticks([0, 1, 2, 3])  # Adjust tick positions according to the shift
        ax.set_xticklabels(seasons, fontsize = 12)  # Set the names of the seasons as labels
    
        ax.grid(True, axis = 'y')
        ax.axhline(0, color="k", linestyle="--")
        for v in [-0.5, 0.5, 1.5, 2.5]:
            ax.axvline(v, color="k", linestyle="--", linewidth = 0.5)
        for v in [0, 1, 2, 3]:
            for vv in [-0.3, -0.1, 0.1, 0.3, 0.4]:
                if vv in [0.1, 0.4]:
                    linestyle = ':'
                else:
                    linestyle = "-"
                #ax.axvline(v + vv, color='grey', linestyle=linestyle, linewidth = 0.5, alpha = 0.5)
        
        ax.tick_params(axis='x', which='both', length=0)
        
        if index in ["pr", "pr95"]:
            ax.fill_between([-0.5, 3.5], 0, 25, color="#cceeff", alpha=0.35, zorder=0)
    
        # Calculate and display the absolute median bias for each season for both CMIP5 and CMIP6
        for j, season in enumerate(seasons):
            def select_by_region_season(df, region, season):
                return df[variable].loc[
                    (df["abbrevs"] == region) &
                    (df["season"] == season)
                ]
            cmip6_median_fp = np.nanmedian(abs(select_by_region_season(df_CMIP6_fp_fair, region, season)))
            cmip5_median_fp = np.nanmedian(abs(select_by_region_season(df_CMIP5_fp_fair, region, season)))
            cmip6_median_sp = np.nanmedian(abs(select_by_region_season(df_CMIP6_sp_fair, region, season)))
            cmip5_median_sp = np.nanmedian(abs(select_by_region_season(df_CMIP5_sp_fair, region, season)))
            
            cmip6_median_fp = np.nanmean(abs(select_by_region_season(df_CMIP6_fp_fair, region, season)))
            cmip5_median_fp = np.nanmean(abs(select_by_region_season(df_CMIP5_fp_fair, region, season)))
            cmip6_median_sp = np.nanmean(abs(select_by_region_season(df_CMIP6_sp_fair, region, season)))
            cmip5_median_sp = np.nanmean(abs(select_by_region_season(df_CMIP5_sp_fair, region, season)))

            if index in ["pr", "pr95"]:
                text = f"{cmip5_median_fp:.0f}  {cmip6_median_fp:.0f}  {cmip6_median_sp:.0f}"
            else:
                text = f"{cmip5_median_fp:.1f}  {cmip6_median_fp:.1f}  {cmip6_median_sp:.1f}"

            texts = [cmip5_median_fp, cmip6_median_fp, cmip6_median_sp]
            positions = [-0.3, -0.1, 0.1]
            
            for text, position in zip(texts, positions):

                formatted_text = f"{text:.0f}" if index in ["pr", "pr95"] else f"{text:.1f}"
                
                # Add the absolute median bias text below the season labels
                #ax.text(
                #    j + position,
                #    0.008,  # x in data coords, y as fraction of axes height (just above bottom)
                #    formatted_text,
                #    fontsize=9,
                #    verticalalignment="bottom",
                #    horizontalalignment="center",
                #    color="black",
                #    transform=ax.get_xaxis_transform(),  # y in axes coords, x in data coords
                #)
    
    fig.legend(
        handles,
        labels,
        loc="upper center",
        bbox_to_anchor=(0.5, -0.05),
        ncol=5,
        fontsize=10,
    )

    if index == 'tas':
        plt.ylim(-4.5, 3.5)
    if index == 'tas95':
        plt.ylim(-0.5, 8.5)  
    if index == 'pr':
        plt.ylim(-50, 350)
        ax.set_yscale('symlog', linthresh=100)
        y_ticks = [-50, -25, 0, 25, 50, 100, 350]
        ax.set_yticks(y_ticks)
        ax.set_yticklabels([str(v) for v in y_ticks])
    if index == 'pr95':
        plt.ylim(-10, 1000)
        ax.set_yscale('symlog', linthresh=100)
        y_ticks = [-10, 0, 25, 50, 100, 300, 1000]
        ax.set_yticks(y_ticks)
        ax.set_yticklabels([str(v) for v in y_ticks])
    
    plt.tight_layout()
    plt.show()
    fig.savefig(
        f"{save_figure_path}/{reference_regions}_{nregs}_bias_{index}_both_periods.png",
        bbox_inches="tight",
        transparent=True,
    )
    fig.savefig(
        f"{save_figure_path}/{reference_regions}_{nregs}_bias_{index}_both_periods.pdf",
        bbox_inches="tight",
        transparent=True,
    )
    return fig, axes

def fix_time(dataset, original_temporal_resolution = None):
    """
    Adjust time-related attributes and values in the input dataset to a standardized format.

    Renames 'time_counter' to 'time' if present, strips any remaining time dimensions
    from spatial coordinates ('lat', 'lon') so they remain intact during resampling,
    and standardizes non-standard calendars.

    Parameters
    ----------
    dataset : xr.Dataset
        The input xr Dataset containing time-related data.
    original_temporal_resolution : Union[str, None], optional
        Original temporal resolution of the data, by default None.

    Returns
    -------
    xr.Dataset
        A modified Dataset with time attributes adjusted to a standardized format.
    """
    if "time_counter" in dataset.dims:
        dataset = dataset.rename({"time_counter": "time"})

    for coord_name in ["lat", "lon"]:
        if coord_name in dataset.variables and "time" in dataset[coord_name].dims:
            dataset[coord_name] = dataset[coord_name].isel(time=0, drop=True)

    dataset_frequency, coerced = infer_dataset_frequency(
        dataset, original_temporal_resolution
    )
    if dataset_frequency == "MS" or dataset_frequency == "YS":
        print(
            "The data is in monthly resolution, "
            "so there's no need to adjust the calendar, instead, "
            "we will apply a resampling process to standarize the time values"
        )
        dataset = dataset.resample(time=dataset_frequency).mean()
        if (
            isinstance(dataset.time.values[0], cftime._cftime.DatetimeNoLeap)
            or isinstance(dataset.time.values[0], cftime._cftime.Datetime360Day)
            or isinstance(dataset.time.values[0], cftime.DatetimeJulian)
        ):
            datetime_object = [
                datetime(year=d.year, month=d.month, day=d.day)
                for d in dataset.time.values
            ]
            dataset["time"] = datetime_object
        return dataset
    else:
        dataset = fix_non_standard_calendar(dataset, coerced, dataset_frequency)
        return dataset


def fix_non_standard_calendar(dataset, coerced, dataset_frequency):
    """
    Fix non-standard calendars.

    Function to change time with different calendar, if the frequency of the data is
    monthly just change the datatype,  if the frequency is daily calendars
    e.g UK models with leap year are solved

    Parameters
    ----------
    dataset (xr.Dataset): data stored by dimensions

    Returns
    -------
    dataset (xr.Dataset): dataset with the correct calendar
    """
    print(f"Fixing calendar for {dataset}")
    dataset = dataset.assign_coords(time=coerced)
    if coerced[-1].month == 12 and coerced[-1].day == 30:
        real_time = pd.date_range(
            start=coerced[0],
            end=coerced[-1] + datetime.timedelta(days=1),
            freq=dataset_frequency,
        )
    else:
        real_time = pd.date_range(
            start=coerced[0].replace(day=1), end=coerced[-1], freq=dataset_frequency
        )
    # Removing 29 (no leap years) and 30 feb
    dataset = dataset.where(~dataset.time.isnull(), drop=True)
    # Filling missing dates (31 of every month)
    dataset = dataset.reindex({"time": real_time}, method="ffill")
    return dataset


def infer_dataset_frequency(dataset, original_temporal_resolution = None):
    """
    Infer dataset frequency (daily, monthly, ...).

    Function to infer the time frequency of the dataset and return the new time
    object in daily or hourly format

    Parameters
    ----------
    dataset (xr.Dataset): data stored by dimensions
    original_temporal_resolution (str): original temporal resolution of the data

    Returns
    -------
    dataset_frequency (str): frequency of the dataset
    coerced (pd.Datetime): dates stored in pandas object
    """
    try:
        dataset_frequency = infer_freq(dataset, original_temporal_resolution)
        if dataset_frequency == "D":
            string_dates = [str(d)[:10] for d in dataset.time.values]
        elif (
            dataset_frequency == "h"
            or dataset_frequency == "6h"
            or dataset_frequency == "3h"
        ):
            string_dates = [str(d) for d in dataset.time.values]
        elif dataset_frequency == "MS":
            string_dates = [str(d)[:10] for d in dataset.time.values]
        elif dataset_frequency is None or dataset_frequency == "30D":
            string_dates = [str(d)[:10] for d in dataset.time.values]
            dataset_frequency = "MS"
        elif "AS" in dataset_frequency or "YS" in dataset_frequency:
            string_dates = [str(d)[:10] for d in dataset.time.values]
            dataset_frequency = "YS"
    except InferFrequencyError:
        raise InferFrequencyError(
            f"Cannot infer the frequency of the dataset: {dataset}"
        )
    coerced = pd.to_datetime(string_dates, errors="coerce")
    return dataset_frequency, coerced

translate_frequency = {"monthly": "MS", "daily": "D", "hourly": "h", "annual": "YS"}


def infer_freq(ds, original_temporal_resolution = None,):
    """
    Infer the frequency of time values in the given xarray Dataset or DataArray.

    Parameters
    ----------
    ds : Union[xr.Dataset, xr.DataArray]
        The dataset or data array containing time values.
    original_temporal_resolution : Union[str, None], default None
        Original temporal resolution of the data.

    Returns
    -------
    str
        The inferred frequency of time values. If only one time value is present,
        it returns 'MS' (Month Start); otherwise, it infers the frequency using
        xarray's infer_freq function and returns the result as a string.
    """
    if original_temporal_resolution:
        return translate_frequency[original_temporal_resolution]

    # Safely obtain the time coordinate/values
    if isinstance(ds, xr.DataArray):
        time_var = ds
    elif "time" in ds.coords:
        time_var = ds.time
    else:
        return None

    time_len = len(time_var) if time_var is not None else 0
    if time_len == 0:
        return None
    elif time_len == 1:
        return "MS"
    elif time_len == 2:
        # Pandas physically cannot infer frequency with less than 3 dates
        return None
    else:
        try:
            dataset_frequency = xr.infer_freq(time_var)
        except Exception:
            dataset_frequency = None
        return dataset_frequency

def ensure_uniform_cftime(ds):
    """Ensure the dates have to be uniform across datasets."""
    time_vals = ds.time.values
    types = {type(t) for t in time_vals}

    if len(types) > 1:
        # We use the first element to reconstruct all de data
        base_type = type(time_vals[0])
        uniform_time = [
            base_type(t.year, t.month, t.day, t.hour, t.minute, t.second)
            for t in time_vals
        ]
        ds["time"] = ("time", uniform_time)

    return ds

def compute_tcoiav(model_ds, reference_ds):
    """
    Compute the Temporal Correlation of Interannual Variability (TCOIAV) between model and reference data.

    The Temporal Correlation of Interannual Variability (TCOIAV) measures the correlation between the
    interannual variability of spatially averaged annual or seasonal mean values of the model and reference
    datasets for a selected subregion. It quantifies how well the model captures the year-to-year variations
    observed in the reference data.

    A higher positive TCOIAV value indicates that the model accurately captures the interannual variability
    observed in the reference data, while a lower or negative TCOIAV value indicates that the model's
    interannual variability deviates significantly from that of the reference data.

    Parameters:
    model_ds (xarray.DataArray): The model data with spatial dimensions.
    reference_ds (xarray.DataArray): The reference data with spatial dimensions.

    Returns:
    float: The TCOIAV value.
    """
    # Compute the annual or seasonal mean values
    try:
        model_mean = model_ds.groupby("time.year").mean("time")
        reference_mean = reference_ds.groupby("time.year").mean("time")
    except (TypeError, AttributeError, ValueError):
        # Homogeneiza los tipos de tiempo si hay mezcla de cftime
        model_ds = ensure_uniform_cftime(model_ds)
        reference_ds = ensure_uniform_cftime(reference_ds)

        model_mean = model_ds.groupby("time.year").mean("time")
        reference_mean = reference_ds.groupby("time.year").mean("time")

    if "lon" in reference_mean.coords:
        # Spatially average these mean values over the subregion
        model_mean = model_mean.mean(dim=["lat", "lon"])
        reference_mean = reference_mean.mean(dim=["lat", "lon"])

    # Compute the temporal correlation of interannual variability
    tcoiav = xr.corr(model_mean, reference_mean, dim="year")

    return tcoiav


# RIAV: ratio (model over reference) of temporal standard
# deviations of interannual time series of spatially aver-
# aged annual or seasonal mean values of a selected sub-
# region.


def compute_riav(model_ds, reference_ds):
    """
    Compute the Ratio of Interannual Variability (RIAV) between model and reference data.

    The Ratio of Interannual Variability (RIAV) is the ratio of the temporal standard deviations
    of interannual time series of spatially averaged annual or seasonal mean values between the model
    and reference datasets for a selected subregion. It quantifies the relative temporal variability
    in the model data compared to the reference data.

    An RIAV value greater than 1 indicates that the model data has higher temporal variability
    than the reference data, while an RIAV value less than 1 indicates lower temporal variability
    in the model data compared to the reference data.

    Parameters:
    model_ds (xarray.DataArray): The model data with spatial dimensions.
    reference_ds (xarray.DataArray): The reference data with spatial dimensions.

    Returns:
    float: The RIAV value.
    """
    # Compute the annual or seasonal mean values
    try:
        model_mean = model_ds.groupby("time.year").mean("time")
        reference_mean = reference_ds.groupby("time.year").mean("time")
    except (TypeError, AttributeError, ValueError):
        # Homogeneiza los tipos de tiempo si hay mezcla de cftime
        model_ds = ensure_uniform_cftime(model_ds)
        reference_ds = ensure_uniform_cftime(reference_ds)

        model_mean = model_ds.groupby("time.year").mean("time")
        reference_mean = reference_ds.groupby("time.year").mean("time")

    if "lon" in reference_mean.coords:
        # Spatially average these mean values over the subregion
        model_mean = model_mean.mean(dim=["lat", "lon"])
        reference_mean = reference_mean.mean(dim=["lat", "lon"])

    # Compute the temporal standard deviations of the interannual time series
    model_std = model_mean.std(dim="year")
    reference_std = reference_mean.std(dim="year")

    # Compute the ratio of these standard deviations (RIAV)
    riav = model_std / reference_std

    return riav

def compute_roya(model_ds, reference_ds):
    """
    Compute the Ratio of Yearly Amplitude (ROYA) between a model and reference dataset.

    Parameters:
    -----------
    model_ds : xarray.Dataset
        Dataset containing model data with a 'time' dimension.
    reference_ds : xarray.Dataset
        Dataset containing reference data with a 'time' dimension.

    Returns:
    --------
    roya : xarray.DataArray
        Ratio of yearly amplitude (model/reference)
    """
    if "lon" in reference_ds.coords:
        # Spatially average these mean values over the subregion
        model_mean = model_mean.mean(dim=["lat", "lon"])
        reference_mean = reference_mean.mean(dim=["lat", "lon"])

    model_ds = ensure_uniform_cftime(model_ds)
    reference_ds = ensure_uniform_cftime(reference_ds)

    M_month = model_ds.groupby("time.month").mean("time")
    R_month = reference_ds.groupby("time.month").mean("time")

    # Group by year and calculate yearly amplitude
    model_amp = M_month.max(dim = 'month')- \
                M_month.min(dim = 'month')
    
    ref_amp = R_month.max(dim = 'month') - \
              R_month.min(dim = 'month')
    
    # Compute ROYA (model amplitude / reference amplitude)
    roya = model_amp / ref_amp
    roya = roya.rename("ROYA")

    return roya

def compute_crco(M: xr.DataArray,
                 R: xr.DataArray,
                 time_dim: str = "time") -> xr.DataArray:
    """
    Compute the rank-based CRCO between two time-series DataArrays.

    Parameters
    ----------
    M : xr.DataArray
        Model time-series DataArray. Must contain `time_dim`.
    R : xr.DataArray
        Reference time-series DataArray. Must contain `time_dim`.
    time_dim : str, default="time"
        Name of the time dimension along which monthly means are computed.

    Returns
    -------
    xr.DataArray
        CRCO values computed from the ranks of the 12 monthly means.
        The returned DataArray is named ``"CRCO"`` and does not contain
        the ``month`` dimension.

    Raises
    ------
    ValueError
        If `time_dim` is not present in both input DataArrays, or if the
        monthly aggregation does not produce all 12 calendar months.

    Notes
    -----
    The function first groups each input by calendar month and computes
    the monthly mean. It then ranks the 12 monthly means and computes
    a Spearman-like rank coefficient:

        CRCO = 1 - 6 * sum(d_i²) / [n * (n² - 1)]

    where ``n = 12`` and ``d_i`` is the difference between the ranks of
    the corresponding monthly means.

    The function supports Dask-backed xarray DataArrays and requires
    ``bottleneck`` for the ranking operation.
    """

    if time_dim not in M.dims or time_dim not in R.dims:
        raise ValueError(f"Dimension '{time_dim}' must exist in both arrays.")

    M = ensure_uniform_cftime(M)
    R = ensure_uniform_cftime(R)

    # 1. Group by calendar month and compute monthly means
    M_month = M.groupby(f"{time_dim}.month").mean(time_dim)
    R_month = R.groupby(f"{time_dim}.month").mean(time_dim)

    # 2. Ensure we have 12 months
    if M_month.sizes.get("month", 0) != 12 or R_month.sizes.get("month", 0) != 12:
        raise ValueError(
            "Monthly aggregation did not produce 12 months in both arrays. "
            "Check that the time coordinate covers all 12 months and has valid dates."
        )

    # 3. Make sure 'month' is a single chunk (needed for rank/apply_ufunc with Dask)
    if hasattr(M_month.data, "chunks"):
        M_month = M_month.chunk(dict(month=-1))
    if hasattr(R_month.data, "chunks"):
        R_month = R_month.chunk(dict(month=-1))

    # 4. Rank across the 12 monthly means (uses bottleneck under the hood)
    rank_M = M_month.rank(dim="month")
    rank_R = R_month.rank(dim="month")

    # 5. Squared rank differences
    diff_sq = (rank_M - rank_R) ** 2

    # 6. Sum over k = 1..12
    sum_diff_sq = diff_sq.sum(dim="month")

    # 7. Spearman-like coefficient for n=12
    n = 12
    coeff = 6 / (n * (n**2 - 1))

    crco = 1 - coeff * sum_diff_sq

    # 8. Name
    crco = crco.rename("CRCO")

    return crco

def standardize_dataset(
    ds,
    ds_template,
    variable_type="tas",
    product_type="clim",
    period=None,
    bias_type=None,
    reference_dataset=None,
    project_id=None
):
    """
    Combine a climate dataset with a rotated grid template
    and update its metadata.

    The template takes priority for grid coordinates and variables.
    Original climate variables and dimensions are preserved.
    """
    # --------------------------------------------------
    # 0. Remove original global and variable attributes
    # --------------------------------------------------
    
    ds = ds.copy()
    ds.attrs = {}
    
    # Remove variable attributes
    if isinstance(ds, xr.DataArray):
        ds.attrs = {}
    
    else:
        for var in ds.data_vars:
            ds[var].attrs = {}
    
    # --------------------------------------------------
    # 1. Validate inputs
    # --------------------------------------------------

    if variable_type not in ["tas", "pr"]:
        raise ValueError("variable_type must be 'tas' or 'pr'.")

    if product_type not in ["clim", "bias"]:
        raise ValueError("product_type must be 'clim' or 'bias'.")

    if period is None:
        raise ValueError("period must be provided.")

    if product_type == "bias":

        if bias_type not in ["absolute", "relative"]:
            raise ValueError(
                "bias_type must be 'absolute' or 'relative'."
            )

        if reference_dataset is None:
            raise ValueError(
                "reference_dataset must be provided for bias products."
            )

    # --------------------------------------------------
    # 2. Convert DataArray to Dataset
    # --------------------------------------------------

    if isinstance(ds, xr.DataArray):

        # Remove original scalar CRS coordinate.
        # The CRS from the template will be used.
        ds = ds.drop_vars("crs", errors="ignore")

        ds = ds.rename(variable_type).to_dataset(
            name=variable_type
        )

    if isinstance(ds_template, xr.DataArray):

        ds_template = ds_template.to_dataset(
            name=ds_template.name or "template_variable"
        )

    # --------------------------------------------------
    # 3. Merge original dataset with template
    # --------------------------------------------------

    ds_updated = xr.merge(
        [ds_template, ds],
        compat="override",
        join="outer"
    )

    # --------------------------------------------------
    # 4. Check climate variable
    # --------------------------------------------------

    if variable_type not in ds_updated.data_vars:
        raise ValueError(
            f"Variable '{variable_type}' was not found in the merged dataset."
        )

    # --------------------------------------------------
    # 5. Global attributes
    # --------------------------------------------------

    ds_updated.attrs = {
        **ds.attrs,
        **ds_template.attrs
    }

    if project_id is not None:
        ds_updated.attrs["project_id"] = project_id

    # --------------------------------------------------
    # 6. Climate variable metadata
    # --------------------------------------------------

    metadata = {

        "tas": {
            "standard_name": "air_temperature",
            "units": "K",
            "base_long_name": "Near-Surface Air Temperature"
        },

        "pr": {
            "standard_name": "precipitation_amount",
            "units": "mm/day",
            "base_long_name": "Precipitation"
        }
    }

    var_metadata = metadata[variable_type]
    base_long_name = var_metadata["base_long_name"]

    # --------------------------------------------------
    # 7. Climatology metadata
    # --------------------------------------------------

    if product_type == "clim":

        ds_updated[variable_type].attrs.update({

            "standard_name": var_metadata["standard_name"],
            "units": var_metadata["units"],
            "long_name": (
                f"{base_long_name} Climatology ({period})"
            ),
            "climatology_period": period,
            "comment": (
                f"Climatological mean of {base_long_name} "
                f"calculated over the period {period}."
            )

        })

    # --------------------------------------------------
    # 8. Bias metadata
    # --------------------------------------------------

    elif product_type == "bias":

        if bias_type == "absolute":

            ds_updated[variable_type].attrs.update({

                "units": var_metadata["units"],
                "long_name": (
                    f"Absolute Bias in {base_long_name}"
                ),
                "climatology_period": period,
                "reference_dataset": reference_dataset,
                "comment": (
                    "Absolute bias calculated as the evaluated "
                    "dataset minus the reference dataset. "
                    "Positive values indicate overestimation, "
                    "while negative values indicate underestimation."
                )

            })

        elif bias_type == "relative":

            ds_updated[variable_type].attrs.update({

                "units": "%",
                "long_name": (
                    f"Relative Bias in {base_long_name}"
                ),
                "climatology_period": period,
                "reference_dataset": reference_dataset,
                "comment": (
                    "Relative bias calculated as "
                    "100 * (evaluated dataset - reference dataset) "
                    "/ reference dataset."
                )

            })

    # --------------------------------------------------
    # 9. Rotated grid projection metadata
    # --------------------------------------------------

    if "crs" in ds_template.variables:

        # Preserve CRS attributes from the template
        ds_updated["crs"].attrs = (
            ds_template["crs"].attrs.copy()
        )

        # Associate climate variable with the grid mapping
        ds_updated[variable_type].attrs["grid_mapping"] = "crs"

        # Geographic auxiliary coordinates
        if "lat" in ds_updated.variables and "lon" in ds_updated.variables:

            ds_updated = ds_updated.set_coords(["lat", "lon"])

            ds_updated[variable_type].attrs["coordinates"] = "lat lon"

        else:
            ds_updated[variable_type].attrs.pop(
                "coordinates", None
            )

    # --------------------------------------------------
    # 10. Avoid coordinates conflict between attrs/encoding
    # --------------------------------------------------

    ds_updated[variable_type].encoding.pop(
        "coordinates", None
    )

    return ds_updated