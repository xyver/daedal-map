"""Reviewed ERA5 monthly means. GDEX stores each variable in a separate annual file."""
from dataclasses import dataclass


# Packed TCC overshoots 1 by 0.000013 in 1988. Cap only within 0.01 percentage point.
CLOUD_ROUNDOFF = 1e-4
THREDDS = "https://tds.k8s.ucar.edu/thredds/"


@dataclass(frozen=True)
class Field:
    name: str
    code: str
    unit: str
    low: float
    high: float
    scale: float = 1
    offset: float = 0

    @property
    def variable(self):
        key = self.code.split("_")[-1].upper()
        return "VAR_" + key if key[0].isdigit() else key

    def url(self, year):
        family = "an.sfc" if self.code.startswith("128") else "fc.sfc.meanflux"
        name = f"e5.moda.{family}"
        return (f"{THREDDS}dodsC/files/d633001/{name}/{year}/"
                f"{name}.{self.code}.ll025sc.{year}010100_{year}120100.nc")

    def metadata(self):
        return dict(name=self.name, unit=self.unit, source_code=self.variable, aggregation="area_weighted_mean")


def temperature(name, code):
    return Field(name, code, "°C", 150, 360, offset=-273.15)


def rate(name, code):
    # 1 kg/m² water equivalent = 1 mm. These are mean fluxes, not accumulations.
    return Field(name, code, "mm/day", -0.001, 0.1, 86400)


PACK = "gdex_era5_monthly"
SOURCE = PACK + "_2t"
METRIC = "air_temperature_2m_c"
FAMILIES = {
    SOURCE: ("Temperature", {
        METRIC: temperature("Air temperature at 2 m", "128_167_2t"),
        "dewpoint_2m_c": temperature("Dew point at 2 m", "128_168_2d"),
        "skin_temperature_c": temperature("Surface skin temperature", "128_235_skt"),
    }),
    PACK + "_precipitation": ("Precipitation", {
        "precipitation_mm_day": rate("Total precipitation rate, including snow", "235_055_mtpr"),
        "snowfall_mm_day": rate("Snowfall rate in water equivalent", "235_031_msr"),
    }),
    PACK + "_wind": ("Wind", {
        "wind_speed_10m_ms": Field("Wind speed at 10 m", "128_207_10si", "m/s", 0, 150),
        "eastward_wind_10m_ms": Field("Eastward wind at 10 m", "128_165_10u", "m/s", -150, 150),
        "northward_wind_10m_ms": Field("Northward wind at 10 m", "128_166_10v", "m/s", -150, 150),
    }),
    PACK + "_atmosphere": ("Atmosphere", {
        "surface_pressure_hpa": Field("Surface pressure", "128_134_sp", "hPa", 20000, 120000, .01),
        "sea_level_pressure_hpa": Field("Mean sea level pressure", "128_151_msl", "hPa", 80000, 120000, .01),
        "cloud_cover_pct": Field("Total cloud cover", "128_164_tcc", "%", 0, 1, 100),
    }),
    PACK + "_radiation": ("Radiation", {
        "downward_shortwave_w_m2": Field("Surface downward shortwave flux", "235_035_msdwswrf", "W/m²", -1, 1500),
        "downward_longwave_w_m2": Field("Surface downward longwave flux", "235_036_msdwlwrf", "W/m²", 0, 1000),
    }),
    PACK + "_land": ("Land", {
        "soil_temperature_0_7cm_c": temperature("Soil temperature at 0–7 cm", "128_139_stl1"),
        "soil_water_0_7cm": Field("Volumetric soil water at 0–7 cm", "128_039_swvl1", "m³/m³", 0, 1),
    }),
    PACK + "_water": ("Water", {
        "runoff_mm_day": rate("Runoff rate", "235_048_mror"),
        "evaporation_mm_day": Field("Net evaporation rate, positive upward", "235_043_mer",
                                     "mm/day", -.1, .1, -86400),
    }),
}


def select(payload):
    source = payload.get("source_id")
    metrics = payload.get("metrics")
    if metrics is not None and (not isinstance(metrics, list) or not metrics
                                or not all(isinstance(m, str) for m in metrics) or len(set(metrics)) != len(metrics)):
        raise ValueError("Choose distinct ERA5 metrics in one source.")
    if source is None and metrics is None:
        source = SOURCE
    for key, (_, fields) in FAMILIES.items():
        if source is not None and source != key:
            continue
        if metrics is None or set(metrics) <= fields.keys():
            return key, {m: fields[m] for m in (metrics or [next(iter(fields))])}
    raise ValueError("Choose one ERA5 source and its listed metrics from get_pack.")
