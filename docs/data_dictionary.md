# Data dictionary — `gold/hivedata__{run}.parquet`

**Grain:** one row per `location` per hour. **Timezone:** UTC throughout.
**Coverage (Bad Schwartau):** 21,116 rows, 2017-01-01 → 2019-05-31.

## Keys

| Column | Type | Description |
|---|---|---|
| `location` | category | City the hive sits in, taken from the source filename (`flow_schwartau.csv` → `schwartau`) |
| `timestamp` | datetime64[ns, UTC] | Start of the hour. Converted from `Europe/Berlin` in notebook 04 |
| `date` | datetime64[ns, UTC] | `timestamp` floored to the day — for daily group-bys |
| `hour` | int8 | 0–23, UTC |
| `month` | int8 | 1–12 |
| `part_of_day` | category | `night` 0–5, `morning` 6–11, `afternoon` 12–17, `evening` 18–23 |

## Bee movement

| Column | Type | Unit | Derivation |
|---|---|---|---|
| `arrivals` | Int32 | bees/hour | `abs(flow_in)` summed over the hour. The source encodes inbound as a **negative** number |
| `departures` | Int32 | bees/hour | `flow_out` summed over the hour |
| `net_flow` | Int32 | bees/hour | `arrivals − departures`. Positive = the hive gained bees that hour |
| `minutes_reported` | int64 | 0–60 | Minutes in the hour with any non-null reading. **`0` does not mean missing** — it means nothing moved. Use it to drop partial hours at the very start and end of the series |

> Counts are summed with pandas' default `min_count=0`, so an hour of all-nulls becomes `0`.
> This is deliberate: notebook 04 splits flow by sign, which discards every minute where
> flow was exactly zero — 57% of the raw rows. The raw file covers 99.2% of its own minute
> span, so those nulls are quiet minutes, not outages.

## Hive interior

| Column | Type | Unit | Native rate | Derivation |
|---|---|---|---|---|
| `temperature_hive` | float64 | °C | 5 min | Hourly **mean**. A level, not a count |
| `humidity_hive` | float64 | % | 12 h | Nearest reading within 6 h (`merge_asof`), else null |
| `weight_kg` | float64 | kg | 12 h | Nearest reading within 6 h, divided by 1000 — **the source is grams** |

All three pass through a rolling median/MAD z-score filter in notebook 04, with
humidity additionally clamped to 0–100%.

## Weather

Hourly observations from the nearest DWD station via Bright Sky, requested with
`units="dwd"`. Column names carry the unit where it is not obvious.

| Column | Type | Unit |
|---|---|---|
| `temperature_air` | float64 | °C |
| `humidity_air` | int64 | % relative |
| `precipitation_mm` | float64 | mm in the hour |
| `wind_speed_kmh` | float64 | km/h |
| `wind_direction_deg` | int64 | degrees, 0 = north |
| `cloud_cover_pct` | int64 | % |
| `sunshine_min` | int64 | minutes of sunshine in the hour |
| `pressure_hpa` | float64 | hPa at mean sea level |
| `dew_point_c` | float64 | °C |

Dropped on the way to gold, because they describe the measurement rather than the bees:
`solar`, `wind_gust_speed`, `wind_gust_direction`, `station_id`, `station_name`, `distance`,
`source_id`. They remain in `silver/{city}/weather/` if you need to check which station a
reading came from.

### Expected null rates

| Column group | Null share | Why |
|---|---|---|
| Keys, movement, weather | 0% | Inner join on the hour; flow nulls resolve to zero |
| `temperature_hive` | ~0.7% | Sensor dropouts longer than the 5-hour interpolation limit |
| `humidity_hive` | ~1.6% | Gaps longer than the 6-hour `merge_asof` tolerance |
| `weight_kg` | ~0.1% | Same |

Anything far above these is a signal that something upstream changed.

---

# Summary tables — `gold/summary/`

Each is derived from the gold table above, never from the staged files, so they cannot
disagree with it. All three carry `observed_hours`: a temperature band backed by forty hours
should not be read like one backed by seven thousand.

| Table | Grain | Columns |
|---|---|---|
| `daily_activity` | city × day | `arrivals`, `departures`, `net_flow`, `temperature_air`, `temperature_hive`, `precipitation_mm`, `observed_hours` |
| `activity_by_temperature` | city × band | `temperature_band` (`<0`, `0-5`, `5-10`, `10-15`, `15-20`, `20-25`, `>25` °C), `mean_arrivals`, `mean_departures`, `mean_net_flow`, `observed_hours` |
| `activity_by_part_of_day` | city × part of day | `part_of_day`, `mean_arrivals`, `mean_departures`, `mean_net_flow`, `observed_hours` |
