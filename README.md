# 🐝 BeeHaven — A Medallion Data Pipeline on Azure

An end-to-end data engineering project that turns raw beehive sensor readings into an
analysis-ready table joining **bee movement with the weather it happened in** — so you can
ask whether bees fly more when it is warm, and whether rain keeps them home.

Built on Azure Data Factory, Synapse Spark and ADLS Gen2, following the
**bronze → silver → gold** medallion architecture, with the whole thing orchestrated as one
pipeline and the Data Factory definition committed here as ARM templates.

---

## The problem

Four sensors sit on a beehive in Bad Schwartau, Germany, logging from January 2017 to May 2019:

| Sensor | Sampling rate | Raw rows |
|---|---|---|
| Flow (bees in and out of the entrance) | every minute | 2,513,836 |
| Temperature inside the hive | every 5 minutes | 253,430 |
| Humidity inside the hive | every 12 hours | 1,761 |
| Hive weight | every 12 hours | 1,761 |

Raw, they are four CSVs that cannot be compared to each other, let alone to the weather.
They arrive on **local German time**, carry sensor ceilings and dropouts, and the flow file
encodes direction as the *sign* of a number. The job is to make them one table a beekeeper
or an analyst can actually use.

---

## Architecture

![BeeHaven architecture](docs/architecture.svg)

**Three Data Factory pipelines, one orchestrator:**

| Pipeline | Does |
|---|---|
| `BlobToBronzeNew` | Lands the raw CSVs in `bronze/new` |
| `BronzeNewToSilver` | Archives each file to `bronze/archive/{sensor}/` with a run timestamp, stages to `silver/processing`, runs notebook 04, clears the staging folder |
| `SilverToGold` | Stages silver into `gold/processing`, runs notebook 05, clears the staging folder |
| `Medallion` | Runs the two in order — the single entry point |

Every staging folder is cleared by a **Delete activity on the success path only**. A failed
notebook leaves its inputs exactly where they were, so you can see what it choked on.

---

## Tech stack

| Layer | Tool |
|---|---|
| Orchestration | Azure Data Factory (Get Metadata → ForEach → Copy → Notebook → Delete) |
| Compute | Azure Synapse Analytics — Apache Spark pool, PySpark notebooks |
| Storage | Azure Data Lake Storage Gen2 (`abfss://`), Parquet + Snappy |
| Processing | pandas, NumPy, fsspec / adlfs |
| External data | [Bright Sky](https://brightsky.dev) — free German DWD weather API |
| Infrastructure as code | ARM templates exported from ADF |
| Auth | Managed identity — no keys in any file in this repo |

---

## Repository layout

```
.
├── arm_template/          Data Factory definition (pipelines, datasets, linked services)
├── notebooks/
│   ├── 04_Silver_processing_synapse_ready.ipynb    bronze → silver + weather API
│   └── 05_Silver_to_Gold.ipynb                     silver → gold
├── docs/
│   ├── data_dictionary.md                          every column in the gold table
│   └── screenshots/                                successful pipeline runs
└── README.md
```

---

## The gold table

**One row per city per hour**, 21,116 rows for Bad Schwartau.

| Group | Columns |
|---|---|
| Keys | `location`, `timestamp` (UTC), `date`, `hour`, `month`, `part_of_day` |
| Movement | `arrivals`, `departures`, `net_flow`, `minutes_reported` |
| Hive | `temperature_hive`, `humidity_hive`, `weight_kg` |
| Weather | `temperature_air`, `humidity_air`, `precipitation_mm`, `wind_speed_kmh`, `wind_direction_deg`, `cloud_cover_pct`, `sunshine_min`, `pressure_hpa`, `dew_point_c` |

Plus three summary tables under `gold/summary/`: daily totals, mean movement by
air-temperature band, and mean movement by part of day.

See [`docs/data_dictionary.md`](docs/data_dictionary.md) for units and how each column was derived.

---

## Four decisions worth explaining

These are the places where the obvious approach produces a table that looks fine and is wrong.

### 1. The timestamps are local German time, and that includes the clock changes

The raw hours clustered at `[1, 2, 13, 14]` — which made no sense until you convert to UTC
and get `[0, 12]`. The sensors log in `Europe/Berlin`, so every file is localised and
converted before anything else happens.

That matters most on the October night the clock goes back, where one hour happens twice.
Those timestamps are ambiguous and pandas refuses to guess. Flow is disambiguated by
position within the duplicate pair; the 5-minute temperature series uses `ambiguous="infer"`,
which has enough readings to work it out.

**If you skip this, the weather join still succeeds** — it just silently pairs every reading
with weather from one or two hours away. Nothing errors. Everything is wrong.

### 2. Direction is encoded as a sign, and the duplicates are real

The flow file has **two rows per timestamp**: a departure (positive) and an arrival
(negative). When both are zero the two rows are byte-identical, and a reflexive
`drop_duplicates()` deletes half the arrivals. The split is done on sign, and `flow_in` is
made absolute before it is ever summed — otherwise arrival counts come out negative and
every correlation reported later has its sign flipped.

### 3. A missing value is not always missing

Splitting by sign drops every minute where flow was exactly `0` — **57% of the raw rows**,
because the hive is quiet at night and all winter. Re-indexing to a regular minute frequency
puts those back as nulls.

Treating them as unknown marks **28% of arrivals and 41% of departures** as missing and makes
every daily total nonsense. The raw file covers **99.2%** of its own minute span, so those
nulls are quiet minutes, not sensor outages — they sum to zero. A `minutes_reported` column
is carried in the gold table so a genuinely unobserved hour is still distinguishable.

### 4. Flow is per-minute, weather is per-hour

Joining them as they are gives a row per minute where weather is null 98% of the time —
1.27 million rows carrying 21 thousand weather readings, and a 235 MB file.

Flow is resampled up to the hour first, and by the method that suits what each stream
measures: counts are **summed**, levels are **averaged**, and the two 12-hourly sensors are
attached with `merge_asof` at a 6-hour tolerance rather than being invented for 11 hours out
of every 12. The result is ~21,000 dense rows per city.

> **On outlier detection:** a plain IQR filter flags 14% of arrivals (175,748 rows) as
> outliers. That is the wrong tool for zero-inflated, heavily skewed count data. The real
> defect in the series is a sensor ceiling — a value of 7999 against a next-highest of 3148,
> on six rows. Hive sensors use a rolling **median/MAD** z-score instead, which is not
> dragged around by the spikes it is meant to catch.

---

## Running it yourself

**Prerequisites:** an Azure subscription, a Synapse workspace with a Spark pool, an ADLS Gen2
account, and a Data Factory.

1. **Deploy the factory.** In ADF Studio → Manage → ARM template → *Import ARM template*, point
   it at `arm_template/ARMTemplateForFactory.json`. Fill in the parameters marked
   `<SUBSCRIPTION_ID>`, `<TENANT_ID>` and the linked-service secrets, which are deliberately
   blank here.
2. **Grant the identities.** On the storage account, give **Storage Blob Data Contributor** to
   both your Synapse workspace and your own user. In the Synapse workspace, give your Data
   Factory the **Synapse Compute Operator** role. Allow 10–15 minutes to propagate — a run
   inside that window fails with a 403 that looks like a different bug.
3. **Import the notebooks** into Synapse under the names the pipelines reference:
   `04_Silver_processing_synapse_ready` and `05_Silver_to_Gold`. Publish.
4. **Create the folders:** `bronze/new`, `bronze/archive`, `silver/processing`, `gold/processing`.
5. **Run the `Medallion` pipeline.**

### A pyarrow trap you will hit

`pandas.read_parquet` / `to_parquet` against an `abfss://` URL fails in Synapse with:

```
Got Azure Blob File System URI but Arrow compiled without Azure Blob File System support
```

Since PyArrow 16.0.0, pyarrow recognises the `abfss` scheme and claims the URL — but the
build shipped in the Synapse runtime is compiled without Azure support. CSV reads are
unaffected because they go through fsspec.

Both notebooks avoid it by handing pandas an **open file handle** instead of a URL:

```python
with fs.open(path, "wb") as f:
    df.to_parquet(f, index=False)
```

---

## Security

No account keys, connection strings or SAS tokens are committed. The notebooks authenticate
through the Synapse session's identity, and every secret parameter in the ARM templates is
exported blank. Subscription, tenant and managed-identity GUIDs are replaced with
placeholders.

---

## Pipeline runs

| | |
|---|---|
| ![Medallion orchestrator](docs/screenshots/01-medallion-orchestrator.png) | **`Medallion`** — the single entry point, chaining both stages |
| ![Bronze to silver](docs/screenshots/02-bronze-to-silver-run.png) | **`BronzeNewToSilver`** — archive, stage, clean, clear. All six activities succeeded |
| ![Silver to gold](docs/screenshots/03-silver-to-gold-run.png) | **`SilverToGold`** — stage, transform, clear. All three activities succeeded |

---

## Data source

Hive sensor readings come from a public beekeeping telemetry dataset of a hive in
Bad Schwartau, Germany. Weather from [Bright Sky](https://brightsky.dev), a
free API over Deutscher Wetterdienst open data.

## Licence

MIT — see [LICENSE](LICENSE).
