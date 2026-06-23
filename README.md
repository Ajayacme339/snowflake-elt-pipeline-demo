# Snowflake ETL Pipeline Demo

End-to-end data ingestion pipeline demonstrating batch and continuous loading patterns in Snowflake.

## Project Structure

```
├── BATCH_INGESTION_COPY_INTO.ipynb      # Demo 1: Batch load with COPY INTO
├── ELT_CONTINOUS_SNOWPIPE.ipynb         # Demo 2: Continuous ingestion with Snowpipe
├── employee_absence.csv                  # CSV sample data (employee absence records)
├── employee_data.json                    # JSON sample data (with nested survey fields)
├── employee_data.parquet                 # Parquet sample data (single file)
├── employee_data_part_01.parquet         # Parquet partitions for Snowpipe demo
├── employee_data_part_02.parquet
├── employee_data_part_03.parquet
├── employee_data_part_04.parquet
└── employee_data_part_05.parquet
```

## Demo 1: Batch Ingestion with COPY INTO

**Notebook:** `BATCH_INGESTION_COPY_INTO.ipynb`

Covers:
- Creating database, schema, and internal stage (`SNOW_ELT_PIPELINE.bronze`)
- Loading CSV with `SKIP_HEADER` and field delimiters
- Loading JSON with `MATCH_BY_COLUMN_NAME` and `STRIP_OUTER_ARRAY`
- Loading Parquet with column name matching
- Handling VARIANT columns (nested JSON in semi-structured data)
- Converting text VARIANT to JSON with `PARSE_JSON()`
- File pattern matching with `PATTERN` and `FILES` options
- Monitoring load history via `INFORMATION_SCHEMA.COPY_HISTORY`

Key patterns demonstrated:
```sql
-- Column name matching (critical for JSON/Parquet)
COPY INTO table FROM @stage/file.json
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
FILE_FORMAT = (TYPE = 'JSON' STRIP_OUTER_ARRAY = TRUE);

-- VARIANT field access
SELECT engagement_survey:satisfaction_score::INT FROM table;
```

## Demo 2: Continuous Ingestion with Snowpipe

**Notebook:** `ELT_CONTINOUS_SNOWPIPE.ipynb`

Covers:
- Creating a Snowpipe with `AUTO_INGEST = FALSE` (manual refresh mode)
- Incremental file loading (simulating files arriving over time)
- `ALTER PIPE ... REFRESH` for internal stage pipe triggers
- `SYSTEM$PIPE_STATUS()` for real-time pipe monitoring
- Pipe lifecycle management (pause/resume)
- Copy history analysis for loaded files
- Cleanup and reset procedures for repeatable demos

Key patterns demonstrated:
```sql
-- Create pipe with pattern matching
CREATE PIPE employee_parquet_pipe AUTO_INGEST = FALSE AS
COPY INTO employee_data_parquet
FROM @raw_zone/parquet/
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
FILE_FORMAT = (TYPE = 'PARQUET')
PATTERN = '.*employee_data_part_.*[.]parquet';

-- Monitor pipe status
SELECT SYSTEM$PIPE_STATUS('pipe_name');

-- Trigger pipe refresh (internal stages)
ALTER PIPE pipe_name REFRESH;
```

## Architecture

```
                    SNOW_ELT_PIPELINE Database
                    ┌─────────────────────────┐
                    │      bronze schema       │
                    │                          │
CSV/JSON/Parquet ──►│  @raw_zone (stage)       │
                    │       │                  │
                    │       ▼                  │
                    │  COPY INTO (batch)       │──► employee_absence
                    │  COPY INTO (batch)       │──► employee_data_json
                    │  COPY INTO (batch)       │──► employee_data_parquet
                    │       │                  │
                    │       ▼                  │
Parquet Parts ─────►│  Snowpipe (continuous)   │──► employee_data_parquet
(incremental)       │  (AUTO_INGEST=FALSE)     │    (incremental append)
                    └─────────────────────────┘
```

## Data Description

| File | Format | Records | Content |
|------|--------|---------|---------|
| employee_absence.csv | CSV | ~100 | Employee absence hours by department |
| employee_data.json | JSON | ~500 | Employee records with nested survey scores |
| employee_data.parquet | Parquet | ~500 | Same as JSON, binary columnar format |
| employee_data_part_01-05.parquet | Parquet | ~100 each | Partitioned employee data for Snowpipe |

## Prerequisites

- Snowflake account with ACCOUNTADMIN role
- Snowflake notebook environment (Snowsight) or compatible Jupyter setup

## How to Run

1. Upload data files to the Snowflake internal stage
2. Open `BATCH_INGESTION_COPY_INTO.ipynb` — run cells sequentially
3. Open `ELT_CONTINOUS_SNOWPIPE.ipynb` — upload parquet parts incrementally between refreshes

## Built With

- [Snowflake](https://www.snowflake.com/) — Cloud data platform
- [Cortex Code](https://docs.snowflake.com/en/user-guide/cortex-code/cortex-code) — AI-powered IDE (co-authored)
