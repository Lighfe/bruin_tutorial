/* @bruin

# Docs:
# - Materialization: https://getbruin.com/docs/bruin/assets/materialization
# - Quality checks (built-ins): https://getbruin.com/docs/bruin/quality/available_checks
# - Custom checks: https://getbruin.com/docs/bruin/quality/custom

name: staging.trips
type: duckdb.sql

depends:
  - ingestion.trips
  - ingestion.payment_lookup

# This module expects you to use `time_interval` to reprocess only the requested window.
materialization:
  # What is materialization?
  # Materialization tells Bruin how to turn your SELECT query into a persisted dataset.
  # Docs: https://getbruin.com/docs/bruin/assets/materialization
  #
  # Materialization "type":
  # - table: persisted table
  # - view: persisted view (if the platform supports it)
  type: table
  strategy: time_interval
  incremental_key: pickup_datetime
  time_granularity: timestamp

# Define output columns, mark primary keys, and add a few checks.
columns:
  - name: vendor_id
    type: integer
    description: "Vendor ID"
    checks:
      - name: not_null
  - name: pickup_datetime
    type: timestamp
    description: "Trip pickup timestamp"
    primary_key: true
    nullable: false
    checks:
      - name: not_null
  - name: dropoff_datetime
    type: timestamp
    description: "Trip dropoff timestamp"
    primary_key: true
    nullable: false
    checks:
      - name: not_null
  - name: passenger_count
    type: integer
    description: "Number of passengers"
    checks:
      - name: positive
  - name: trip_distance
    type: float
    description: "Trip distance in miles"
    checks:
      - name: non_negative
  - name: ratecode_id
    type: integer
    description: "Rate code ID"
  - name: store_and_fwd_flag
    type: string
    description: "Store and forward flag"
  - name: pickup_location_id
    type: integer
    description: "TLC location ID for pickup"
    checks:
      - name: not_null
  - name: dropoff_location_id
    type: integer
    description: "TLC location ID for dropoff"
    checks:
      - name: not_null
  - name: payment_type
    type: integer
    description: "Payment type code"
    checks:
      - name: not_null
  - name: fare_amount
    type: float
    description: "Fare amount in dollars"
    checks:
      - name: non_negative
  - name: extra
    type: float
    description: "Miscellaneous extra charges"
    checks:
      - name: non_negative
  - name: mta_tax
    type: float
    description: "MTA tax amount"
    checks:
      - name: non_negative
  - name: tip_amount
    type: float
    description: "Tip amount in dollars"
    checks:
      - name: non_negative
  - name: tolls_amount
    type: float
    description: "Tolls amount in dollars"
    checks:
      - name: non_negative
  - name: total_amount
    type: float
    description: "Total amount charged"
    checks:
      - name: positive
  - name: taxi_type
    type: string
    description: "Taxi type (yellow, green, etc.)"
    checks:
      - name: not_null
  - name: payment_type_name
    type: string
    description: "Payment type name from lookup"

# Add one custom check that validates a staging invariant (uniqueness, ranges, etc.)
# Docs: https://getbruin.com/docs/bruin/quality/custom
custom_checks:
  - name: no_duplicate_trips
    description: "Ensure no duplicate trips in staging for the window"
    query: |
      SELECT COUNT(*)
      FROM (
        SELECT pickup_datetime, dropoff_datetime, pickup_location_id, dropoff_location_id, trip_distance, fare_amount, COUNT(*) as cnt
        FROM staging.trips
        GROUP BY pickup_datetime, dropoff_datetime, pickup_location_id, dropoff_location_id, trip_distance, fare_amount
        HAVING COUNT(*) > 1
      ) as duplicates
    value: 0

@bruin */

-- TODO: Write the staging SELECT query.
--
-- Purpose of staging:
-- - Clean and normalize schema from ingestion
-- - Deduplicate records (important if ingestion uses append strategy)
-- - Enrich with lookup tables (JOINs)
-- - Filter invalid rows (null PKs, negative values, etc.)
--
-- Why filter by {{ start_datetime }} / {{ end_datetime }}?
-- When using `time_interval` strategy, Bruin:
--   1. DELETES rows where `incremental_key` falls within the run's time window
--   2. INSERTS the result of your query
-- Therefore, your query MUST filter to the same time window so only that subset is inserted.
-- If you don't filter, you'll insert ALL data but only delete the window's data = duplicates.

WITH raw AS (
  SELECT *
  FROM ingestion.trips
  WHERE pickup_datetime >= '{{ start_datetime }}'
    AND pickup_datetime < '{{ end_datetime }}'
),
ranked AS (
  SELECT
    r.*,
    ROW_NUMBER() OVER (
      PARTITION BY r.pickup_datetime, r.dropoff_datetime, r.pickup_location_id, r.dropoff_location_id, r.trip_distance, r.fare_amount
      ORDER BY r.extracted_at DESC
    ) as rn
  FROM raw r
)
SELECT
  r.vendor_id,
  r.pickup_datetime,
  r.dropoff_datetime,
  r.passenger_count,
  r.trip_distance,
  r.ratecode_id,
  r.store_and_fwd_flag,
  r.pickup_location_id,
  r.dropoff_location_id,
  r.payment_type,
  r.fare_amount,
  r.extra,
  r.mta_tax,
  r.tip_amount,
  r.tolls_amount,
  r.total_amount,
  r.taxi_type,
  p.payment_type_name
FROM ranked r
LEFT JOIN ingestion.payment_lookup p
  ON r.payment_type = p.payment_type_id
WHERE r.rn = 1

