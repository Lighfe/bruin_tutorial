/* @bruin

# Docs:
# - SQL assets: https://getbruin.com/docs/bruin/assets/sql
# - Materialization: https://getbruin.com/docs/bruin/assets/materialization
# - Quality checks: https://getbruin.com/docs/bruin/quality/available_checks

name: reports.trips_report
type: duckdb.sql

depends:
  - staging.trips

# TODO: Choose materialization strategy.
# For reports, `time_interval` is a good choice to rebuild only the relevant time window.
# Important: Use the same `incremental_key` as staging (e.g., pickup_datetime) for consistency.
materialization:
  type: table
  strategy: time_interval
  incremental_key: pickup_date
  time_granularity: date

columns:
  - name: pickup_date
    type: date
    description: "Trip pickup date"
    primary_key: true
    checks:
      - name: not_null
  - name: pickup_location_id
    type: integer
    description: "TLC location ID for pickup"
    primary_key: true
    checks:
      - name: not_null
  - name: payment_type
    type: integer
    description: "Payment type code"
    primary_key: true
    checks:
      - name: not_null
  - name: taxi_type
    type: string
    description: "Taxi type (yellow, green, etc.)"
    primary_key: true
    checks:
      - name: not_null
  - name: trip_count
    type: bigint
    description: "Number of trips in this group"
    checks:
      - name: positive
  - name: total_fare
    type: float
    description: "Total fare amount in dollars"
    checks:
      - name: non_negative
  - name: avg_fare
    type: float
    description: "Average fare amount"
    checks:
      - name: non_negative
  - name: total_tip
    type: float
    description: "Total tip amount in dollars"
    checks:
      - name: non_negative
  - name: avg_tip
    type: float
    description: "Average tip amount"
    checks:
      - name: non_negative
  - name: total_amount
    type: float
    description: "Total amount charged"
    checks:
      - name: positive
  - name: total_distance
    type: float
    description: "Total trip distance in miles"
    checks:
      - name: non_negative
  - name: avg_distance
    type: float
    description: "Average trip distance"
    checks:
      - name: non_negative

@bruin */

SELECT
  DATE(t.pickup_datetime) as pickup_date,
  t.pickup_location_id,
  t.payment_type,
  t.taxi_type,
  COUNT(*) as trip_count,
  SUM(t.fare_amount) as total_fare,
  AVG(t.fare_amount) as avg_fare,
  SUM(t.tip_amount) as total_tip,
  AVG(t.tip_amount) as avg_tip,
  SUM(t.total_amount) as total_amount,
  SUM(t.trip_distance) as total_distance,
  AVG(t.trip_distance) as avg_distance
FROM staging.trips t
WHERE DATE(t.pickup_datetime) >= '{{ start_date }}'
  AND DATE(t.pickup_datetime) < '{{ end_date }}'
GROUP BY
  DATE(t.pickup_datetime),
  t.pickup_location_id,
  t.payment_type,
  t.taxi_type
