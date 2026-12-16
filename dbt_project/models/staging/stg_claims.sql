{{ config(materialized='view') }}

WITH src AS (
  SELECT
    claim_id::varchar as claim_id,
    patient_id,
    provider_id,
    to_date(service_date) as service_date,
    try_to_decimal(allowed_amount, 18, 2) as allowed_amount,
    try_to_decimal(paid_amount, 18, 2) as paid_amount,
    drg_code
  FROM {{ source('raw', 'claims') }}
)
SELECT * FROM src;
