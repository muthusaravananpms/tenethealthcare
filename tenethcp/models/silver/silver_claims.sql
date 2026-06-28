{{ config(
    materialized='incremental',
    unique_key='claim_id',
    on_schema_change='sync_all_columns',
    tags=['dbt_claims']
) }}

WITH source AS (
    SELECT * FROM {{ ref('bronze_claims') }}
    {% if is_incremental() %}
    WHERE _LOAD_TIMESTAMP > (
        SELECT MAX(_LOAD_TIMESTAMP) FROM {{ this }}
    )
    {% endif %}
),

deduped AS (
    SELECT * FROM (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY CLAIM_ID
                ORDER BY _LOAD_TIMESTAMP DESC
            ) AS RN
        FROM source
    )
    WHERE RN = 1
),

filtered AS (
    SELECT * FROM deduped
    WHERE CLAIM_ID IS NOT NULL
    AND TRIM(CLAIM_ID) != ''
),

transformed AS (
    SELECT
        CLAIM_ID,
        PATIENT_ID,
        CASE
            WHEN TRY_TO_DATE(CLAIM_DATE, 'MM/DD/YYYY') IS NOT NULL
                THEN TRY_TO_DATE(CLAIM_DATE, 'MM/DD/YYYY')
            WHEN TRY_TO_DATE(CLAIM_DATE, 'MM-DD-YYYY') IS NOT NULL
                THEN TRY_TO_DATE(CLAIM_DATE, 'MM-DD-YYYY')
            WHEN TRY_TO_DATE(CLAIM_DATE, 'YYYY/MM/DD') IS NOT NULL
                THEN TRY_TO_DATE(CLAIM_DATE, 'YYYY/MM/DD')
            WHEN TRY_TO_DATE(CLAIM_DATE, 'YYYY-MM-DD') IS NOT NULL
                THEN TRY_TO_DATE(CLAIM_DATE, 'YYYY-MM-DD')
            ELSE NULL
        END AS CLAIM_DATE,
        CASE
            WHEN TRY_TO_DATE(ADMISSION_DATE, 'MM/DD/YYYY') IS NOT NULL
                THEN TRY_TO_DATE(ADMISSION_DATE, 'MM/DD/YYYY')
            WHEN TRY_TO_DATE(ADMISSION_DATE, 'YYYY-MM-DD') IS NOT NULL
                THEN TRY_TO_DATE(ADMISSION_DATE, 'YYYY-MM-DD')
            ELSE NULL
        END AS ADMISSION_DATE,
        CASE
            WHEN TRY_TO_DATE(DISCHARGE_DATE, 'MM/DD/YYYY') IS NOT NULL
                THEN TRY_TO_DATE(DISCHARGE_DATE, 'MM/DD/YYYY')
            WHEN TRY_TO_DATE(DISCHARGE_DATE, 'YYYY-MM-DD') IS NOT NULL
                THEN TRY_TO_DATE(DISCHARGE_DATE, 'YYYY-MM-DD')
            ELSE NULL
        END AS DISCHARGE_DATE,
        PROVIDER_ID,
        CASE
            WHEN PROVIDER_NAME IS NULL
            OR TRIM(PROVIDER_NAME) = 'NULL'
                THEN 'UNKNOWN'
            ELSE TRIM(PROVIDER_NAME)
        END AS PROVIDER_NAME,
        UPPER(TRIM(CLAIM_TYPE)) AS CLAIM_TYPE,
        CASE
            WHEN UPPER(TRIM(CLAIM_STATUS)) = 'PAID'    THEN 'Paid'
            WHEN UPPER(TRIM(CLAIM_STATUS)) = 'DENIED'  THEN 'Denied'
            WHEN UPPER(TRIM(CLAIM_STATUS)) = 'PENDING' THEN 'Pending'
            ELSE INITCAP(TRIM(CLAIM_STATUS))
        END AS CLAIM_STATUS,
        TRY_TO_NUMBER(BILLED_AMOUNT)  AS BILLED_AMOUNT,
        TRY_TO_NUMBER(ALLOWED_AMOUNT) AS ALLOWED_AMOUNT,
        TRY_TO_NUMBER(PAID_AMOUNT)    AS PAID_AMOUNT,
        NULLIF(TRIM(DENIAL_REASON), '')  AS DENIAL_REASON,
        UPPER(TRIM(ICD10_PRIMARY))    AS ICD10_PRIMARY,
        TRIM(CPT_CODE)                AS CPT_CODE,
        TRIM(PLACE_OF_SERVICE)        AS PLACE_OF_SERVICE,
        TRIM(INSURANCE_ID)            AS INSURANCE_ID,
        TRIM(INSURANCE_NAME)          AS INSURANCE_NAME,
        CASE
            WHEN TRY_TO_DATE(PATIENT_DOB, 'YYYY-MM-DD') IS NOT NULL
                THEN TRY_TO_DATE(PATIENT_DOB, 'YYYY-MM-DD')
            WHEN TRY_TO_DATE(PATIENT_DOB, 'DD-MON-YYYY') IS NOT NULL
                THEN TRY_TO_DATE(PATIENT_DOB, 'DD-MON-YYYY')
            ELSE NULL
        END AS PATIENT_DOB,
        CASE
            WHEN UPPER(TRIM(PATIENT_GENDER)) IN ('M', 'MALE')   THEN 'M'
            WHEN UPPER(TRIM(PATIENT_GENDER)) IN ('F', 'FEMALE') THEN 'F'
            ELSE 'U'
        END AS PATIENT_GENDER,
        NULLIF(TRIM(PATIENT_ZIP), '') AS PATIENT_ZIP,
        CASE
            WHEN (TRY_TO_DATE(DISCHARGE_DATE, 'MM/DD/YYYY') <
                 TRY_TO_DATE(ADMISSION_DATE, 'MM/DD/YYYY'))
            THEN TRUE ELSE FALSE
        END AS IS_INVALID_DATE,
        _SRC_FILE_NAME,
        _SRC_FILE_ROW_NUMBER,
        _LOAD_TIMESTAMP,
        CURRENT_TIMESTAMP() AS _SILVER_LOAD_TIMESTAMP
    FROM filtered
)

SELECT * FROM transformed
order by claim_id