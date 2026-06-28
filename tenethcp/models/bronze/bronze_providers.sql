{{ config(
    materialized='table'
   
) }}

SELECT * FROM {{ source('tenet_raw', 'TENET_RAW_PROVIDERS') }}

