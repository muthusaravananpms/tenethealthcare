{{ config(
    materialized='table'
   
) }}
select * from
{{source('tenet_raw','TENET_RAW_PROCEDURES')}}