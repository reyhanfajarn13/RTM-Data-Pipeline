{{
    config(
        materialized='view',
        description='Order dari distributor yang sudah dibersihkan',
    )
}}

with source as (
    select * from {{ source('raw_data', 'stg_distributor_orders') }}
)

select * from source
