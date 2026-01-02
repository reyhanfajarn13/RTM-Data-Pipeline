{{
    config(
    materialized='table',
    description='Dimension Table Distributor distributor yang sudah dibersihkan',
)
}}

with source as (
    select
        distributor_code as distributor_id,
        distributor_name as distributor_name,
        row_number() over (partition by distributor_code order by distributor_name) as row_num
    from {{ source('raw_data', 'stg_order')}}
)

select * from source
where row_num = 1
