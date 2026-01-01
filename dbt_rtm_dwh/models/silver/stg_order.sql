{{
    config(
        materialized='table',
        description='Order dari distributor yang sudah dibersihkan',
    )
}}

with raw_order as (
    select * from {{ ref('raw_order')}}
)

select *
from raw_order