{{
    config(
        materialized='view',
        description='Raw MT Sales dari distributor',
    )
}}

select * from {{ source('raw_data', 'stg_mt_sales')}}