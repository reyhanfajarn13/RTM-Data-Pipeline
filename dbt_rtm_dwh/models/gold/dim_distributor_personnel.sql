{{
    config(
    materialized='table',
    description='Dimension Table Distributor Personnel yang sudah dibersihkan',
)
}}

with source as (
    select 
        distributor_code as distributor_id,
        distributor_name as distributor_name,
        route_id as sales_route_id,
        seller_name as sales_name,
        row_number() over (partition by distributor_code, route_id order by seller_name) as row_num
    from {{ source('raw_data', 'stg_order')}}
    group by distributor_id, distributor_name, sales_route_id, sales_name
)

select * from source
where row_num = 1
