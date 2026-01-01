{{
    config(
        materialized='table',
        description='fact table order',
    )
}}

with source as (
    select * from {{ source('raw_data', 'stg_order')}}
),
final as (
    select 
        order_date,
        order_number as order_id,
        distributor_code as distributor_id,
        distributor_name as distributor_name,
        outlet_code as outlet_id,
        outlet_name as outlet_name,
        coalesce(order_cancel_reason, 'Success') as order_status,
        article_code as article_id,
        article_name as article_name,
        route_id as sales_route_id,
        seller_name as sales_name,
        total_quantity as total_quantity,
        total_quantity*10000 as total_price
    from source
    order by order_date
)

select * from final