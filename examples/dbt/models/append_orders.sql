{{
    config(
        materialized='incremental',
        incremental_strategy='append'
    )
}}
with source_rows as (
    select order_id, customer_id, arrival from {{ source('fixture', 'sales') }}
),
new_orders as (
    select s.order_id, s.customer_id, s.arrival
    from source_rows as s
    where s.customer_id > 0
    {% if is_incremental() %}
    and s.arrival > (select max(arrival) from {{ this }})
    {% endif %}
)
select * from new_orders
