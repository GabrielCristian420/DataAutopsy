{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='customer_id') }}
select order_id, customer_id, arrival from {{ source('fixture', 'sales') }}
{% if is_incremental() %}
where arrival > (select max(arrival) from {{ this }})
{% endif %}
