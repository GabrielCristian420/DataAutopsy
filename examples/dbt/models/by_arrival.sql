{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='event_id') }}
select event_id, happened, arrival from {{ source('fixture', 'events') }}
{% if is_incremental() %}
where arrival > (select max(arrival) from {{ this }})
{% endif %}
