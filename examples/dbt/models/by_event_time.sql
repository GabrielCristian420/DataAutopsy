{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='event_id') }}
select event_id, happened, arrival from {{ source('fixture', 'events') }}
{% if is_incremental() %}
where happened > (select max(happened) from {{ this }})
{% endif %}
