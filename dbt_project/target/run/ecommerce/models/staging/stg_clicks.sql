
  
  create view "warehouse"."main_staging"."stg_clicks__dbt_tmp" as (
    with source as (
    select * from raw.raw_clicks
),

cleaned as (
    select
        event_id                        as click_id,
        cast(event_ts as timestamp)     as clicked_at,
        customer_id,
        product_id,
        product_name,
        lower(trim(category))           as category,
        lower(trim(page))               as page,
        session_id,
        lower(trim(device))             as device,
        ingested_at

    from source
    where event_id is not null
)

select * from cleaned
  );
