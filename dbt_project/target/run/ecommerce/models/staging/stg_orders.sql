
  
  create view "warehouse"."main_staging"."stg_orders__dbt_tmp" as (
    with source as (
    select * from raw.raw_orders
),

cleaned as (
    select
        event_id                            as order_id,
        cast(event_ts as timestamp)         as ordered_at,
        customer_id,
        product_id,
        product_name,
        lower(trim(category))               as category,
        quantity,
        round(cast(unit_price as decimal), 2) as unit_price,
        round(cast(amount as decimal), 2)     as order_amount,
        lower(trim(status))                 as status,
        ingested_at

    from source
    where event_id is not null
      and amount > 0
)

select * from cleaned
  );
