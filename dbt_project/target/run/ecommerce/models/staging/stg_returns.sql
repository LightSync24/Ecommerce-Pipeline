
  
  create view "warehouse"."main_staging"."stg_returns__dbt_tmp" as (
    with source as (
    select * from raw.raw_returns
),

cleaned as (
    select
        event_id                                    as return_id,
        cast(event_ts as timestamp)                 as returned_at,
        customer_id,
        order_id,
        product_id,
        lower(trim(category))                       as category,
        round(cast(refund_amount as decimal), 2)    as refund_amount,
        lower(trim(reason))                         as return_reason,
        ingested_at

    from source
    where event_id is not null
      and refund_amount > 0
)

select * from cleaned
  );
