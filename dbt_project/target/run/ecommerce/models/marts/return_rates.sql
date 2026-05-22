
  
    
    

    create  table
      "warehouse"."main_marts"."return_rates__dbt_tmp"
  
    as (
      with orders as (
    select category, count(distinct order_id) as total_orders
    from "warehouse"."main_marts"."fct_orders"
    where is_completed = true
    group by category
),

returns as (
    select category, count(distinct return_id) as total_returns,
           sum(refund_amount) as total_refunded
    from "warehouse"."main_staging"."stg_returns"
    group by category
)

select
    o.category,
    o.total_orders,
    coalesce(r.total_returns, 0)        as total_returns,
    coalesce(r.total_refunded, 0)       as total_refunded,
    round(
        coalesce(r.total_returns, 0) * 100.0
        / nullif(o.total_orders, 0),
    2)                                  as return_rate_pct

from orders o
left join returns r using (category)
order by return_rate_pct desc
    );
  
  