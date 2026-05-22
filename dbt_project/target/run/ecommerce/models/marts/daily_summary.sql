
  
    
    

    create  table
      "warehouse"."main_marts"."daily_summary__dbt_tmp"
  
    as (
      with daily_orders as (
    select
        order_date,
        count(distinct order_id)        as orders_placed,
        count(distinct customer_id)     as unique_customers,
        sum(order_amount)               as gross_revenue,
        sum(case when is_completed then order_amount else 0 end) as net_revenue
    from "warehouse"."main_marts"."fct_orders"
    group by order_date
),

daily_returns as (
    select
        date_trunc('day', returned_at)  as return_date,
        count(distinct return_id)       as returns_count,
        sum(refund_amount)              as total_refunded
    from "warehouse"."main_staging"."stg_returns"
    group by return_date
)

select
    o.order_date                        as date,
    o.orders_placed,
    o.unique_customers,
    o.gross_revenue,
    o.net_revenue,
    coalesce(r.returns_count, 0)        as returns_count,
    coalesce(r.total_refunded, 0)       as total_refunded,
    round(o.net_revenue
        - coalesce(r.total_refunded, 0), 2) as actual_revenue

from daily_orders o
left join daily_returns r on o.order_date = r.return_date
order by date desc
    );
  
  