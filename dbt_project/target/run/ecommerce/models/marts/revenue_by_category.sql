
  
    
    

    create  table
      "warehouse"."main_marts"."revenue_by_category__dbt_tmp"
  
    as (
      with orders as (
    select * from "warehouse"."main_marts"."fct_orders"
    where is_completed = true
)

select
    category,
    count(distinct order_id)            as total_orders,
    count(distinct customer_id)         as unique_customers,
    sum(order_amount)                   as total_revenue,
    round(avg(order_amount), 2)         as avg_order_value,
    sum(quantity)                       as total_units_sold

from orders
group by category
order by total_revenue desc
    );
  
  