
  
    
    

    create  table
      "warehouse"."main_marts"."fct_orders__dbt_tmp"
  
    as (
      with orders as (
    select * from "warehouse"."main_staging"."stg_orders"
)

select
    order_id,
    ordered_at,
    customer_id,
    product_id,
    product_name,
    category,
    quantity,
    unit_price,
    order_amount,
    status,
    case
        when status = 'completed'  then true
        else false
    end                             as is_completed,
    date_trunc('day', ordered_at)   as order_date

from orders
    );
  
  