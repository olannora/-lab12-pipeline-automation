
with customer_spending as (
    select
        c.customer_id,
        c.customer_name,
        c.region,
        count(distinct f.order_id) as total_orders,
        sum(f.quantity) as total_quantity,
        sum(f.total_amount) as total_spending
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_customer') }} c
        on f.customer_id = c.customer_id
    group by
        c.customer_id,
        c.customer_name,
        c.region
)

select
    *,
    dense_rank() over (
        order by total_spending desc
    ) as customer_rank
from customer_spending
order by customer_rank, customer_id
