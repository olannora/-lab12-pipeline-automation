
with monthly_revenue as (
    select
        d.ym,
        sum(f.total_amount) as revenue
    from {{ ref('fact_sales') }} f
    join {{ ref('dim_date') }} d
        on f.date_key = d.date_key
    group by d.ym
),

previous_month as (
    select
        ym,
        revenue,
        lag(revenue) over (
            order by ym
        ) as previous_revenue
    from monthly_revenue
)

select
    ym,
    revenue,
    previous_revenue,
    revenue - previous_revenue as revenue_growth,
    round(
        100.0 * (revenue - previous_revenue)
        / nullif(previous_revenue, 0),
        2
    ) as growth_percentage
from previous_month
order by ym
