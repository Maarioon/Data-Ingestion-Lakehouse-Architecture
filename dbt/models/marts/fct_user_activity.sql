select
    user_id,
    count(*)                    as post_count,
    round(avg(body_length), 1)  as avg_body_length,
    max(loaded_dt)              as last_loaded_dt
from {{ ref('stg_posts') }}
group by user_id
