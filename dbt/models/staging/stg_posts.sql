with src as (
    select * from read_parquet('{{ env_var("LAKE_DIR", "../lake") }}/bronze/posts/*/*.parquet', hive_partitioning = true)
),

deduped as (
    select
        *,
        row_number() over (partition by post_id order by dt desc) as rn
    from src
)

select
    post_id,
    user_id,
    trim(title)                 as title,
    length(body)                as body_length,
    dt                          as loaded_dt
from deduped
where rn = 1
