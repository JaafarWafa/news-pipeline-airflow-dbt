{{ config(materialized='incremental') }}

-- One row per article. Feeds repeat an article for several days: only the
-- first time it was seen is kept.
with ranked as (

    select
        *,
        row_number() over (
            partition by content_hash
            order by collected_at, source
        ) as seen_number
    from {{ ref('stg_articles') }}

    {% if is_incremental() %}
    -- Later runs only add articles the table does not have yet.
    where content_hash not in (select content_hash from {{ this }})
    {% endif %}

)

select * exclude (seen_number)
from ranked
where seen_number = 1
