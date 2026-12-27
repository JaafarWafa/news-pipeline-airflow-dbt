select
    content_hash,
    source,
    title,
    link,
    language,
    category,
    published_at,
    cast(published_at as date) as published_date,
    date_is_estimated,
    collected_at,
    cast(collected_date as date) as collected_date,
    tokens
from {{ source('clean', 'articles') }}
