select
    published_date,
    category,
    count(*) as article_count
from {{ ref('fct_articles') }}
group by all
