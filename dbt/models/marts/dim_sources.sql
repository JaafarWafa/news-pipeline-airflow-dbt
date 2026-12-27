-- One row per feed, with what it has brought so far.
select
    feeds.source,
    feeds.category,
    feeds.language,
    feeds.url,
    count(articles.content_hash) as article_count,
    count(*) filter (where articles.date_is_estimated) as estimated_date_count,
    max(articles.collected_date) as last_new_article_date
from {{ ref('feeds') }} as feeds
left join {{ ref('fct_articles') }} as articles using (source)
group by all
