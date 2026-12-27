-- How many articles mention each word, each day.
with words as (

    -- distinct: a word repeated inside one article counts once
    select distinct
        content_hash,
        published_date,
        source,
        unnest(tokens) as term
    from {{ ref('fct_articles') }}

),

day_totals as (

    select published_date, count(*) as total_articles
    from {{ ref('fct_articles') }}
    group by all

)

select
    words.published_date,
    words.term,
    count(*) as article_count,
    count(distinct words.source) as source_count,
    any_value(day_totals.total_articles) as total_articles
from words
inner join day_totals using (published_date)
group by words.published_date, words.term
