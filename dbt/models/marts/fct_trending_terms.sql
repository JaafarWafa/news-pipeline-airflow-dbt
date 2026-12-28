-- Words that take a bigger share of the news today than in the 7 days before.
with candidates as (

    -- At least 3 articles from 2 sources, so one feed cannot create a trend.
    -- A day that has just begun has too few articles for shares to mean much.
    select *
    from {{ ref('fct_term_daily') }}
    where article_count >= 3 and source_count >= 2 and total_articles >= 50

),

day_totals as (

    select distinct published_date, total_articles
    from {{ ref('fct_term_daily') }}

),

baseline_totals as (

    select
        today.published_date,
        sum(past.total_articles) as past_total
    from day_totals as today
    inner join day_totals as past
        on past.published_date between today.published_date - 7 and today.published_date - 1
    group by all

),

with_baseline as (

    select
        candidates.*,
        baseline_totals.past_total,
        coalesce(sum(past.article_count), 0) as past_count
    from candidates
    inner join baseline_totals using (published_date)
    left join {{ ref('fct_term_daily') }} as past
        on past.term = candidates.term
        and past.published_date between candidates.published_date - 7 and candidates.published_date - 1
    group by all

)

select
    published_date,
    term,
    article_count,
    source_count,
    article_count / total_articles as share_today,
    -- The +1 avoids dividing by zero for a word never seen before.
    (past_count + 1) / (past_total + 1) as share_before,
    share_today / share_before as lift
from with_baseline
