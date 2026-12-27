-- The daily counts must add up to the number of articles: nothing lost, nothing doubled.
select daily.total as counted, articles.total as expected
from (select sum(article_count) as total from {{ ref('fct_category_daily') }}) as daily
cross join (select count(*) as total from {{ ref('fct_articles') }}) as articles
where daily.total != articles.total
