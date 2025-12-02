-- Content performance across all channels
-- Unified view of blog posts and social media content

with blog_posts as (
    select
        'blog' as content_type,
        title as content_title,
        post_date as published_date,
        comment_count as engagement_count
    from {{ ref('stg_wordpress_posts') }}
),

social_posts as (
    select
        'social_' || platform as content_type,
        substring(content, 1, 50) as content_title,
        posted_at as published_date,
        (likes + comments + shares) as engagement_count
    from {{ ref('stg_social_posts') }}
),

combined as (
    select * from blog_posts
    union all
    select * from social_posts
),

ranked as (
    select
        *,
        row_number() over (partition by content_type order by engagement_count desc) as rank_in_type
    from combined
)

select * from ranked
where rank_in_type <= 10
order by content_type, engagement_count desc
