-- Social media engagement metrics across platforms
-- Aggregates post performance for each platform

with posts as (
    select * from {{ ref('stg_social_posts') }}
),

platform_metrics as (
    select
        platform,
        count(*) as total_posts,
        sum(likes) as total_likes,
        sum(comments) as total_comments,
        sum(shares) as total_shares,
        sum(impressions) as total_impressions,
        round(avg(likes), 2) as avg_likes_per_post,
        round(avg(comments), 2) as avg_comments_per_post,
        round(avg(shares), 2) as avg_shares_per_post,
        round(sum(likes + comments + shares) * 100.0 / nullif(sum(impressions), 0), 2) as engagement_rate
    from posts
    group by platform
)

select * from platform_metrics
