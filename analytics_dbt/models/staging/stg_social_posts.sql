-- Staging model that unions all social media post data
-- Creates a unified view of posts across platforms

with facebook_posts as (
    select
        post_id,
        profile_id,
        'facebook' as platform,
        post_text as content,
        posted_at,
        likes,
        comments,
        shares,
        impressions
    from {{ source('sprout_social_raw', 'facebook_post') }}
),

instagram_posts as (
    select
        post_id,
        profile_id,
        'instagram' as platform,
        post_text as content,
        posted_at,
        likes,
        comments,
        shares,
        impressions
    from {{ source('sprout_social_raw', 'instagram_post') }}
),

twitter_posts as (
    select
        post_id,
        profile_id,
        'twitter' as platform,
        post_text as content,
        posted_at,
        likes,
        comments,
        shares,
        impressions
    from {{ source('sprout_social_raw', 'twitter_post') }}
),

youtube_posts as (
    select
        post_id,
        profile_id,
        'youtube' as platform,
        post_text as content,
        posted_at,
        likes,
        comments,
        shares,
        impressions
    from {{ source('sprout_social_raw', 'youtube_post') }}
),

unioned as (
    select * from facebook_posts
    union all
    select * from instagram_posts
    union all
    select * from twitter_posts
    union all
    select * from youtube_posts
)

select * from unioned
