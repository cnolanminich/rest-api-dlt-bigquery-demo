-- Staging model for WordPress posts
-- Filters and standardizes blog post data

with source as (
    select * from {{ source('wordpress_raw', 'posts') }}
),

renamed as (
    select
        "ID" as post_id,
        post_author as author_id,
        post_date,
        post_title as title,
        post_status as status,
        post_type as type,
        comment_count

    from source
    where post_status = 'publish'
    and post_type = 'post'
)

select * from renamed
