-- Staging model for Sailthru campaigns
-- Cleans and standardizes campaign data

with source as (
    select * from {{ source('sailthru_raw', 'campaigns') }}
),

renamed as (
    select
        id as campaign_id,
        email,
        campaign_id as campaign_name,
        sent_at,
        status

    from source
)

select * from renamed
