-- Email campaign performance metrics
-- Combines campaign sends with opens and clicks for engagement analysis

with campaigns as (
    select * from {{ ref('stg_sailthru_campaigns') }}
),

aggregated as (
    select
        campaign_name,
        count(*) as total_sends,
        count(case when status = 'opened' then 1 end) as total_opens,
        count(case when status = 'clicked' then 1 end) as total_clicks,
        round(count(case when status = 'opened' then 1 end) * 100.0 / count(*), 2) as open_rate,
        round(count(case when status = 'clicked' then 1 end) * 100.0 / count(*), 2) as click_rate,
        min(sent_at) as first_sent,
        max(sent_at) as last_sent
    from campaigns
    group by campaign_name
)

select * from aggregated
