# REST API to BigQuery Demo with dlt and dbt

This demo project showcases a complete data pipeline that ingests data from multiple REST APIs using dlt (data load tool) and transforms it using dbt in BigQuery (with DuckDB for local demo mode).

## Architecture Overview

```
REST APIs/S3/MySQL → dlt Components → BigQuery (Raw) → dbt Models → Analytics
```

## Data Sources

### 1. **Sailthru** (S3 to BigQuery)
- **Source**: Email marketing data from S3 bucket
- **Tables**: campaigns, sends, clicks, opens
- **Asset Keys**: `sailthru_raw/*`
- **Component**: `SailthruS3Component`

### 2. **Sprout Social** (API)
- **Source**: Social media analytics API
- **Platforms**: Facebook, Instagram, Twitter, YouTube
- **Levels**: Profile and Post metrics
- **Asset Keys**: `sprout_social_raw/*`
- **Component**: `SproutSocialComponent`

### 3. **WordPress** (MySQL via SSH)
- **Source**: WordPress website database
- **Tables**: posts, users, comments
- **Asset Keys**: `wordpress_raw/*`
- **Component**: `WordPressComponent`

### 4. **Emplifi** (API)
- **Source**: Social media analytics API
- **Profiles**: profile_123, profile_456, profile_789
- **Asset Keys**: `emplifi_raw/*`
- **Component**: `EmplifiComponent`

## dbt Transformations

### Staging Models
- `stg_sailthru_campaigns` - Cleans and standardizes email campaign data
- `stg_social_posts` - Unions all social media posts across platforms
- `stg_wordpress_posts` - Filters and standardizes blog posts

### Mart Models (Business Logic)
- `email_campaign_performance` - Campaign metrics with open/click rates
- `social_media_engagement` - Platform-level engagement analytics
- `content_performance` - Unified view of top-performing content across all channels

## Asset Dependencies

The pipeline establishes proper dependencies between raw data, staging models, and marts:

```
sailthru_raw/campaigns → stg_sailthru_campaigns → email_campaign_performance

sprout_social_raw/* → stg_social_posts → social_media_engagement
                                        → content_performance

wordpress_raw/posts → stg_wordpress_posts → content_performance
```

## Demo Mode

All components support `demo_mode: true` which:
- **dlt components**: Generate mock data locally without API credentials
- **dbt models**: Use DuckDB instead of BigQuery for local development

To run in production mode:
1. Set `demo_mode: false` in component YAMLs
2. Provide real API credentials
3. Configure BigQuery connection in dbt profiles

## Getting Started

### Installing dependencies

**Option 1: uv (recommended)**

Ensure [`uv`](https://docs.astral.sh/uv/) is installed following their [official documentation](https://docs.astral.sh/uv/getting-started/installation/).

Create a virtual environment, and install the required dependencies using _sync_:

```bash
uv sync
```

Then, activate the virtual environment:

| OS | Command |
| --- | --- |
| MacOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

**Option 2: pip**

Install the python dependencies with [pip](https://pypi.org/project/pip/):

```bash
python3 -m venv .venv
```

Then activate the virtual environment:

| OS | Command |
| --- | --- |
| MacOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

Install the required dependencies:

```bash
pip install -e ".[dev]"
```

### Running the Project

#### Validate Definitions
```bash
uv run dg check defs
```

#### List All Assets
```bash
uv run dg list defs
```

#### Start Dagster UI
```bash
uv run dg dev
```

Then open http://localhost:3000 to view the asset graph and materialize assets.

## Project Structure

```
rest-api-dlt-bigquery-demo/
├── src/rest_api_dlt_bigquery_demo/
│   ├── components/
│   │   ├── sailthru_s3_component.py
│   │   ├── sprout_social_component.py
│   │   ├── word_press_component.py
│   │   └── emplifi_component.py
│   ├── defs/
│   │   ├── sailthru_sync/
│   │   ├── sprout_social_sync/
│   │   ├── wordpress_sync/
│   │   ├── emplifi_sync/
│   │   └── analytics_dbt/
│   └── definitions.py
├── analytics_dbt/
│   ├── models/
│   │   ├── staging/
│   │   │   ├── sources.yml
│   │   │   ├── stg_sailthru_campaigns.sql
│   │   │   ├── stg_social_posts.sql
│   │   │   └── stg_wordpress_posts.sql
│   │   └── marts/
│   │       ├── email_campaign_performance.sql
│   │       ├── social_media_engagement.sql
│   │       └── content_performance.sql
│   ├── dbt_project.yml
│   └── profiles.yml
└── pyproject.toml
```

## Key Features

✅ **Multiple Data Sources**: S3, REST APIs, MySQL databases
✅ **dlt Integration**: Modern data loading with dlt
✅ **dbt Transformations**: Staging and mart layers
✅ **Demo Mode**: Fully functional without external credentials
✅ **Proper Dependencies**: Asset lineage from raw → staging → marts
✅ **Production Ready**: Switch to real credentials for production use

## Technologies Used

- **Dagster**: Orchestration and asset management
- **dlt**: Data ingestion from APIs and files
- **dbt**: SQL-based transformations
- **BigQuery**: Production data warehouse
- **DuckDB**: Local demo database
- **Python**: Custom component logic

## Learn More

To learn more about Dagster and the technologies used:

- [Dagster Documentation](https://docs.dagster.io/)
- [Dagster University](https://courses.dagster.io/)
- [dlt Documentation](https://dlthub.com/docs/)
- [dbt Documentation](https://docs.getdbt.com/)
- [Dagster Slack Community](https://dagster.io/slack)
