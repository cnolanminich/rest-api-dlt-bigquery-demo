import dagster as dg
import dlt
from typing import List, Literal
import pandas as pd
import requests

class SproutSocialComponent(dg.Component, dg.Model, dg.Resolvable):
    """Ingests social media data from Sprout Social API into BigQuery.

    Pulls data from multiple social media platforms (Facebook, Instagram, TikTok, Youtube, Twitter)
    at both profile and post levels using the Sprout Social API.
    """

    # API configuration
    api_token: str = ""
    api_base_url: str = "https://api.sproutsocial.com/v1"

    # BigQuery configuration
    bigquery_project: str
    bigquery_dataset: str

    # Platforms to sync
    platforms: List[Literal["facebook", "instagram", "tiktok", "youtube", "twitter"]]

    # Levels to sync (profile, post, or both)
    levels: List[Literal["profile", "post"]]

    # Demo mode flag
    demo_mode: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build asset definitions for Sprout Social API sync."""

        def create_sprout_asset(platform: str, level: str, component: "SproutSocialComponent"):
            """Factory function to create asset for each platform/level combination."""

            @dg.asset(
                key=dg.AssetKey(["sprout_social_raw", f"{platform}_{level}"]),
                kinds={"dlt", "api", "bigquery"},
                metadata={
                    "source": "sprout_social_api",
                    "platform": platform,
                    "level": level,
                    "destination": "bigquery",
                },
            )
            def sprout_social_asset(context: dg.AssetExecutionContext) -> None:
                """Ingest Sprout Social data from API and load to BigQuery."""

                if component.demo_mode:
                    # Demo mode: Create mock social media data
                    context.log.info(f"Demo mode: Creating mock {platform} {level} data")

                    if level == "profile":
                        # Mock profile-level data
                        mock_data = pd.DataFrame({
                            "profile_id": [f"{platform}_profile_{i}" for i in range(1, 6)],
                            "profile_name": [f"{platform.capitalize()} Profile {i}" for i in range(1, 6)],
                            "followers": [1000 * i for i in range(1, 6)],
                            "total_posts": [100 * i for i in range(1, 6)],
                            "engagement_rate": [0.05 * i for i in range(1, 6)],
                            "last_updated": pd.Timestamp.now(),
                        })
                    else:  # post level
                        # Mock post-level data
                        mock_data = pd.DataFrame({
                            "post_id": [f"{platform}_post_{i}" for i in range(1, 51)],
                            "profile_id": [f"{platform}_profile_{i%5 + 1}" for i in range(1, 51)],
                            "post_text": [f"Sample {platform} post {i}" for i in range(1, 51)],
                            "posted_at": pd.date_range("2025-01-01", periods=50, freq="12h"),
                            "likes": [(i * 10) for i in range(1, 51)],
                            "comments": [(i * 2) for i in range(1, 51)],
                            "shares": [i for i in range(1, 51)],
                            "impressions": [(i * 100) for i in range(1, 51)],
                        })

                    context.log.info(f"Created {len(mock_data)} mock records for {platform} {level}")

                else:
                    # Production mode: Real Sprout Social API to BigQuery pipeline using dlt
                    context.log.info(f"Production mode: Syncing {platform} {level} data from Sprout Social API")

                    # Configure dlt pipeline
                    pipeline = dlt.pipeline(
                        pipeline_name=f"sprout_social_{platform}_{level}",
                        destination=dlt.destinations.bigquery(
                            project=component.bigquery_project,
                            dataset=component.bigquery_dataset,
                        ),
                        dataset_name="sprout_social_raw",
                    )

                    # Define API source
                    @dlt.resource(name=f"{platform}_{level}")
                    def sprout_api_source():
                        """Fetch data from Sprout Social API."""

                        headers = {
                            "Authorization": f"Bearer {component.api_token}",
                            "Content-Type": "application/json",
                        }

                        # Construct API endpoint based on platform and level
                        if level == "profile":
                            endpoint = f"{component.api_base_url}/metadata/profiles"
                            params = {"platform": platform}
                        else:  # post level
                            endpoint = f"{component.api_base_url}/analytics/posts"
                            params = {"platform": platform, "page": 1, "per_page": 100}

                        # Paginated API calls
                        has_more = True
                        page = 1

                        while has_more:
                            params["page"] = page
                            context.log.info(f"Fetching {platform} {level} data - page {page}")

                            response = requests.get(endpoint, headers=headers, params=params)
                            response.raise_for_status()

                            data = response.json()

                            # Yield each record
                            for record in data.get("data", []):
                                yield record

                            # Check if there are more pages
                            has_more = data.get("has_more", False)
                            page += 1

                    # Run the pipeline
                    load_info = pipeline.run(sprout_api_source())
                    context.log.info(f"Loaded {load_info}")

            return sprout_social_asset

        assets = []

        # Create assets for each platform/level combination
        for platform in self.platforms:
            for level in self.levels:
                assets.append(create_sprout_asset(platform, level, self))

        return dg.Definitions(assets=assets)
