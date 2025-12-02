import dagster as dg
import dlt
from typing import List
import pandas as pd
import requests
from datetime import datetime, timedelta

class EmplifiComponent(dg.Component, dg.Model, dg.Resolvable):
    """Ingests social media analytics data from Emplifi API into BigQuery.

    Pulls date-based and profile-based analytics from Emplifi API with token authentication.
    """

    # API configuration
    api_token: str = ""
    api_base_url: str = "https://api.emplifi.io/v1"

    # BigQuery configuration
    bigquery_project: str
    bigquery_dataset: str

    # Profiles to sync
    profiles: List[str]

    # Date range for syncing (days back from today)
    days_back: int = 30

    # Demo mode flag
    demo_mode: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build asset definitions for Emplifi API sync."""

        def create_emplifi_asset(profile_id: str, component: "EmplifiComponent"):
            """Factory function to create asset for each profile."""

            @dg.asset(
                key=dg.AssetKey(["emplifi_raw", profile_id]),
                kinds={"dlt", "api", "bigquery"},
                metadata={
                    "source": "emplifi_api",
                    "profile": profile_id,
                    "destination": "bigquery",
                },
            )
            def emplifi_profile_asset(context: dg.AssetExecutionContext) -> None:
                """Ingest Emplifi analytics data from API and load to BigQuery."""

                if component.demo_mode:
                    # Demo mode: Create mock analytics data
                    context.log.info(f"Demo mode: Creating mock Emplifi data for profile {profile_id}")

                    # Create date range for mock data
                    end_date = datetime.now()
                    start_date = end_date - timedelta(days=component.days_back)
                    date_range = pd.date_range(start_date, end_date, freq='d')

                    # Mock profile analytics data
                    mock_data = pd.DataFrame({
                        "profile_id": [profile_id] * len(date_range),
                        "date": date_range,
                        "impressions": [1000 + (i * 50) for i in range(len(date_range))],
                        "reach": [800 + (i * 40) for i in range(len(date_range))],
                        "engagement": [100 + (i * 5) for i in range(len(date_range))],
                        "followers": [5000 + (i * 10) for i in range(len(date_range))],
                        "posts_count": [(i % 5) for i in range(len(date_range))],
                        "likes": [200 + (i * 10) for i in range(len(date_range))],
                        "comments": [50 + (i * 2) for i in range(len(date_range))],
                        "shares": [30 + i for i in range(len(date_range))],
                    })

                    context.log.info(f"Created {len(mock_data)} mock records for profile {profile_id}")

                else:
                    # Production mode: Real Emplifi API to BigQuery pipeline using dlt
                    context.log.info(f"Production mode: Syncing profile {profile_id} from Emplifi API")

                    # Configure dlt pipeline
                    pipeline = dlt.pipeline(
                        pipeline_name=f"emplifi_{profile_id}",
                        destination=dlt.destinations.bigquery(
                            project=component.bigquery_project,
                            dataset=component.bigquery_dataset,
                        ),
                        dataset_name="emplifi_raw",
                    )

                    # Define API source
                    @dlt.resource(name=profile_id)
                    def emplifi_api_source():
                        """Fetch data from Emplifi API."""

                        headers = {
                            "Authorization": f"Bearer {component.api_token}",
                            "Content-Type": "application/json",
                        }

                        # Calculate date range
                        end_date = datetime.now()
                        start_date = end_date - timedelta(days=component.days_back)

                        # Construct API endpoint
                        endpoint = f"{component.api_base_url}/analytics/profiles/{profile_id}/metrics"

                        params = {
                            "start_date": start_date.strftime("%Y-%m-%d"),
                            "end_date": end_date.strftime("%Y-%m-%d"),
                            "metrics": "impressions,reach,engagement,followers,posts,likes,comments,shares",
                        }

                        context.log.info(f"Fetching Emplifi data for profile {profile_id} from {start_date} to {end_date}")

                        # Make API request
                        response = requests.get(endpoint, headers=headers, params=params)
                        response.raise_for_status()

                        data = response.json()

                        # Yield each daily record
                        for record in data.get("data", []):
                            yield record

                    # Run the pipeline
                    load_info = pipeline.run(emplifi_api_source())
                    context.log.info(f"Loaded {load_info}")

            return emplifi_profile_asset

        assets = [create_emplifi_asset(profile_id, self) for profile_id in self.profiles]

        return dg.Definitions(assets=assets)
