import dagster as dg
import dlt
from typing import List
import pandas as pd

class SailthruS3Component(dg.Component, dg.Model, dg.Resolvable):
    """Ingests Sailthru files from S3, transforms them, and loads into BigQuery.

    This component reads files dropped by Sailthru into an S3 bucket, selects/escapes columns,
    and loads the data into BigQuery tables. Supports demo mode for local testing.
    """

    # S3 configuration
    s3_bucket: str
    s3_folder_prefix: str
    aws_access_key_id: str = ""
    aws_secret_access_key: str = ""

    # BigQuery configuration
    bigquery_project: str
    bigquery_dataset: str

    # Tables to sync
    tables: List[str]

    # Demo mode flag
    demo_mode: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build asset definitions for Sailthru S3 to BigQuery sync."""

        def create_sailthru_asset(table_name: str, component: "SailthruS3Component"):
            """Factory function to create asset for each table."""

            @dg.asset(
                key=dg.AssetKey(["sailthru_raw", table_name]),
                kinds={"dlt", "s3", "bigquery"},
                metadata={
                    "source": "sailthru_s3",
                    "destination": "bigquery",
                    "table": table_name,
                },
            )
            def sailthru_table_asset(context: dg.AssetExecutionContext) -> None:
                """Ingest Sailthru data from S3 and load to BigQuery."""

                if component.demo_mode:
                    # Demo mode: Create mock data locally
                    context.log.info(f"Demo mode: Creating mock data for {table_name}")

                    # Create sample data
                    mock_data = pd.DataFrame({
                        "id": range(1, 101),
                        "email": [f"user{i}@example.com" for i in range(1, 101)],
                        "campaign_id": [f"campaign_{i%10}" for i in range(1, 101)],
                        "sent_at": pd.date_range("2025-01-01", periods=100, freq="h"),
                        "status": ["sent"] * 50 + ["opened"] * 30 + ["clicked"] * 20,
                    })

                    context.log.info(f"Created {len(mock_data)} mock records for {table_name}")

                else:
                    # Production mode: Real S3 to BigQuery pipeline using dlt
                    context.log.info(f"Production mode: Syncing {table_name} from S3 to BigQuery")

                    # Configure dlt pipeline
                    pipeline = dlt.pipeline(
                        pipeline_name=f"sailthru_{table_name}",
                        destination=dlt.destinations.bigquery(
                            project=component.bigquery_project,
                            dataset=component.bigquery_dataset,
                        ),
                        dataset_name="sailthru_raw",
                    )

                    # Define S3 source
                    @dlt.resource(name=table_name)
                    def s3_source():
                        import boto3

                        # Initialize S3 client
                        s3_client = boto3.client(
                            's3',
                            aws_access_key_id=component.aws_access_key_id,
                            aws_secret_access_key=component.aws_secret_access_key,
                        )

                        # List files in S3 bucket
                        response = s3_client.list_objects_v2(
                            Bucket=component.s3_bucket,
                            Prefix=f"{component.s3_folder_prefix}/{table_name}/",
                        )

                        # Process each file
                        for obj in response.get('Contents', []):
                            key = obj['Key']
                            context.log.info(f"Processing S3 file: {key}")

                            # Download file
                            file_obj = s3_client.get_object(Bucket=component.s3_bucket, Key=key)

                            # Read CSV (adjust based on actual file format)
                            df = pd.read_csv(file_obj['Body'])

                            # Select and escape columns as needed
                            # (adjust column selection based on actual schema)
                            for _, row in df.iterrows():
                                yield row.to_dict()

                    # Run the pipeline
                    load_info = pipeline.run(s3_source())
                    context.log.info(f"Loaded {load_info}")

            return sailthru_table_asset

        assets = [create_sailthru_asset(table_name, self) for table_name in self.tables]

        return dg.Definitions(assets=assets)
