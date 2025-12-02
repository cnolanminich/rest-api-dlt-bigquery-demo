import dagster as dg
import dlt
from typing import List
import pandas as pd
import subprocess
import io

class WordPressComponent(dg.Component, dg.Model, dg.Resolvable):
    """Ingests WordPress metadata from MySQL database via SSH connection into BigQuery.

    Connects to WordPress MySQL database using SSH tunnel, extracts metadata using
    WordPress CLI commands, and loads into BigQuery.
    """

    # SSH configuration
    ssh_host: str = ""
    ssh_port: int = 22
    ssh_username: str = ""
    ssh_key_path: str = ""

    # MySQL configuration
    mysql_host: str = "localhost"
    mysql_port: int = 3306
    mysql_database: str = "wordpress"
    mysql_user: str = "wordpress"
    mysql_password: str = ""

    # BigQuery configuration
    bigquery_project: str
    bigquery_dataset: str

    # WordPress tables to sync
    tables: List[str]

    # Demo mode flag
    demo_mode: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build asset definitions for WordPress MySQL to BigQuery sync."""

        def create_wordpress_asset(table_name: str, component: "WordPressComponent"):
            """Factory function to create asset for each WordPress table."""

            @dg.asset(
                key=dg.AssetKey(["wordpress_raw", table_name]),
                kinds={"dlt", "mysql", "bigquery"},
                metadata={
                    "source": "wordpress_mysql",
                    "destination": "bigquery",
                    "table": table_name,
                },
            )
            def wordpress_table_asset(context: dg.AssetExecutionContext) -> None:
                """Ingest WordPress table data from MySQL and load to BigQuery."""

                if component.demo_mode:
                    # Demo mode: Create mock WordPress data
                    context.log.info(f"Demo mode: Creating mock WordPress {table_name} data")

                    if table_name == "posts":
                        mock_data = pd.DataFrame({
                            "ID": range(1, 51),
                            "post_author": [1] * 50,
                            "post_date": pd.date_range("2024-01-01", periods=50, freq="d"),
                            "post_title": [f"Blog Post {i}" for i in range(1, 51)],
                            "post_status": ["publish"] * 40 + ["draft"] * 10,
                            "post_type": ["post"] * 50,
                            "comment_count": [(i % 20) for i in range(1, 51)],
                        })
                    elif table_name == "users":
                        mock_data = pd.DataFrame({
                            "ID": range(1, 11),
                            "user_login": [f"user{i}" for i in range(1, 11)],
                            "user_email": [f"user{i}@example.com" for i in range(1, 11)],
                            "user_registered": pd.date_range("2023-01-01", periods=10, freq="30d"),
                            "display_name": [f"User {i}" for i in range(1, 11)],
                        })
                    elif table_name == "comments":
                        mock_data = pd.DataFrame({
                            "comment_ID": range(1, 201),
                            "comment_post_ID": [(i % 50) + 1 for i in range(1, 201)],
                            "comment_author": [f"Commenter {i}" for i in range(1, 201)],
                            "comment_date": pd.date_range("2024-01-01", periods=200, freq="6h"),
                            "comment_content": [f"Great post! Comment {i}" for i in range(1, 201)],
                            "comment_approved": ["1"] * 180 + ["0"] * 20,
                        })
                    else:
                        mock_data = pd.DataFrame({
                            "id": range(1, 21),
                            "data": [f"Mock data {i}" for i in range(1, 21)],
                        })

                    context.log.info(f"Created {len(mock_data)} mock records for {table_name}")

                else:
                    # Production mode: Real WordPress MySQL to BigQuery pipeline using dlt
                    context.log.info(f"Production mode: Syncing {table_name} from WordPress MySQL")

                    # Configure dlt pipeline
                    pipeline = dlt.pipeline(
                        pipeline_name=f"wordpress_{table_name}",
                        destination=dlt.destinations.bigquery(
                            project=component.bigquery_project,
                            dataset=component.bigquery_dataset,
                        ),
                        dataset_name="wordpress_raw",
                    )

                    # Define WordPress MySQL source
                    @dlt.resource(name=table_name)
                    def wordpress_mysql_source():
                        """Extract data from WordPress MySQL via SSH."""
                        import paramiko
                        import pymysql
                        from sshtunnel import SSHTunnelForwarder

                        # Set up SSH tunnel
                        tunnel = SSHTunnelForwarder(
                            (component.ssh_host, component.ssh_port),
                            ssh_username=component.ssh_username,
                            ssh_pkey=component.ssh_key_path,
                            remote_bind_address=(component.mysql_host, component.mysql_port),
                        )

                        tunnel.start()
                        context.log.info(f"SSH tunnel established to {component.ssh_host}")

                        try:
                            # Connect to MySQL through the tunnel
                            connection = pymysql.connect(
                                host='127.0.0.1',
                                port=tunnel.local_bind_port,
                                user=component.mysql_user,
                                password=component.mysql_password,
                                database=component.mysql_database,
                                cursorclass=pymysql.cursors.DictCursor,
                            )

                            with connection.cursor() as cursor:
                                # Query the WordPress table
                                sql = f"SELECT * FROM {table_name}"
                                cursor.execute(sql)

                                # Yield each row
                                for row in cursor.fetchall():
                                    yield row

                            connection.close()
                        finally:
                            tunnel.stop()
                            context.log.info("SSH tunnel closed")

                    # Run the pipeline
                    load_info = pipeline.run(wordpress_mysql_source())
                    context.log.info(f"Loaded {load_info}")

            return wordpress_table_asset

        assets = [create_wordpress_asset(table_name, self) for table_name in self.tables]

        return dg.Definitions(assets=assets)
