"""Poll live Citi Bike feeds. Never backdate a live response to a missed run."""

import json
import logging
import os
from contextlib import closing
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

from airflow.sdk import dag, get_current_context, task

from citibike_staging import GBFS_COLLECTIONS

CATALOG = "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json"


def object_key(feed, observed):
    slot = observed.replace(minute=observed.minute // 15 * 15)
    prefix = f"raw/gbfs/{feed}"
    if feed != "station_status":
        slot = slot.replace(hour=0, minute=0)
    else:
        # Keep the existing key layout for GBFS 2.3 status snapshots.
        prefix += "/version=2.3"
    return f"{prefix}/date={slot:%Y-%m-%d}/{slot:%H-%M}-00.json"


@dag(
    schedule="*/15 * * * *",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1),
                  "execution_timeout": timedelta(minutes=2)},
    tags=["citibike", "raw"],
)
def citibike_gbfs_raw():
    @task
    def discover_feeds():
        import requests

        response = requests.get(CATALOG, timeout=(10, 30))
        response.raise_for_status()
        feeds = response.json()["data"]["en"]["feeds"]
        return {f["name"]: f["url"] for f in feeds if f["name"] in GBFS_COLLECTIONS}

    @task
    def collect(feed, urls):
        import requests
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from botocore.exceptions import ClientError

        bucket = os.environ["MINIO_BUCKET"]
        client = S3Hook(aws_conn_id="minio").get_conn()
        key = object_key(feed, datetime.now(timezone.utc))
        try:
            client.head_object(Bucket=bucket, Key=key)
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
        else:
            logging.info("Already stored: %s", key)
            return key

        url = urls[feed]
        parsed = urlparse(url)
        if parsed.scheme != "https" or parsed.hostname not in {"gbfs.lyft.com", "gbfs.citibikenyc.com"}:
            raise ValueError(f"Unexpected feed host for {feed}")
        response = requests.get(url, timeout=(10, 45), allow_redirects=False)
        response.raise_for_status()
        raw = response.content
        observed = datetime.now(timezone.utc)
        payload = json.loads(raw)
        entries = payload["data"][GBFS_COLLECTIONS[feed]]
        if not isinstance(entries, list) or not entries or not payload.get("last_updated"):
            raise ValueError(f"Incomplete {feed} response")

        # A request can cross a quarter-hour boundary. Use the actual receipt time.
        key = object_key(feed, observed)
        client.put_object(
            Bucket=bucket, Key=key, Body=raw, ContentType="application/json", IfNoneMatch="*",
            Metadata={
                "source": "gbfs", "feed": feed,
                "source_last_updated": str(payload["last_updated"]),
                "ingested_at": observed.isoformat(),
                "dag_run_id": get_current_context()["run_id"],
            },
        )
        logging.info("Stored %s (%d entries, %d bytes)", key, len(entries), len(raw))
        return key

    @task
    def load_postgres(collected):
        from citibike_analytics import minio_client, postgres_connection
        from citibike_staging import stage_gbfs

        bucket = os.environ["MINIO_BUCKET"]
        with closing(minio_client()) as client, closing(postgres_connection()) as connection:
            return [stage_gbfs(connection, client, bucket, feed, key) for feed, key in collected.items()]

    @task
    def publish_snapshots(batch_ids):
        from citibike_analytics import publish_staged_batches

        publish_staged_batches(batch_ids)

    urls = discover_feeds()
    collected = {feed: collect.override(task_id=feed)(feed, urls) for feed in GBFS_COLLECTIONS}
    publish_snapshots(load_postgres(collected))


citibike_gbfs_raw()
