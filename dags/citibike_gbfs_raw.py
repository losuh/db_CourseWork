"""Poll live Citi Bike feeds. Never backdate a live response to a missed run."""

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

from airflow.sdk import dag, get_current_context, task

CATALOG = "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json"
FEED_COLLECTIONS = {
    "station_information": "stations",
    "station_status": "stations",
    "system_regions": "regions",
    "vehicle_types": "vehicle_types",
}


def object_key(feed, observed):
    slot = observed.replace(minute=observed.minute // 15 * 15)
    prefix = f"raw/gbfs/{feed}"
    if feed != "station_status":
        slot = slot.replace(hour=0, minute=0)
    else:
        # A legacy snapshot in the same slot has no per-type availability.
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
        return {f["name"]: f["url"] for f in feeds if f["name"] in FEED_COLLECTIONS}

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
        entries = payload["data"][FEED_COLLECTIONS[feed]]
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
    def publish_snapshots(collected):
        from citibike_analytics import publish_gbfs_keys

        publish_gbfs_keys(list(collected.items()))

    urls = discover_feeds()
    collected = {feed: collect.override(task_id=feed)(feed, urls) for feed in FEED_COLLECTIONS}
    publish_snapshots(collected)


citibike_gbfs_raw()
