"""Keep Citi Bike's NYC monthly ZIPs intact in MinIO."""

import logging
import os
import tempfile
import zipfile
from datetime import datetime, timedelta, timezone

from airflow.sdk import PokeReturnValue, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.interval import CronDataIntervalTimetable


def public_s3():
    import boto3
    from botocore import UNSIGNED
    from botocore.config import Config

    return boto3.client("s3", region_name="us-east-1",
                        config=Config(signature_version=UNSIGNED, read_timeout=90))


def monthly_archive(interval_start):
    month = interval_start.astimezone(timezone.utc)
    return {
        "key": f"{month:%Y%m}-citibike-tripdata.zip",
        "prefix": f"raw/trips/year={month:%Y}/month={month:%m}",
    }


@dag(
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=5)},
    tags=["citibike", "raw"],
)
def citibike_trips_raw():
    @task.sensor(mode="reschedule", poke_interval=6 * 3600, timeout=21 * 86400)
    def wait_for_archive():
        from botocore.exceptions import ClientError

        context = get_current_context()
        interval_start = context.get("data_interval_start")
        interval_end = context.get("data_interval_end")
        if interval_start is None or interval_end is None:
            raise AirflowFailException(
                "This DAG requires a monthly data interval. Use Airflow Backfill "
                "and select the logical date of the month to load."
            )

        item = monthly_archive(interval_start)
        try:
            info = public_s3().head_object(Bucket="tripdata", Key=item["key"])
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                raise
            current_month_start = datetime.now(timezone.utc).replace(
                day=1, hour=0, minute=0, second=0, microsecond=0
            )
            if interval_end != current_month_start:
                raise AirflowFailException(
                    f"{item['key']} was not found in the public tripdata bucket. "
                    "Only the most recently completed UTC month waits for publication."
                ) from error
            logging.info("Citi Bike has not published %s yet", item["key"])
            return PokeReturnValue(is_done=False)
        return PokeReturnValue(
            is_done=True,
            xcom_value={**item, "size": info["ContentLength"], "etag": info["ETag"].strip('"')},
        )

    @task(execution_timeout=timedelta(hours=2))
    def download_month(item):
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook
        from botocore.exceptions import ClientError
        from boto3.s3.transfer import TransferConfig

        source = public_s3()
        target = S3Hook(aws_conn_id="minio").get_conn()
        bucket = os.environ["MINIO_BUCKET"]
        prefix, name, etag = item["prefix"], item["key"], item["etag"]
        for key in (f"{prefix}/{name}", f"{prefix}/revision={etag}/{name}"):
            try:
                info = target.head_object(Bucket=bucket, Key=key)
            except ClientError as error:
                if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                    raise
                break
            if info["Metadata"].get("source_etag") == etag:
                if info["ContentLength"] != item["size"]:
                    raise ValueError(f"Unexpected size in MinIO: {key}")
                logging.info("Already stored: %s", key)
                return key
        else:
            raise ValueError(f"Conflicting revision for {name}")
        config = TransferConfig(max_concurrency=4)
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, item["key"])
            source.download_file("tripdata", item["key"], path, Config=config)
            current = source.head_object(Bucket="tripdata", Key=item["key"])
            if os.path.getsize(path) != item["size"] or current["ETag"].strip('"') != item["etag"]:
                raise ValueError("Archive changed during download")
            with zipfile.ZipFile(path) as archive:
                if not any(n.lower().endswith(".csv") for n in archive.namelist()) or archive.testzip():
                    raise ValueError("Missing CSV or failed ZIP CRC")
            metadata = {
                "source": "citibike", "source_etag": item["etag"],
                "source_size": str(item["size"]), "dag_run_id": get_current_context()["run_id"],
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            }
            target.upload_file(path, bucket, key, Config=config,
                               ExtraArgs={"Metadata": metadata, "ContentType": "application/zip"})
            if target.head_object(Bucket=bucket, Key=key)["ContentLength"] != item["size"]:
                raise ValueError(f"Incomplete upload: {key}")
            logging.info("Stored %s (%d bytes)", key, item["size"])
            return key

    @task(execution_timeout=timedelta(hours=2))
    def publish_month(key):
        from contextlib import closing

        from citibike_analytics import ClickHouse, ingest_month, minio_client, postgres_connection

        month = get_current_context()["data_interval_start"].strftime("%Y-%m")
        with closing(postgres_connection()) as connection, closing(ClickHouse()) as ch:
            ingest_month(connection, ch, minio_client(), os.environ["MINIO_BUCKET"], month, key)

    publish_month(download_month(wait_for_archive()))


citibike_trips_raw()
