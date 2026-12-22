"""Archive NYC Citi Bike trips and publish them to the analytical databases."""

import logging
import os
import tempfile
import zipfile
from contextlib import closing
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


def monthly_archive(month):
    return {
        "key": f"{month:%Y%m}-citibike-tripdata.zip",
        "prefix": f"raw/trips/year={month:%Y}/month={month:%m}",
    }


def store_archive(source, target, bucket, item, run_id):
    from boto3.s3.transfer import TransferConfig
    from botocore.exceptions import ClientError

    prefix, name, etag = item["prefix"], item["key"], item["etag"]
    source_key = item["source_key"]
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
        source.download_file("tripdata", source_key, path, Config=config)
        current = source.head_object(Bucket="tripdata", Key=source_key)
        if os.path.getsize(path) != item["size"] or current["ETag"].strip('"') != item["etag"]:
            raise ValueError("Archive changed during download")
        with zipfile.ZipFile(path) as archive:
            if not any(n.lower().endswith(".csv") for n in archive.namelist()) or archive.testzip():
                raise ValueError("Missing CSV or failed ZIP CRC")
        metadata = {
            "source": "citibike", "source_etag": item["etag"],
            "source_size": str(item["size"]), "dag_run_id": run_id,
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        }
        target.upload_file(path, bucket, key, Config=config,
                           ExtraArgs={"Metadata": metadata, "ContentType": "application/zip"})
        if target.head_object(Bucket=bucket, Key=key)["ContentLength"] != item["size"]:
            raise ValueError(f"Incomplete upload: {key}")
        logging.info("Stored %s (%d bytes)", key, item["size"])
        return key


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

        item = monthly_archive(interval_start.astimezone(timezone.utc))
        name = item["key"]
        with closing(public_s3()) as source:
            for source_key in (name, name.removesuffix(".zip") + ".csv.zip"):
                try:
                    info = source.head_object(Bucket="tripdata", Key=source_key)
                except ClientError as error:
                    if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                        raise
                else:
                    return PokeReturnValue(
                        is_done=True,
                        xcom_value={**item, "source_key": source_key,
                                    "size": info["ContentLength"], "etag": info["ETag"].strip('"')},
                    )

        current_month_start = datetime.now(timezone.utc).replace(
            day=1, hour=0, minute=0, second=0, microsecond=0
        )
        if interval_end != current_month_start:
            raise AirflowFailException(
                f"No official monthly NYC ZIP for {interval_start:%Y-%m}. "
                "Only the most recently completed UTC month waits for publication."
            )
        logging.info("Citi Bike has not published %s yet", name)
        return PokeReturnValue(is_done=False)

    @task(execution_timeout=timedelta(hours=2))
    def download_month(item):
        from citibike_analytics import minio_client

        with closing(public_s3()) as source, closing(minio_client()) as target:
            return store_archive(source, target, os.environ["MINIO_BUCKET"],
                                 item, get_current_context()["run_id"])

    @task(execution_timeout=timedelta(hours=2))
    def load_postgres(key, item):
        from citibike_analytics import minio_client, postgres_connection
        from citibike_staging import stage_month

        month = get_current_context()["data_interval_start"].astimezone(timezone.utc).strftime("%Y-%m")
        with closing(minio_client()) as client, closing(postgres_connection()) as connection:
            return stage_month(connection, client, os.environ["MINIO_BUCKET"], month, key,
                               expected_source_etag=item["etag"])

    @task(execution_timeout=timedelta(hours=2))
    def publish_month(batch_id):
        from citibike_analytics import publish_staged_batches

        publish_staged_batches([batch_id])

    item = wait_for_archive()
    key = download_month(item)
    publish_month(load_postgres(key, item))


citibike_trips_raw()
