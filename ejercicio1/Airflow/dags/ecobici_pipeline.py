from __future__ import annotations

import io
from datetime import datetime, timezone

from airflow.sdk import dag, task

GBFS_DISCOVERY_URL = "https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json"
BRONZE_BUCKET = "bck-bronze"

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minio"
MINIO_SECRET_KEY = "minio1234"

TRINO_HOST = "coordinator"
TRINO_PORT = 8080
TRINO_USER = "root"
TRINO_CATALOG = "bronze"
TRINO_SCHEMA = "ecobici"
TRINO_TABLE = "tbl_station_status"


def _s3():
    import boto3  
    from botocore.client import Config 

    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


@dag(
    dag_id="ecobici_station_status_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="*/30 * * * *",
    catchup=False,
    tags=["adicional", "ecobici"],
)
def ecobici_station_status_pipeline():

    @task()
    def fetch_process_and_append():
        import requests
        import polars as pl

        s3 = _s3()
        now = datetime.now(timezone.utc)

        headers = {"User-Agent": "Mozilla/5.0"}

        # ── Fetch dinámico ─────────────────────────────────────────
        feeds_resp = requests.get(GBFS_DISCOVERY_URL, headers=headers, timeout=15)
        feeds_resp.raise_for_status()
        feeds = feeds_resp.json()

        station_status_url = next(
            f["url"]
            for f in feeds["data"]["en"]["feeds"]
            if f["name"] == "station_status"
        )

        print(f"[URL] station_status={station_status_url}")

        resp = requests.get(station_status_url, headers=headers, timeout=15)
        resp.raise_for_status()
        payload = resp.json()

        stations = payload["data"]["stations"]

        fetched_at = datetime.fromtimestamp(
            payload["last_updated"], tz=timezone.utc
        ).replace(tzinfo=None)

        print(f"[FETCH] {len(stations)} estaciones")

        # ── Transformación ─────────────────────────────────────────
        df = pl.DataFrame(stations)

        df = df.with_columns([
            pl.col("station_id").cast(pl.Utf8).str.strip_chars(),
            pl.col("num_bikes_available").cast(pl.Int32, strict=False),
            pl.col("num_docks_available").cast(pl.Int32, strict=False),
            pl.col("is_installed").cast(pl.Boolean, strict=False),
            pl.col("is_renting").cast(pl.Boolean, strict=False),
            pl.col("is_returning").cast(pl.Boolean, strict=False),

            pl.from_epoch("last_reported", time_unit="s")
              .dt.replace_time_zone(None)
              .alias("last_reported_ts"),

            pl.lit(fetched_at).alias("ingestion_ts"),

            pl.lit(now.year).cast(pl.Int32).alias("year"),
            pl.lit(now.month).cast(pl.Int32).alias("month"),
            pl.lit(now.day).cast(pl.Int32).alias("day"),
        ])

        df = df.unique(subset=["station_id", "ingestion_ts"])
        df = df.filter(
            pl.col("station_id").is_not_null() &
            (pl.col("station_id") != "")
        )

        df = df.select([
            "station_id",
            "num_bikes_available",
            "num_docks_available",
            "is_installed",
            "is_renting",
            "is_returning",
            "last_reported_ts",
            "ingestion_ts",
            "year",
            "month",
            "day",
        ])

        print(f"[CLEAN] {len(df)} filas")

        # ── Guardado ───────────────────────────────────────────────
        s3_key = (
            f"ecobici/station_status/"
            f"year={now.year}/month={now.month:02d}/day={now.day:02d}/data.parquet"
        )

        try:
            obj = s3.get_object(Bucket=BRONZE_BUCKET, Key=s3_key)
            existing_df = pl.read_parquet(io.BytesIO(obj["Body"].read()))
            df = pl.concat([existing_df, df], how="diagonal")
            print(f"[APPEND] {len(df)} filas")
        except Exception:
            print("[APPEND] Primera carga")

        buf = io.BytesIO()
        df.write_parquet(buf)
        buf.seek(0)

        s3.put_object(
            Bucket=BRONZE_BUCKET,
            Key=s3_key,
            Body=buf.getvalue(),
        )

        print(f"[SAVE] s3://{BRONZE_BUCKET}/{s3_key}")

    @task()
    def register_trino():
        import trino
        conn = trino.dbapi.connect(
            host=TRINO_HOST,
            port=TRINO_PORT,
            user=TRINO_USER,
            catalog=TRINO_CATALOG,
        )
        cur = conn.cursor()

        cur.execute(
            f"CREATE SCHEMA IF NOT EXISTS {TRINO_CATALOG}.{TRINO_SCHEMA} "
            f"WITH (location = 's3a://{BRONZE_BUCKET}/ecobici/station_status/')"
        )

        cur.execute(f"""
            CREATE TABLE IF NOT EXISTS {TRINO_CATALOG}.{TRINO_SCHEMA}.{TRINO_TABLE} (
                station_id              VARCHAR,
                num_bikes_available     INTEGER,
                num_docks_available     INTEGER,
                is_installed            BOOLEAN,
                is_renting              BOOLEAN,
                is_returning            BOOLEAN,
                last_reported_ts        TIMESTAMP(3),
                ingestion_ts            TIMESTAMP(3),
                year                    INTEGER,
                month                   INTEGER,
                day                     INTEGER
            )
            WITH (
                external_location = 's3a://{BRONZE_BUCKET}/ecobici/station_status/',
                format = 'PARQUET',
                partitioned_by = ARRAY['year', 'month', 'day']
            )
        """)

        cur.execute(
            f"CALL {TRINO_CATALOG}.system.sync_partition_metadata("
            f"'{TRINO_SCHEMA}', '{TRINO_TABLE}', 'FULL')"
        )

        print("[TRINO] tabla lista")

        cur.close()
        conn.close()

    fetch_process_and_append() >> register_trino()


ecobici_station_status_pipeline()