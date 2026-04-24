from __future__ import annotations

import io
from datetime import datetime

from airflow.decorators import dag, task

# ── MinIO config ──────────────────────────────────────────────────────────────
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minio"
MINIO_SECRET_KEY = "minio1234"

LANDING_BUCKET = "bck-landing"
BRONZE_BUCKET = "bck-bronze"
CSV_KEY = "data/data_prueba_tecnica.csv"
PARQUET_KEY = "master/data_prueba_tecnica.parquet"
CSV_LOCAL_PATH = "/opt/airflow/data/data_prueba_tecnica.csv"

# ── Trino config ──────────────────────────────────────────────────────────────
TRINO_HOST = "coordinator"
TRINO_PORT = 8080
TRINO_USER = "root"
TRINO_CATALOG = "bronze"
TRINO_SCHEMA = "prueba"
TRINO_TABLE = "tbl_data"


def _s3_client():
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
    dag_id="etl_engineer_challenge",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["challenge", "etl"],
    description="ETL: CSV -> MinIO Landing -> Bronze Parquet -> Trino",
)
def etl_engineer_challenge():

    @task()
    def setup_minio_buckets():
        """Crear los buckets bck-landing y bck-bronze si no existen."""
        s3 = _s3_client()
        existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
        for bucket in [LANDING_BUCKET, BRONZE_BUCKET]:
            if bucket not in existing:
                s3.create_bucket(Bucket=bucket)
                print(f"[OK] Bucket creado: {bucket}")
            else:
                print(f"[OK] Bucket ya existe: {bucket}")

    @task()
    def upload_csv_to_landing():
        """Sube el CSV local a bck-landing/data/."""
        s3 = _s3_client()
        with open(CSV_LOCAL_PATH, "rb") as f:
            s3.put_object(Bucket=LANDING_BUCKET, Key=CSV_KEY, Body=f.read())
        print(f"[OK] CSV subido a s3://{LANDING_BUCKET}/{CSV_KEY}")

    @task()
    def read_process_save_parquet():
        """
        Lee CSV desde MinIO landing.
        Limpia, transforma y agrega con Polars.
        Guarda parquet en bck-bronze/master/.
        """
        import polars as pl

        s3 = _s3_client()

        # ── 3.1  Lectura ──────────────────────────────────────────────────────
        obj = s3.get_object(Bucket=LANDING_BUCKET, Key=CSV_KEY)
        df = pl.read_csv(io.BytesIO(obj["Body"].read()), infer_schema_length=0)
        
        # Strip \r y espacios de nombres de columna (CSV con line endings Windows)
        df = df.rename({col: col.strip() for col in df.columns})
        print(f"[LOAD] Filas raw: {len(df)} | Columnas: {df.columns}")

        # ── 3.2  Limpieza ─────────────────────────────────────────────────────

        # Cast de tipos
        df = df.with_columns(
            pl.col("amount").cast(pl.Float64, strict=False),
            pl.col("created_at").str.to_date(format="%Y-%m-%d", strict=False),
            pl.col("paid_at").str.to_date(format="%Y-%m-%d", strict=False),
        )

        # Normalizar texto: quitar espacios, lowercase
        df = df.with_columns(
            pl.col("name").str.strip_chars().str.to_lowercase(),
            pl.col("status").str.strip_chars().str.to_lowercase(),
            pl.col("company_id").str.strip_chars(),
            pl.col("id").str.strip_chars(),
        )

        # Eliminar duplicados exactos
        before = len(df)
        df = df.unique()
        print(f"[CLEAN] Duplicados eliminados: {before - len(df)}")

        # Separar filas con id nulo (no se pueden identificar)
        df_null_id = df.filter(pl.col("id").is_null())
        df = df.filter(pl.col("id").is_not_null())
        print(f"[CLEAN] Filas con id nulo descartadas: {len(df_null_id)}")

        # Validar status enum conocidos
        valid_status = {"paid", "voided", "pending_payment", "pre_authorized", "refunded"}
        df = df.with_columns(
            pl.when(pl.col("status").is_in(list(valid_status)))
            .then(pl.col("status"))
            .otherwise(pl.lit("unknown"))
            .alias("status")
        )

        # paid_at debe ser nulo para transacciones no pagadas (expected, no se corrige)
        # Pero si status=paid y paid_at es nulo, marcamos inconsistencia
        df = df.with_columns(
            pl.when(
                (pl.col("status") == "paid") & pl.col("paid_at").is_null()
            )
            .then(pl.lit(True))
            .otherwise(pl.lit(False))
            .alias("flag_paid_sin_fecha")
        )

        # ── 3.2  Agregaciones ─────────────────────────────────────────────────

        # Agregar por name
        name_agg = df.group_by("name").agg(
            pl.len().alias("tx_count_by_name"),
            pl.col("amount").sum().alias("total_amount_by_name"),
            pl.col("amount").mean().alias("avg_amount_by_name"),
        )

        # Extraer año/mes de created_at para agregar por fecha
        df = df.with_columns(
            pl.col("created_at").dt.year().cast(pl.Int32).alias("year"),
            pl.col("created_at").dt.month().cast(pl.Int32).alias("month"),
        )

        date_agg = df.group_by(["year", "month"]).agg(
            pl.len().alias("tx_count_by_month"),
            pl.col("amount").sum().alias("total_amount_by_month"),
        )

        # Join de agregaciones al dataset principal
        df = df.join(name_agg, on="name", how="left")
        df = df.join(date_agg, on=["year", "month"], how="left")

        print(f"[TRANSFORM] Filas finales: {len(df)}")
        print(df.head(3))

        # ── 3.3  Guardar parquet ──────────────────────────────────────────────
        buffer = io.BytesIO()
        df.write_parquet(buffer)
        buffer.seek(0)
        s3.put_object(
            Bucket=BRONZE_BUCKET,
            Key=PARQUET_KEY,
            Body=buffer.getvalue(),
        )
        print(f"[SAVE] Parquet guardado en s3://{BRONZE_BUCKET}/{PARQUET_KEY}")

    @task()
    def create_trino_schema_and_table():
        """
        4.1 Crea el schema bronze.prueba y la tabla tbl_data
        apuntando al parquet en MinIO.
        """
        import trino

        conn = trino.dbapi.connect(
            host=TRINO_HOST,
            port=TRINO_PORT,
            user=TRINO_USER,
            catalog=TRINO_CATALOG,
        )
        cur = conn.cursor()

        # Crear schema apuntando al bucket bronze
        cur.execute(
            f"CREATE SCHEMA IF NOT EXISTS {TRINO_CATALOG}.{TRINO_SCHEMA} "
            f"WITH (location = 's3a://{BRONZE_BUCKET}/master/')"
        )
        print(f"[TRINO] Schema {TRINO_CATALOG}.{TRINO_SCHEMA} listo")

        # Recrear tabla para reflejar el schema actual
        cur.execute(
            f"DROP TABLE IF EXISTS {TRINO_CATALOG}.{TRINO_SCHEMA}.{TRINO_TABLE}"
        )

        cur.execute(f"""
            CREATE TABLE {TRINO_CATALOG}.{TRINO_SCHEMA}.{TRINO_TABLE} (
                id                      VARCHAR,
                name                    VARCHAR,
                company_id              VARCHAR,
                amount                  DOUBLE,
                status                  VARCHAR,
                created_at              DATE,
                paid_at                 DATE,
                flag_paid_sin_fecha     BOOLEAN,
                year                    INTEGER,
                month                   INTEGER,
                tx_count_by_name        BIGINT,
                total_amount_by_name    DOUBLE,
                avg_amount_by_name      DOUBLE,
                tx_count_by_month       BIGINT,
                total_amount_by_month   DOUBLE
            )
            WITH (
                external_location = 's3a://{BRONZE_BUCKET}/master/',
                format = 'PARQUET'
            )
        """)
        print(f"[TRINO] Tabla {TRINO_CATALOG}.{TRINO_SCHEMA}.{TRINO_TABLE} creada")

        cur.close()
        conn.close()

    # ── Dependencias del DAG ──────────────────────────────────────────────────
    buckets = setup_minio_buckets()
    upload = upload_csv_to_landing()
    process = read_process_save_parquet()
    trino_reg = create_trino_schema_and_table()

    buckets >> upload >> process >> trino_reg


etl_engineer_challenge()
