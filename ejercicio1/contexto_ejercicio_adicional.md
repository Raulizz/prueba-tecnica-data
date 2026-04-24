# Ecobici CDMX Data Pipeline

Pipeline de datos end-to-end que ingiere información en tiempo real del sistema Ecobici (CDMX), la transforma y la expone para análisis usando una arquitectura moderna tipo Data Lake.

---

## Arquitectura

API (GBFS Ecobici)
        ↓
Airflow (Orquestación)
        ↓
Polars (Transformación)
        ↓
MinIO (Data Lake - Bronze)
        ↓
Trino (Query Engine)
        ↓
DBeaver / BI Tools

---

## Dataset

Fuente:
https://ecobici.cdmx.gob.mx/en/open-data/

---

## Pipeline

### Ingesta

- https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json

### Transformación

- Limpieza
- Tipado
- Enriquecimiento

### Persistencia

s3://bck-bronze/ecobici/station_status/

### Trino

bronze.ecobici.tbl_station_status

---

## ▶️ Ejecución

docker compose up -d

Airflow:
http://localhost:8080

---

## Validación

SELECT COUNT(*) FROM bronze.ecobici.tbl_station_status;

SELECT *
FROM bronze.ecobici.tbl_station_status
LIMIT 10;

---

## Mejoras futuras

- Capa Silver
- Métricas
- Dashboards
