# Ejercicio 1 – ETL Engineer Challenge

## Arquitectura del pipeline

```
data_prueba_tecnica.csv
        │
        ▼
MinIO: bck-landing/data/data_prueba_tecnica.csv   (zona raw / sin tocar)
        │
        ▼ (Airflow DAG: etl_engineer_challenge)
        │  Task 1: setup_minio_buckets
        │  Task 2: upload_csv_to_landing
        │  Task 3: read_process_save_parquet  (Polars)
        │  Task 4: create_trino_schema_and_table
        ▼
MinIO: bck-bronze/master/data_prueba_tecnica.parquet  (zona curada)
        │
        ▼
Trino: bronze.prueba.tbl_data   (consultable via SQL)
```

## Cómo correr el proyecto

### Pre-requisitos

- Docker Desktop instalado y corriendo
- Al menos 6 GB de RAM para Docker

### Pasos

```bash
# Desde la carpeta ejercicio1/
cd ejercicio1

# Levantar todos los servicios
docker compose up -d

# Esperar ~2 minutos a que Airflow inicialice
# Verificar que todos los contenedores estén Up:
docker compose ps
```

| Servicio      | URL                   | Usuario | Contraseña       |
| ------------- | --------------------- | ------- | ----------------- |
| Airflow UI    | http://localhost:8080 | airflow | airflow           |
| MinIO Console | http://localhost:9001 | minio   | minio1234         |
| Trino         | localhost:8090        | root    | (sin contraseña) |

### Ejecutar el DAG

1. Abrir http://localhost:8080
2. Buscar el DAG `etl_engineer_challenge`
3. Activarlo y darle "Trigger DAG"
4. Monitorear las 4 tasks hasta que estén en verde

![1777060330392](image/readme/1777060330392.png)

### Verificar en MinIO

- Abrir http://localhost:9001
- Confirmar buckets `bck-landing` y `bck-bronze`
- Confirmar archivo en `bck-bronze/master/data_prueba_tecnica.parquet`

![1777060350491](image/readme/1777060350491.png)

### Consultar con DBeaver + Trino

Configuración del driver Trino en DBeaver:

- Host: `localhost`
- Port: `8090`
- User: `root`
- Password: (vacío)

Query de prueba:

```sql
SELECT * FROM bronze.prueba.tbl_data LIMIT 20;

-- Resumen por nombre de empresa
SELECT name, tx_count_by_name, total_amount_by_name, avg_amount_by_name
FROM bronze.prueba.tbl_data
GROUP BY name, tx_count_by_name, total_amount_by_name, avg_amount_by_name;

-- Transacciones por mes
SELECT year, month, tx_count_by_month, total_amount_by_month
FROM bronze.prueba.tbl_data
GROUP BY year, month, tx_count_by_month, total_amount_by_month
ORDER BY year, month;
```

![1777060382094](image/readme/1777060382094.png)

![1777060407689](image/readme/1777060407689.png)

---

## Preguntas adicionales

### 1. Para los ids nulos ¿Qué sugieres hacer con ellos?

Los registros con `id` nulo representan transacciones que no pueden ser identificadas
de forma única ni trazadas a ningún cliente. La estrategia recomendada es:

- **En el proceso ETL**: Aislarlos en una tabla o archivo separado (por ejemplo
  `bck-bronze/quarantine/ids_nulos.parquet`) para auditoría, en lugar de
  descartarlos definitivamente.
- **En la capa de análisis**: Excluirlos de métricas de negocio (totales, conteos
  de clientes únicos) ya que no son atribuibles.
- **A nivel de fuente**: Reportar el problema al equipo dueño del sistema origen
  para corregir la causa raíz (bug en la generación del hash, proceso de inserción
  con falla).
- **No borrar sin respaldo**: Nunca eliminar datos crudos del bucket `bck-landing`;
  siempre mantener la copia raw intacta.

### 2. Considerando las columnas `name` y `company_id` ¿Qué inconsistencias notas y cómo las mitigas?

**Inconsistencias observadas:**

| Problema                                                                       | Ejemplo                                     | Mitigación                                                      |
| ------------------------------------------------------------------------------ | ------------------------------------------- | ---------------------------------------------------------------- |
| Variaciones de capitalización en `name`                                     | "MiPasajefy" vs "mipasajefy"                | `str.to_lowercase()` + `str.strip_chars()`                   |
| Espacios en blanco al inicio/fin                                               | " MiPasajefy "                              | `str.strip_chars()`                                            |
| Un `name` puede tener múltiples `company_id` o viceversa                  | Modelo de datos inconsistente entre fuentes | Crear tabla de mapeo `name ↔ company_id` y alertar duplicados |
| `company_id` es un hash: imposible validar la integridad sin la tabla fuente | —                                          | Documentar y solicitar tabla de referencia al equipo de origen   |
| Posibles registros donde `name` es nulo pero `company_id` no (o viceversa) | —                                          | Filtrar y enviar a cuarentena; reportar a data quality           |

**Estrategia de mitigación en el ETL:**

- Normalizar texto siempre en la capa de limpieza (lowercase, strip).
- Construir una tabla de referencia `company_id → name` canónico y usarla para
  unificar variantes.

### 3. Para el resto de los campos ¿Encuentras valores atípicos y cómo procedes?

**`amount`:**

- Se observan valores de `3.0` recurrentes que parecen ser tarifas mínimas o cargos
  de servicio, no transacciones reales. Separar con un flag `is_minimum_fee` para
  excluirlos de análisis de ticket promedio.
- Posibles `amount = 0` o negativos: representarían devoluciones o errores;
  filtrar y revisar.
- Valores extremadamente altos (outliers estadísticos): aplicar IQR o z-score para
  detectarlos y marcarlos con un flag `is_outlier_amount` sin eliminarlos.

**`status`:**

- Valores esperados: `paid`, `voided`, `pending_payment`, `pre_authorized`.
- Cualquier valor fuera de este catálogo se normaliza a `unknown` y se alerta.

**`paid_at`:**

- Para `status = paid`: `paid_at` debería estar presente. Si es nulo, se marca con
  el flag `flag_paid_sin_fecha = True` para revisión manual.
- Para `status != paid`: `paid_at` nulo es el comportamiento esperado, no es un
  error.
- `paid_at < created_at`: fecha de pago anterior a la creación sería inválida;
  se marca como inconsistente.

**`created_at`:**

- Fechas fuera de rangos de negocio (antes de 2015 o en el futuro): marcar como
  sospechosas.

**Procedimiento general:**
Todos los valores atípicos se **marcan con flags** (columnas booleanas) pero **no
se eliminan** del parquet bronze. Las decisiones de exclusión se toman en la capa
de análisis (Trino/BI), no en el ETL, para preservar trazabilidad.

### 4. ¿Qué mejoras propondrías a tu proceso ETL para siguientes versiones?

1. **Capa Silver / Gold**: Agregar una capa `bck-silver` con datos ya enriquecidos
   y listos para BI, separando la limpieza (bronze) de la modelación (silver).
2. **Procesamiento incremental**: En lugar de recargar todo el CSV, implementar
   detección de registros nuevos por `created_at` o por watermark, para solo
   procesar deltas diarios.
3. **Particionamiento del parquet**: Particionar el archivo por `year` y `month`
   (`bck-bronze/master/year=2019/month=01/`) para que Trino use partition pruning
   y las queries sean más rápidas.
4. **Data quality automático**: Integrar Great Expectations o Soda para validar
   reglas de calidad (% nulos, rangos, cardinalidad) como un task en el DAG, con
   alertas si falla.
5. **Cuarentena formal**: Tener un bucket `bck-quarantine` donde el DAG persiste
   automáticamente los registros rechazados (id nulos, fechas inválidas, etc.).
6. **Observabilidad**: Agregar logging estructurado y métricas de cada ejecución
   (filas procesadas, tiempo, % de datos rechazados) a un dashboard de monitoreo.


4. ¿Qué mejoras propondrías a tu proceso ETL para siguientes versiones?
