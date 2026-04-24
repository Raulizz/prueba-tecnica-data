# Propuesta de Arquitectura de Datos

## I. Propuesta de arquitectura

Se propone una arquitectura tipo **Data Lakehouse en GCP**, donde los datos de F1, F2 y F3 se integran en un flujo centralizado que permite tanto consultas SQL como analítica avanzada.

### Flujo general

- Ingesta desde F1, F2 y F3 (API queries incrementales)
- Almacenamiento en GCS (datos crudos)
- Transformación y estandarización
- Publicación en BigQuery (usuarios operativos)
- Exportación a Neo4j (análisis de grafos)

---

## A. Subconjunto de datos

- F1 (CRM): datos de cliente (ID, contacto, demografía, segmento)
- F2 y F3: transacciones (cliente, producto, fecha, monto, canal)

---

## B. Retos de extracción

- Diferentes tecnologías
- Sistemas 24/7
- Volumen de datos

**Solución:** extracción incremental

---

## C. Independencia de modelos

- Diferencias en estructuras y formatos
- Duplicados de clientes

**Solución:** modelo común y estandarización de datos.

---

## D. Mitigación de impacto

- Extracción incremental
- Evitar queries pesadas
- Uso de lotes pequeños

---

## E. Etapas de transformación

- Raw: datos originales
- Clean: datos limpios
- Curated: datos listos para consumo

---

## F. Herramientas

- SQL (BigQuery)
- dbt
- Python/Spark

---

## G. Storage

- GCS: datos crudos
- BigQuery: consultas SQL
- Neo4j: grafos

---

## H. Orquestación

- Apache Airflow

---

---

## II. Seguridad

- Minimizar datos extraídos
- Enmascarar datos sensibles
- Control de accesos
- Auditoría

---

## III. Gobernanza 

- Datasets clave: clientes, productos, transacciones
- Metadata básica
- Control de cambios
- Lineage simple
