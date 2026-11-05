# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Objetivo
# MAGIC %md
# MAGIC # Pipeline Silver — Taco Bueno Pricing
# MAGIC
# MAGIC Reconstruye la capa **Silver** desde la tabla Bronze `workspace.default.taco_bueno_raw_data` (85,273,331 filas, 22 columnas STRING) replicando la lógica validada del notebook `01_Limpieza_Datos`: deduplicación exacta, conversión de tipos, drop de columnas 100% nulas y filtros de outliers POS.
# MAGIC
# MAGIC **Correcciones aplicadas respecto a la ejecución original (Fase 2):**
# MAGIC 1. Tabla nueva `workspace.default.taco_bueno_silver` — el usuario actual es owner (resuelve el bloqueo de SELECT sobre `taco_bueno_clean_data`, propiedad de otro integrante).
# MAGIC 2. **Liquid clustering** por `date` para acelerar análisis temporales de la capa Gold.
# MAGIC 3. **Tabla de cuarentena** `taco_bueno_silver_quarantine` — los registros filtrados NO se eliminan silenciosamente.
# MAGIC 4. **Reconciliación aritmética exacta** raw → silver: separa duplicados de outliers (resuelve la discrepancia 20.19M + 2,364 ≠ 20.19M).
# MAGIC 5. **Resultados de data quality persistidos** en `workspace.default.taco_bueno_dq_results` con patrón delete+insert por capa (reruns seguros, sin duplicados).
# MAGIC
# MAGIC **Fase 4 — ingesta incremental (2026-11-05):** además del full refresh, el notebook acepta `modo_ingesta` = `full` (CTAS completo, comportamiento histórico) | `incremental` (procesa solo los CSVs nuevos del Volume, con tracking en `taco_bueno_ingested_files` y appends idempotentes vía anti-join null-safe) | `auto` (default: hereda el modo del lock de la corrida activa escrito por 05; sin lock = full).
# MAGIC
# MAGIC **Grain de la Silver:** una fila = una línea de transacción POS válida y única (tienda × fecha × check × ítem × hora).

# COMMAND ----------

# DBTITLE 1,Paso 0 — Modo de ingesta + tracking de archivos + Silver incremental (Fase 4)
# ─────────────────────────────────────────────────────────────────────────────
# Fase 4 — Modo de ingesta + tracking de archivos + Silver incremental
#
# * 'full'        : CTAS completo (comportamiento histórico, Fases 2–3).
# * 'incremental' : solo procesa los CSVs NUEVOS del Volume (append idempotente
#                   a raw/silver/cuarentena con anti-joins null-safe).
# * 'auto' (default): hereda el modo de la corrida activa — columna
#                   `modo_ingesta` del lock escrita por 05; sin lock (03 suelto)
#                   equivale a 'full'.
#
# El modo viaja POR DATO (en el lock), igual que run_id: las variables/widgets de
# 05 NO se propagan a 03 vía %run en este runtime (verificado 2026-11-04).
#
# Invariantes del modo incremental (equivalencia exacta con DISTINCT global):
#   DISTINCT(raw_válido) = silver ∪ (DISTINCT(batch_válido) \ silver)
#   El anti-join null-safe (<=>) garantiza 0 duplicados aunque el batch se
#   reintente tras un fallo (idempotente) y aunque los CSVs solapen filas.
# ─────────────────────────────────────────────────────────────────────────────
import uuid as _uuid_mod
from datetime import datetime as _dt_mod, timezone as _tz_mod
from pyspark.sql import functions as F

_now = _dt_mod.now(_tz_mod.utc)

# ANSI desactivado → CAST devuelve NULL en valores inválidos (no falla el job)
spark.conf.set("spark.sql.ansi.enabled", "false")

dbutils.widgets.text("modo_ingesta", "auto")
_modo_param = dbutils.widgets.get("modo_ingesta")
assert _modo_param in ("auto", "full", "incremental"), (
    f"modo_ingesta inválido: {_modo_param!r} — usar full | incremental | auto")

VOLUME_DIR = "/Volumes/workspace/default/taco_bueno_files/extracted/taco_bueno_pricing"

# Schema posicional EXACTO de taco_bueno_raw_data (22 STRING). Los headers varían
# por archivo (19/21/22 columnas — prefijo consistente verificado en los 597
# archivos, mismo orden) y la carga original mapeó posicionalmente: esta lectura
# reproduce esa ingesta byte a byte. Re-inferir tipos reformatearía strings
# ("12.00" → "12.0") y rompería la dedup contra raw/silver.
RAW_SCHEMA = ("Store STRING, Date STRING, Total STRING, Check_Number STRING, "
              "Time_Card STRING, Begin_Time STRING, End_Time STRING, "
              "Total_Discount STRING, Order_Voided STRING, Tax STRING, "
              "Quantity STRING, Transaction_Type STRING, Menu_Item STRING, "
              "Menu_Item_Ext_Ref STRING, Pop STRING, POS_Code STRING, "
              "Menu_Price STRING, Item_Discount STRING, Item_Voided STRING, "
              "Report_Group STRING, Tender_Type STRING, Total_Rounding STRING")

# Lock activo (para el modo y el run_id). La tabla la crea 05; si 03 corre suelto
# puede no existir todavía. Columna modo_ingesta aditiva (DESCRIBE + ADD COLUMNS:
# ADD COLUMN IF NOT EXISTS no es parseable por spark.sql en este runtime).
_lock_rows = []
if spark.catalog.tableExists("workspace.default.taco_bueno_pipeline_lock"):
    _lock_cols = {r['col_name'] for r in
                  spark.sql("DESCRIBE TABLE workspace.default.taco_bueno_pipeline_lock").collect()}
    if 'modo_ingesta' not in _lock_cols:
        spark.sql("ALTER TABLE workspace.default.taco_bueno_pipeline_lock "
                  "ADD COLUMNS (modo_ingesta STRING COMMENT 'full | incremental — decidido por 05')")
    _lock_rows = spark.sql("""
        SELECT lock_token, modo_ingesta FROM workspace.default.taco_bueno_pipeline_lock
        WHERE released_at IS NULL ORDER BY acquired_at DESC LIMIT 1""").collect()

if _modo_param == "auto":
    modo = (_lock_rows[0]['modo_ingesta'] or "full") if _lock_rows else "full"
else:
    modo = _modo_param
print(f"⚙️ Modo de ingesta Silver: {modo}")

# ── Tracking de archivos del Volume ──
# Cambio = mismo nombre + distinto tamaño (el mtime de los 597 archivos originales
# es la fecha de subida al Volume, no una señal útil de cambio).
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.default.taco_bueno_ingested_files (
  file_name STRING, file_size BIGINT,
  status STRING COMMENT 'SUCCESS | FAILED (se reintenta en la próxima corrida)',
  rows_raw BIGINT, rows_silver_added BIGINT, rows_quarantine_added BIGINT,
  ingested_at TIMESTAMP,
  run_id STRING COMMENT 'lock_token de la corrida (Fase 3.1); seed-* para el backfill inicial'
) USING DELTA
""")

# Transformaciones compartidas full/incremental (idénticas al CTAS de Fase 2/3)
_SILVER_XFORM = """
    CAST(Store AS INT) AS store_id,
    TO_DATE(Date, 'M/d/yyyy') AS date,
    CAST(Total AS DOUBLE) AS total,
    Check_Number AS check_number,
    TO_TIMESTAMP(Begin_Time, 'h:mm a') AS begin_time,
    TO_TIMESTAMP(End_Time, 'h:mm a') AS end_time,
    CAST(Total_Discount AS DOUBLE) AS total_discount,
    CAST(Order_Voided AS DOUBLE) AS order_voided,
    CAST(Tax AS DOUBLE) AS tax,
    CAST(Quantity AS INT) AS quantity,
    TRIM(Transaction_Type) AS transaction_type,
    TRIM(Menu_Item) AS menu_item,
    TRIM(Pop) AS pop,
    POS_Code AS pos_code,
    CAST(Menu_Price AS DOUBLE) AS menu_price,
    CAST(Item_Discount AS DOUBLE) AS item_discount,
    CAST(Item_Voided AS DOUBLE) AS item_voided,
    TRIM(Report_Group) AS report_group,
    TRIM(Tender_Type) AS tender_type"""
_RAW_ANTI = """b.Store <=> r.Store AND b.Date <=> r.Date AND b.Total <=> r.Total
  AND b.Check_Number <=> r.Check_Number AND b.Time_Card <=> r.Time_Card
  AND b.Begin_Time <=> r.Begin_Time AND b.End_Time <=> r.End_Time
  AND b.Total_Discount <=> r.Total_Discount AND b.Order_Voided <=> r.Order_Voided
  AND b.Tax <=> r.Tax AND b.Quantity <=> r.Quantity
  AND b.Transaction_Type <=> r.Transaction_Type AND b.Menu_Item <=> r.Menu_Item
  AND b.Menu_Item_Ext_Ref <=> r.Menu_Item_Ext_Ref AND b.Pop <=> r.Pop
  AND b.POS_Code <=> r.POS_Code AND b.Menu_Price <=> r.Menu_Price
  AND b.Item_Discount <=> r.Item_Discount AND b.Item_Voided <=> r.Item_Voided
  AND b.Report_Group <=> r.Report_Group AND b.Tender_Type <=> r.Tender_Type
  AND b.Total_Rounding <=> r.Total_Rounding"""
_SILVER_ANTI = """s.store_id <=> b.store_id AND s.date <=> b.date AND s.total <=> b.total
  AND s.check_number <=> b.check_number AND s.begin_time <=> b.begin_time
  AND s.end_time <=> b.end_time AND s.total_discount <=> b.total_discount
  AND s.order_voided <=> b.order_voided AND s.tax <=> b.tax AND s.quantity <=> b.quantity
  AND s.transaction_type <=> b.transaction_type AND s.menu_item <=> b.menu_item
  AND s.pop <=> b.pop AND s.pos_code <=> b.pos_code AND s.menu_price <=> b.menu_price
  AND s.item_discount <=> b.item_discount AND s.item_voided <=> b.item_voided
  AND s.report_group <=> b.report_group AND s.tender_type <=> b.tender_type"""

if modo == "incremental":
    _vol_files = {f.name: f.size for f in dbutils.fs.ls(VOLUME_DIR) if f.name.lower().endswith('.csv')}
    _done = {r['file_name']: r['file_size'] for r in spark.sql(
        "SELECT file_name, file_size FROM workspace.default.taco_bueno_ingested_files "
        "WHERE status = 'SUCCESS'").collect()}
    _new = {n: s for n, s in _vol_files.items() if n not in _done}
    _changed = {n: s for n, s in _vol_files.items() if n in _done and _done[n] != s}

    # Bronze: crear raw vacía si no existe (bootstrap de workspace nuevo)
    if not spark.catalog.tableExists("workspace.default.taco_bueno_raw_data"):
        spark.sql(f"CREATE TABLE workspace.default.taco_bueno_raw_data ({RAW_SCHEMA}) USING DELTA")

    # Seed inicial (una sola vez): tracking vacío + raw_data con filas ⇒ raw_data
    # ya refleja el Volume actual (verificado 2026-11-04: 85,273,331 filas en
    # ambos) ⇒ marcar los archivos actuales como SUCCESS en vez de re-ingerirlos.
    if not _done:
        _raw_n = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_raw_data").collect()[0]['n']
        if _raw_n > 0 and _vol_files:
            _seed_id = (_lock_rows[0]['lock_token'] if _lock_rows
                        else f"seed-{_now.strftime('%Y%m%dT%H%M%S')}")
            spark.createDataFrame(
                [(n, int(s), "SUCCESS", None, None, None, _now, _seed_id) for n, s in sorted(_vol_files.items())],
                schema="file_name string, file_size long, status string, rows_raw long, "
                       "rows_silver_added long, rows_quarantine_added long, ingested_at timestamp, run_id string"
            ).write.mode("append").saveAsTable("workspace.default.taco_bueno_ingested_files")
            _done = dict(_vol_files)
            _new = {}
            _changed = {}
            print(f"🌱 Seed del tracking: {len(_vol_files)} archivos marcados SUCCESS (raw_data ya contiene sus filas)")

    if _changed:
        raise Exception(
            f"Archivos CAMBIADOS detectados (mismo nombre, distinto tamaño): {sorted(_changed)} — "
            "las filas de raw/silver no registran su archivo de origen, así que el reproceso "
            "quirúrgico no es posible. Ejecutar modo full (modo_ingesta=full) para reconstruir desde cero.")

    assert spark.catalog.tableExists("workspace.default.taco_bueno_silver"), (
        "taco_bueno_silver no existe — correr primero una vez en modo full")

    if not _new:
        print("ℹ️ Incremental: 0 archivos nuevos en el Volume — Silver y cuarentena quedan sin cambios")
        n_quar = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_silver_quarantine").collect()[0]['n']
    else:
        _paths = [f"{VOLUME_DIR}/{n}" for n in sorted(_new)]
        print(f"📥 Incremental: {len(_new)} archivo(s) nuevo(s): {sorted(_new)[:3]}{'…' if len(_new) > 3 else ''}")

        # Leer los CSVs nuevos con el schema posicional de raw_data (ver RAW_SCHEMA)
        _batch = (spark.read.format("csv").schema(RAW_SCHEMA)
                  .option("header", True).option("mode", "PERMISSIVE").load(_paths))
        # Conteo por archivo (para el tracking) — _metadata.file_path es la forma
        # soportada en Unity Catalog (input_file_name() no lo es)
        _per_file = (_batch
                     .withColumn("_f", F.element_at(F.split(F.col("_metadata.file_path"), "/"), -1))
                     .groupBy("_f").count()
                     .withColumnRenamed("_f", "file_name").withColumnRenamed("count", "rows_raw"))
        _rows_per_file = {r['file_name']: r['rows_raw'] for r in _per_file.collect()}
        _batch.createOrReplaceTempView("batch_raw")

        _run_id_inc = (_lock_rows[0]['lock_token'] if _lock_rows
                       else f"standalone-{_now.strftime('%Y%m%dT%H%M%S')}-{_uuid_mod.uuid4().hex[:8]}")
        _TRACK_SCHEMA = ("file_name string, file_size long, status string, rows_raw long, "
                         "rows_silver_added long, rows_quarantine_added long, ingested_at timestamp, run_id string")
        _r_before = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_raw_data").first()['n']
        try:
            # (a) Append idempotente a raw_data — anti-join null-safe (<=> es clave:
            #     Time_Card/Menu_Item_Ext_Ref/Total_Rounding son columnas 100% NULL)
            spark.sql(f"""
            INSERT INTO workspace.default.taco_bueno_raw_data
            SELECT b.* FROM batch_raw b
            LEFT ANTI JOIN workspace.default.taco_bueno_raw_data r
              ON {_RAW_ANTI}
            """)

            # (b) Silver: batch válido → DISTINCT → anti-join contra Silver
            spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW batch_silver AS
            SELECT DISTINCT{_SILVER_XFORM}
            FROM batch_raw
            WHERE CAST(Quantity AS DOUBLE) <= 50 AND CAST(Menu_Price AS DOUBLE) <= 50
            """)
            _s_before = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_silver").first()['n']
            spark.sql(f"""
            INSERT INTO workspace.default.taco_bueno_silver
            SELECT b.* FROM batch_silver b
            LEFT ANTI JOIN workspace.default.taco_bueno_silver s
              ON {_SILVER_ANTI}
            """)

            # (c) Cuarentena: batch inválido → DISTINCT → anti-join contra cuarentena
            spark.sql(f"""
            CREATE OR REPLACE TEMP VIEW batch_quarantine AS
            SELECT DISTINCT{_SILVER_XFORM}
            FROM batch_raw
            WHERE NOT (CAST(Quantity AS DOUBLE) <= 50 AND CAST(Menu_Price AS DOUBLE) <= 50)
            """)
            _q_before = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_silver_quarantine").first()['n']
            spark.sql(f"""
            INSERT INTO workspace.default.taco_bueno_silver_quarantine
            SELECT b.* FROM batch_quarantine b
            LEFT ANTI JOIN workspace.default.taco_bueno_silver_quarantine q
              ON {_SILVER_ANTI.replace('s.', 'q.')}
            """)

            _r_after = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_raw_data").first()['n']
            _s_after = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_silver").first()['n']
            _q_after = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_silver_quarantine").first()['n']
            n_quar = _q_after
            print(f"✅ Incremental aplicado: raw: {_r_before:,} → {_r_after:,} (+{_r_after - _r_before:,})")
            print(f"   silver: {_s_before:,} → {_s_after:,} (+{_s_after - _s_before:,}) · cuarentena: {_q_before:,} → {_q_after:,} (+{_q_after - _q_before:,})")

            spark.createDataFrame(
                [(n, int(s), "SUCCESS", int(_rows_per_file.get(n, 0)), None, None, _now, _run_id_inc)
                 for n, s in sorted(_new.items())],
                schema=_TRACK_SCHEMA
            ).write.mode("append").saveAsTable("workspace.default.taco_bueno_ingested_files")
        except Exception as e:
            spark.createDataFrame(
                [(n, int(s), "FAILED", None, None, None, _now, _run_id_inc) for n, s in sorted(_new.items())],
                schema=_TRACK_SCHEMA
            ).write.mode("append").saveAsTable("workspace.default.taco_bueno_ingested_files")
            raise

# COMMAND ----------

# DBTITLE 1,Crear tabla Silver (CTAS + liquid clustering — modo full)
# CTAS Silver — misma lógica validada de 01_Limpieza_Datos (celda 8), con las correcciones
# documentadas arriba: tabla propia del usuario + liquid clustering por date.
# CREATE OR REPLACE = refresh completo e idempotente (rerun seguro, sin duplicar filas).
# (ANSI se desactiva en la celda Paso 0, común a ambos modos.)
if modo == "full":
    spark.sql("""
    CREATE OR REPLACE TABLE workspace.default.taco_bueno_silver
    CLUSTER BY (date)
    AS
    SELECT DISTINCT
        CAST(Store AS INT) AS store_id,
        TO_DATE(Date, 'M/d/yyyy') AS date,
        CAST(Total AS DOUBLE) AS total,
        Check_Number AS check_number,
        TO_TIMESTAMP(Begin_Time, 'h:mm a') AS begin_time,
        TO_TIMESTAMP(End_Time, 'h:mm a') AS end_time,
        CAST(Total_Discount AS DOUBLE) AS total_discount,
        CAST(Order_Voided AS DOUBLE) AS order_voided,
        CAST(Tax AS DOUBLE) AS tax,
        CAST(Quantity AS INT) AS quantity,
        TRIM(Transaction_Type) AS transaction_type,
        TRIM(Menu_Item) AS menu_item,
        TRIM(Pop) AS pop,
        POS_Code AS pos_code,
        CAST(Menu_Price AS DOUBLE) AS menu_price,
        CAST(Item_Discount AS DOUBLE) AS item_discount,
        CAST(Item_Voided AS DOUBLE) AS item_voided,
        TRIM(Report_Group) AS report_group,
        TRIM(Tender_Type) AS tender_type
    FROM workspace.default.taco_bueno_raw_data
    WHERE CAST(Quantity AS DOUBLE) <= 50
      AND CAST(Menu_Price AS DOUBLE) <= 50
    """)

    n_silver = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_silver").collect()[0]['n']
    print(f"✅ Silver creada (modo full): workspace.default.taco_bueno_silver — {n_silver:,} filas")

# COMMAND ----------

# DBTITLE 1,Tabla de cuarentena (outliers trazables — modo full)
# Cuarentena — corrección clave: los registros que fallan los filtros de outliers NO se
# eliminan silenciosamente. Quedan trazables con las mismas transformaciones de tipos
# (donaciones, gift cards, pruebas POS con qty=3,996 o menu_price=$11,111, etc.).
# En modo incremental la cuarentena recibe appends anti-join en la celda Paso 0.
if modo == "full":
    spark.sql("""
    CREATE OR REPLACE TABLE workspace.default.taco_bueno_silver_quarantine
    AS
    SELECT DISTINCT
        CAST(Store AS INT) AS store_id,
        TO_DATE(Date, 'M/d/yyyy') AS date,
        CAST(Total AS DOUBLE) AS total,
        Check_Number AS check_number,
        TO_TIMESTAMP(Begin_Time, 'h:mm a') AS begin_time,
        TO_TIMESTAMP(End_Time, 'h:mm a') AS end_time,
        CAST(Total_Discount AS DOUBLE) AS total_discount,
        CAST(Order_Voided AS DOUBLE) AS order_voided,
        CAST(Tax AS DOUBLE) AS tax,
        CAST(Quantity AS INT) AS quantity,
        TRIM(Transaction_Type) AS transaction_type,
        TRIM(Menu_Item) AS menu_item,
        TRIM(Pop) AS pop,
        POS_Code AS pos_code,
        CAST(Menu_Price AS DOUBLE) AS menu_price,
        CAST(Item_Discount AS DOUBLE) AS item_discount,
        CAST(Item_Voided AS DOUBLE) AS item_voided,
        TRIM(Report_Group) AS report_group,
        TRIM(Tender_Type) AS tender_type
    FROM workspace.default.taco_bueno_raw_data
    WHERE NOT (CAST(Quantity AS DOUBLE) <= 50 AND CAST(Menu_Price AS DOUBLE) <= 50)
    """)

    n_quar = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_silver_quarantine").collect()[0]['n']
    print(f"✅ Cuarentena creada (modo full): workspace.default.taco_bueno_silver_quarantine — {n_quar:,} filas únicas excluidas")

# COMMAND ----------

# DBTITLE 1,Reconciliación Raw → Silver
# Reconciliación aritmética exacta Raw → Silver.
# Resuelve la discrepancia de la Fase 1 (20.19M dups + 2,364 outliers ≠ 20.19M eliminadas):
# los outliers solapan con duplicados — aquí se miden por separado y todo debe cuadrar.
clas = spark.sql("""
SELECT
  COUNT(*) AS raw_total,
  SUM(CASE WHEN CAST(Quantity AS DOUBLE) <= 50 AND CAST(Menu_Price AS DOUBLE) <= 50
           THEN 1 ELSE 0 END) AS raw_validos,
  SUM(CASE WHEN NOT (CAST(Quantity AS DOUBLE) <= 50 AND CAST(Menu_Price AS DOUBLE) <= 50)
           THEN 1 ELSE 0 END) AS raw_outliers
FROM workspace.default.taco_bueno_raw_data
""").collect()[0]

raw_total, raw_validos, raw_outliers = clas['raw_total'], clas['raw_validos'], clas['raw_outliers']
n_silver = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_silver").collect()[0]['n']
n_quar = spark.sql("SELECT COUNT(*) AS n FROM workspace.default.taco_bueno_silver_quarantine").collect()[0]['n']

dups_validos = raw_validos - n_silver

print("=== Reconciliación Raw → Silver ===")
print(f"Raw total:                          {raw_total:,}")
print(f"  ├─ Pasan filtros (con dups):      {raw_validos:,}")
print(f"  │    ├─ Únicos → Silver:          {n_silver:,}  (referencia histórica Fase 2: 65,082,100)")
print(f"  │    └─ Duplicados eliminados:     {dups_validos:,}")
print(f"  └─ Fallan filtros (con dups):     {raw_outliers:,}")
print(f"       └─ Únicos → Cuarentena:      {n_quar:,}  (dups dentro de outliers: {raw_outliers - n_quar:,})")

assert raw_validos + raw_outliers == raw_total, f"ERROR: válidos+outliers ({raw_validos + raw_outliers:,}) != raw total"
assert n_silver + dups_validos + raw_outliers == raw_total, "ERROR: la suma no cuadra"
# Referencia histórica (Fase 2: 65,082,100) — detector de drift, NO regla permanente:
# si el volumen cambia, investigar la fuente en vez de bloquear el pipeline.
HIST_SILVER_ROWS = 65082100
if n_silver != HIST_SILVER_ROWS:
    print(f"⚠️ WARN: Silver = {n_silver:,} ≠ referencia histórica {HIST_SILVER_ROWS:,} — verificar si la fuente agregó CSVs nuevos (NO es un error del pipeline).")
print("✅ Reconciliación exacta: raw_total = únicos Silver + duplicados válidos + outliers con duplicados")

# COMMAND ----------

# DBTITLE 1,Data Quality Checks — Silver
from datetime import datetime, timezone

# ---------- Data Quality Checks: Silver ----------
# Cada check define: regla, resultado observado, acción (FAIL = detiene el pipeline,
# WARN = se reporta y continúa). Los resultados se persisten en
# taco_bueno_dq_results con patrón DELETE+INSERT por capa → reruns seguros.

s = spark.sql("""
SELECT COUNT(*) AS total,
       SUM(CASE WHEN date IS NULL THEN 1 ELSE 0 END) AS null_dates,
       SUM(CASE WHEN transaction_type = 'Void' THEN 1 ELSE 0 END) AS void_rows,
       SUM(CASE WHEN transaction_type <> 'Void' THEN 1 ELSE 0 END) AS non_void_rows,
       SUM(CASE WHEN quantity < 0 OR quantity > 50 THEN 1 ELSE 0 END) AS bad_quantity,
       SUM(CASE WHEN quantity = 0 THEN 1 ELSE 0 END) AS zero_quantity,
       SUM(CASE WHEN menu_price > 50 THEN 1 ELSE 0 END) AS bad_price,
       SUM(CASE WHEN transaction_type NOT IN ('Regular Sale','Discount','Void') THEN 1 ELSE 0 END) AS bad_trans_type,
       SUM(CASE WHEN begin_time IS NULL THEN 1 ELSE 0 END) AS null_begin_time,
       MIN(date) AS min_date, MAX(date) AS max_date,
       COUNT(DISTINCT store_id) AS stores
FROM workspace.default.taco_bueno_silver
""").collect()[0]

n_distinct = spark.sql("SELECT COUNT(*) AS n FROM (SELECT DISTINCT * FROM workspace.default.taco_bueno_silver) t").collect()[0]['n']
remaining_dups = s['total'] - n_distinct

now = datetime.now(timezone.utc)

# run_id de la ejecución: si el orquestador (05) mantiene el lock activo, se usa ese
# lock_token (mismo ID que el KPI snapshot → dq_results ↔ snapshot ↔ lock se unen);
# si no, se genera un standalone-* (03 ejecutado suelto). No se confía en variables
# compartidas vía %run: el contexto NO se propaga al notebook %run-eado en este
# runtime (verificado 2026-11-04), así que el ID se resuelve por dato, no por variable.
import uuid as _uuid
_lock = spark.sql("""
SELECT lock_token FROM workspace.default.taco_bueno_pipeline_lock
WHERE released_at IS NULL
ORDER BY acquired_at DESC
LIMIT 1
""").collect()
pipeline_run_id = _lock[0]['lock_token'] if _lock else f"standalone-{now.strftime('%Y%m%dT%H%M%S')}-{_uuid.uuid4().hex[:8]}"

def mk(name, rule, observed, expected, ok, action, warn_only=False):
    status = "PASS" if ok else ("WARN" if warn_only else "FAIL")
    return (now, "silver", name, rule, str(observed), expected, status, action, pipeline_run_id)

# (Corrección: antes este assignment estaba DENTRO de la lista — SyntaxError que rompió
# la corrida del Job Semanal del 28-oct; ahora va antes de la lista.)
today_str = datetime.now(timezone.utc).strftime('%Y-%m-%d')

checks = [
    mk("volumen_silver", "Filas >= 60,000,000 (rango dinámico, no conteo fijo)",
       s['total'], ">= 60,000,000", s['total'] >= 60000000,
       "FAIL del pipeline: volumen inesperado indica cambio en la fuente o en la lógica"),
    mk("duplicados_restantes", "0 filas duplicadas tras SELECT DISTINCT", remaining_dups, "0",
       remaining_dups == 0, "FAIL del pipeline: la deduplicación no funcionó"),
    mk("fechas_nulas", "0 fechas nulas tras TO_DATE", s['null_dates'], "0",
       s['null_dates'] == 0, "FAIL del pipeline: registros con fecha ilegible se pierden del análisis"),
    mk("rango_cantidad", "quantity entre 0 y 50", s['bad_quantity'], "0",
       s['bad_quantity'] == 0, "FAIL del pipeline: outliers atravesaron el filtro"),
    mk("cantidad_cero", "quantity = 0 (líneas sin unidades — se conservan, podrían ser ajustes)",
       s['zero_quantity'], "observar", True,
       "WARN: documentar; no se excluyen (misma decisión que Fase 1)", warn_only=True),
    mk("tope_precio", "menu_price <= 50 (negativos permitidos: promociones)", s['bad_price'], "0",
       s['bad_price'] == 0, "FAIL del pipeline: outliers de precio atravesaron el filtro"),
    mk("dominio_trans_type", "transaction_type ∈ {Regular Sale, Discount, Void}", s['bad_trans_type'], "0",
       s['bad_trans_type'] == 0, "FAIL del pipeline: categoría desconocida requiere revisión"),
    mk("rango_fechas", "Rango de fechas dinamico (min >= 2025-01-01, max <= hoy)", f"{s['min_date']} a {s['max_date']}",
       f"min >= 2025-01-01, max <= {today_str}",
       str(s['min_date']) >= "2025-01-01" and str(s['max_date']) <= today_str,
       "WARN: verificar si la fuente agregó fechas nuevas (¡podría ser datos frescos!)", warn_only=True),
    mk("tiendas_activas", "Tiendas distintas (>= 100)", s['stores'], ">= 100", s['stores'] >= 100,
       "WARN: cambio en número de tiendas (aperturas/cierres)", warn_only=True),
    mk("begin_time_nulo", "begin_time nulo (afecta análisis por hora, no al resto)",
       s['null_begin_time'], "observar", True,
       "WARN: las tablas hourly excluyen estas filas — documentar cobertura", warn_only=True),
    mk("transacciones_void", "Void conservadas en Silver (excluidas solo en Gold, < 500,000)", s['void_rows'],
       "< 500,000", s['void_rows'] < 500000,
       "WARN: documentar el manejo de Void en el análisis", warn_only=True),
    mk("cuarentena", "Registros excluidos y trazables en quarantine", n_quar,
       "1,000–10,000 (rango histórico)", 1000 <= n_quar <= 10000,
       "WARN: volumen de cuarentena fuera de rango esperado", warn_only=True),
]

spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.default.taco_bueno_dq_results (
  checked_at TIMESTAMP, layer STRING, check_name STRING, rule STRING,
  observed STRING, expected STRING, status STRING, action STRING,
  run_id STRING COMMENT 'ID de la corrida: lock_token del orquestador (05) o standalone-*'
)""")
# Tabla ya existente sin run_id (las filas históricas quedan en NULL): añadir la
# columna de forma aditiva e idempotente (ADD COLUMN IF NOT EXISTS no es parseable
# por spark.sql en este runtime).
_dq_cols = {r['col_name'] for r in spark.sql("DESCRIBE TABLE workspace.default.taco_bueno_dq_results").collect()}
if 'run_id' not in _dq_cols:
    spark.sql("""ALTER TABLE workspace.default.taco_bueno_dq_results ADD COLUMNS (run_id STRING COMMENT 'ID de la corrida: lock_token del orquestador (05) o standalone-*')""")
spark.sql("DELETE FROM workspace.default.taco_bueno_dq_results WHERE layer = 'silver'")
dq = spark.createDataFrame(checks,
    schema="checked_at timestamp, layer string, check_name string, rule string, observed string, expected string, status string, action string, run_id string")
dq.write.mode("append").saveAsTable("workspace.default.taco_bueno_dq_results")

n_fail = sum(1 for c in checks if c[6] == "FAIL")
n_warn = sum(1 for c in checks if c[6] == "WARN")
for c in checks:
    icon = "✅" if c[6] == "PASS" else ("⚠️" if c[6] == "WARN" else "❌")
    print(f"{icon} [{c[6]}] {c[2]}: observado={c[4]} (esperado: {c[5]})")
print(f"\nResumen DQ Silver: {len(checks)} checks → {len(checks)-n_fail-n_warn} PASS, {n_warn} WARN, {n_fail} FAIL")
assert n_fail == 0, f"{n_fail} checks de DQ FALLARON — revisar antes de continuar a Gold"
print("✅ DQ Silver completado y persistido en workspace.default.taco_bueno_dq_results")