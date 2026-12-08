# Databricks notebook source
# MAGIC %md
# MAGIC # 06c - Auto Loader : telemetrie des terminaux de l'Edge vers Bronze
# MAGIC
# MAGIC **Entree** : `/Volumes/tpe_fraud/landing/iot/etat_tpe` (fichiers Parquet deposes par `edge/upload.py`)
# MAGIC **Sortie** : table Delta `tpe_fraud.bronze.etat_tpe` (ajout seulement, jamais modifiee)
# MAGIC
# MAGIC - schema explicite (le meme que celui ecrit par l'Edge, famille `etat_tpe`)
# MAGIC - un checkpoint dedie a cette source : **ne jamais le supprimer** (sinon tout est relu en double)
# MAGIC - ajoute `_source_file` et `_ingested_at`
# MAGIC - mode : lit les nouveaux fichiers puis s'arrete, lance a la main
# MAGIC - les rejets de telemetrie (niveau `Edge`) arrivent par le notebook 06b, colonne `flux = 'etat_tpe'`
# MAGIC
# MAGIC **Verification** : renseigner le widget `expected_rows` avec le total de lignes `etat_tpe` du rapport d'envoi
# MAGIC (`data/upload_databricks_report.json`, section `totals_since_start`).
# MAGIC Relancer le notebook sans nouveau fichier ne doit rien ajouter.

# COMMAND ----------

dbutils.widgets.text("expected_rows", "", "Lignes attendues (rapport d'envoi)")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, LongType, StringType,
                               StructField, StructType)

SOURCE = "/Volumes/tpe_fraud/landing/iot/etat_tpe"
CHECKPOINT = "/Volumes/tpe_fraud/landing/checkpoints/bronze_etat_tpe"
TABLE = "tpe_fraud.bronze.etat_tpe"

spark.sql("CREATE SCHEMA IF NOT EXISTS tpe_fraud.bronze")
spark.sql("CREATE VOLUME IF NOT EXISTS tpe_fraud.landing.checkpoints")

SCHEMA = StructType([
    StructField("terminal_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("status", StringType()),
    StructField("battery_level", LongType()),
    StructField("tamper_alert", BooleanType()),
    StructField("firmware_version", StringType()),
    StructField("signal_strength", LongType()),
    StructField("reader_error_count", LongType()),
    StructField("alerte_technique", BooleanType()),
    StructField("raison_alerte", StringType()),
    StructField("gateway_id", StringType()),
    StructField("ville", StringType()),
    StructField("edge_timestamp", StringType()),
])

# COMMAND ----------

query = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .schema(SCHEMA)
    .load(SOURCE)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
    .writeStream
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)          # lit les nouveaux fichiers, puis s'arrete
    .toTable(TABLE)
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

df = spark.table(TABLE)
n_rows = df.count()
n_files = df.select("_source_file").distinct().count()
n_keys = df.select("terminal_id", "timestamp").distinct().count()
print(f"lignes dans Bronze : {n_rows}")
print(f"fichiers sources   : {n_files}")
print(f"(terminal_id, timestamp) distincts : {n_keys}  (doublons : {n_rows - n_keys})")
if n_rows != n_keys:
    print("ATTENTION : doublons. L'Edge deduplique deja sur (terminal_id, timestamp) : "
          "verifier si le meme lot a ete envoye deux fois, ou si le checkpoint a ete supprime.")

expected = dbutils.widgets.get("expected_rows").strip()
if expected:
    assert n_rows == int(expected), f"ECART : Bronze={n_rows}, attendu={expected}"
    print(f"OK : Bronze = {expected} lignes, comme le rapport d'envoi")
else:
    print("renseignez le widget expected_rows pour verifier le comptage")

# COMMAND ----------

display(df.groupBy("ville", "gateway_id").count().orderBy("ville"))
display(df.groupBy("status", "tamper_alert", "alerte_technique", "raison_alerte").count())
display(df.orderBy("_ingested_at", ascending=False).limit(10))