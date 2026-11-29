# Databricks notebook source
# MAGIC %md
# MAGIC # 13 - Test de bout en bout : une rafale connue traverse toute la chaine
# MAGIC
# MAGIC **Entree** : les `transaction_id` d'une rafale injectee par le simulateur, choisis sur le PC par
# MAGIC `python tests/trace_rafale.py` (qui lit la verite terrain, jamais envoyee au Cloud).
# MAGIC
# MAGIC Pour chaque transaction de la rafale, on verifie sa presence et ce qu'elle porte a chaque etape :
# MAGIC
# MAGIC | Etape | Table | Ce qu'on verifie |
# MAGIC |---|---|---|
# MAGIC | Edge | `bronze.transactions` | presente, `suspect` a partir de la 6e transaction |
# MAGIC | Silver | `silver.transactions` | `is_fraud = 1` |
# MAGIC | Gold | `gold.features_tx` | `nb_tx_5min` augmente le long de la rafale |
# MAGIC | Modele | `gold.scores_fraude` | score de fraude et prediction |
# MAGIC
# MAGIC La derniere section rassemble les comptages de chaque etape (tableau de preuves du MVP 1),
# MAGIC relus dans les tables Delta apres l'arret du simulateur (preuve de persistance).

# COMMAND ----------

dbutils.widgets.text("transaction_ids", "", "transaction_id de la rafale (separes par des virgules)")

# COMMAND ----------

from pyspark.sql import functions as F

ids = [t.strip() for t in dbutils.widgets.get("transaction_ids").split(",") if t.strip()]
assert ids, "renseignez le widget transaction_ids avec la sortie de tests/trace_rafale.py"
print(f"{len(ids)} transactions suivies")

def sel(table):
    return spark.table(table).filter(F.col("transaction_id").isin(ids))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parcours de la rafale

# COMMAND ----------

bronze = sel("tpe_fraud.bronze.transactions").select(
    "transaction_id", "card_id", "timestamp", "amount", "suspect", "raison_suspect", "gateway_id", "_source_file")
silver = sel("tpe_fraud.silver.transactions").select("transaction_id", "is_fraud", "label_statut")
gold = sel("tpe_fraud.gold.features_tx").select("transaction_id", "nb_tx_5min", "ratio_montant_moyenne")
score = sel("tpe_fraud.gold.scores_fraude").select(
    "transaction_id", F.round("score", 3).alias("score"), "prediction", "jeu", "modele")

parcours = (bronze.join(silver, "transaction_id", "left")
                  .join(gold, "transaction_id", "left")
                  .join(score, "transaction_id", "left")
                  .orderBy("timestamp", "transaction_id"))
p = parcours.toPandas()
display(parcours)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verifications

# COMMAND ----------

assert len(p) == len(ids), f"ECART : {len(p)} transactions trouvees dans Bronze sur {len(ids)}"
print(f"OK Edge -> Bronze : {len(p)} transactions sur {len(ids)}")

assert p["card_id"].nunique() == 1, "ECART : la rafale doit porter sur une seule carte"
n_susp = int(p["suspect"].sum())
assert n_susp > 0, "ECART : aucune transaction de la rafale n'est marquee suspecte par l'Edge"
print(f"OK Edge : {n_susp} transactions marquees suspectes ({p['raison_suspect'].dropna().unique().tolist()})")

assert p["is_fraud"].notna().all() and (p["is_fraud"] == 1).all(), "ECART : label is_fraud manquant ou different de 1"
print(f"OK Silver : les {len(p)} transactions ont is_fraud = 1")

assert p["nb_tx_5min"].notna().all(), "ECART : features manquantes dans Gold"
assert p["nb_tx_5min"].is_monotonic_increasing, "ECART : nb_tx_5min devrait augmenter le long de la rafale"
print(f"OK Gold : nb_tx_5min passe de {int(p['nb_tx_5min'].min())} a {int(p['nb_tx_5min'].max())}")

assert p["score"].notna().all(), "ECART : transactions sans score"
n_pred = int(p["prediction"].sum())
print(f"OK Modele : {n_pred} transactions sur {len(p)} predites frauduleuses par {p['modele'].iloc[0]} "
      f"(jeu : {p['jeu'].unique().tolist()}, score moyen {p['score'].mean():.3f})")
print(f"   dont {int(((p['prediction'] == 1) & (~p['suspect'])).sum())} que la regle de l'Edge n'avait pas marquees")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tableau de preuves du MVP 1 (relu dans les tables Delta)
# MAGIC Les comptages du simulateur, de Mosquitto, de l'Edge et de l'envoi viennent des fichiers JSON
# MAGIC du PC (`counts.json`, `edge_stats.json`, `upload_report.json`) et sont reportes dans le README.

# COMMAND ----------

def n(table, condition=None):
    d = spark.table(table)
    return d.filter(condition).count() if condition else d.count()

preuves = [
    ("Auto Loader", "bronze.transactions", n("tpe_fraud.bronze.transactions")),
    ("Auto Loader", "quarantaine.rejets (Edge)", n("tpe_fraud.quarantaine.rejets", "niveau_rejet = 'Edge'")),
    ("Batch banque", "bronze.clients", n("tpe_fraud.bronze.clients")),
    ("Batch banque", "bronze.cartes", n("tpe_fraud.bronze.cartes")),
    ("Batch banque", "bronze.commercants", n("tpe_fraud.bronze.commercants")),
    ("Batch banque", "bronze.fraudes_confirmees", n("tpe_fraud.bronze.fraudes_confirmees")),
    ("Silver", "silver.transactions", n("tpe_fraud.silver.transactions")),
    ("Silver", "quarantaine.rejets (Silver)", n("tpe_fraud.quarantaine.rejets", "niveau_rejet = 'Silver'")),
    ("Silver", "is_fraud = 1", n("tpe_fraud.silver.transactions", "is_fraud = 1")),
    ("Silver", "transactions etiquetees", n("tpe_fraud.silver.transactions", "is_fraud IS NOT NULL")),
    ("Gold", "gold.features_tx", n("tpe_fraud.gold.features_tx")),
    ("KPIs", "gold.kpi_resume", n("tpe_fraud.gold.kpi_resume")),
    ("Modele", "gold.resultats_modeles", n("tpe_fraud.gold.resultats_modeles")),
    ("Modele", "gold.scores_fraude", n("tpe_fraud.gold.scores_fraude")),
]
display(spark.createDataFrame(preuves, "etape string, table string, lignes long"))

assert preuves[0][2] == preuves[6][2] + preuves[7][2] + (
    spark.table("tpe_fraud.bronze.transactions").count()
    - spark.table("tpe_fraud.bronze.transactions").select("transaction_id").distinct().count()), \
    "ECART : Bronze != Silver + rejets Silver + doublons"
assert preuves[6][2] == preuves[10][2] == preuves[13][2], "ECART : Silver, features et scores n'ont pas le meme nombre de lignes"
print("OK : comptages coherents de Bronze jusqu'aux scores du modele")
