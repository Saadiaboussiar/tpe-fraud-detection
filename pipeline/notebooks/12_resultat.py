# Databricks notebook source
# MAGIC %md
# MAGIC # 12 - Resultat visible : KPIs et detection de la fraude
# MAGIC
# MAGIC **Entrees** (tables Gold) : `kpi_resume`, `resultats_modeles`, `scores_fraude`
# MAGIC **Sortie** : trois graphiques et un tableau, sans nouvelle table
# MAGIC
# MAGIC 1. les KPIs de l'etape 10 ;
# MAGIC 2. la baseline (regle de l'Edge) contre les modeles, sur le test ;
# MAGIC 3. par jour de la periode de test : fraudes confirmees, fraudes vues par l'Edge, fraudes vues par le meilleur modele ;
# MAGIC 4. les fraudes de test manquees par l'Edge et retrouvees par le modele.

# COMMAND ----------

import matplotlib.pyplot as plt
from pyspark.sql import functions as F

G = "tpe_fraud.gold"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. KPIs (etape 10)

# COMMAND ----------

kpi = spark.table(f"{G}.kpi_resume").toPandas()
kpi["valeur_%"] = (kpi["valeur"] * 100).round(2)
display(spark.createDataFrame(kpi[["kpi", "formule", "numerateur", "denominateur", "valeur_%"]]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Baseline contre modeles (jeu de test)

# COMMAND ----------

res = spark.table(f"{G}.resultats_modeles").toPandas().set_index("modele")
ordre = ["baseline_regle_edge", "logreg_sans_suspect", "logreg_avec_suspect",
         "gbt_sans_suspect", "gbt_avec_suspect"]
res = res.loc[[m for m in ordre if m in res.index]]

ax = res[["precision", "rappel", "f1"]].plot.bar(figsize=(10, 4.5), rot=20)
ax.set_ylim(0, 1.05)
ax.set_ylabel("valeur sur le test")
ax.set_title("Regle de l'Edge contre modeles MLlib (test chronologique)")
ax.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.show()

display(spark.createDataFrame(res.reset_index()[["modele", "precision", "rappel", "f1", "aire_pr", "tp", "fp", "fn", "tn"]]))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Par jour, sur la periode de test

# COMMAND ----------

scores = spark.table(f"{G}.scores_fraude")
modele = scores.select("modele").first()[0]

jour = (scores.filter("jeu = 'test'")
        .groupBy(F.to_date("timestamp").alias("jour"))
        .agg(F.sum("is_fraud").alias("fraudes_confirmees"),
             F.sum(F.when((F.col("is_fraud") == 1) & F.col("suspect"), 1).otherwise(0)).alias("vues_par_edge"),
             F.sum(F.when((F.col("is_fraud") == 1) & (F.col("prediction") == 1), 1).otherwise(0)).alias("vues_par_modele"),
             F.sum(F.when((F.col("is_fraud") == 0) & (F.col("prediction") == 1), 1).otherwise(0)).alias("fausses_alertes_modele"))
        .orderBy("jour")
        .toPandas()
        .set_index("jour"))

ax = jour[["fraudes_confirmees", "vues_par_edge", "vues_par_modele"]].plot(
    figsize=(10, 4.5), marker="o")
ax.set_ylabel("nombre de transactions")
ax.set_title(f"Fraudes par jour (test) : Edge contre modele {modele}")
ax.grid(alpha=0.3)
plt.tight_layout()
plt.show()

display(spark.createDataFrame(jour.reset_index()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Fraudes manquees par l'Edge et retrouvees par le modele

# COMMAND ----------

retrouvees = (scores.filter("jeu = 'test' AND is_fraud = 1 AND NOT suspect AND prediction = 1")
              .select("transaction_id", "card_id", "merchant_id", "timestamp", "amount",
                      F.round("score", 3).alias("score"))
              .orderBy(F.desc("amount")))
print(f"fraudes de test manquees par l'Edge et retrouvees par {modele} : {retrouvees.count()}")
display(retrouvees.limit(15))
