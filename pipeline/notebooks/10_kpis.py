# Databricks notebook source
# MAGIC %md
# MAGIC # 10 - KPIs SQL : fraude, qualite de l'Edge, fausses alertes
# MAGIC
# MAGIC **Entrees** : `tpe_fraud.gold.kpi_heure_commercant`, `tpe_fraud.silver.transactions`,
# MAGIC `tpe_fraud.bronze.transactions`, `tpe_fraud.quarantaine.rejets`
# MAGIC **Sortie** : `tpe_fraud.gold.kpi_resume` (une ligne par KPI, recalculee a chaque lancement)
# MAGIC
# MAGIC | KPI | Formule |
# MAGIC |---|---|
# MAGIC | Taux de fraude | transactions frauduleuses / transactions etiquetees |
# MAGIC | Taux de rejet de l'Edge | messages rejetes par l'Edge / messages recus par l'Edge |
# MAGIC | Taux de fausses alertes de la baseline | transactions legitimes marquees suspectes / transactions etiquetees marquees suspectes |
# MAGIC
# MAGIC KPIs complementaires : taux de detection de l'Edge (rappel de la baseline) et montant frauduleux intercepte par l'Edge.
# MAGIC
# MAGIC **Widget** `messages_recus` : valeur `received` de `data/sim/edge_stats.json` (8397 avec la graine 42).
# MAGIC Ce nombre ne peut pas etre calcule dans Databricks : les 41 doublons retires par l'Edge n'y arrivent jamais.
# MAGIC
# MAGIC **Verification** : le taux de fraude est recalcule a la main (pandas) sur un commercant, a partir de Silver.

# COMMAND ----------

dbutils.widgets.text("messages_recus", "8397", "Messages recus par l'Edge (edge_stats.json)")

# COMMAND ----------

from pyspark.sql import functions as F

KPI_AGG = "tpe_fraud.gold.kpi_heure_commercant"
SILVER = "tpe_fraud.silver.transactions"
BRONZE = "tpe_fraud.bronze.transactions"
REJETS = "tpe_fraud.quarantaine.rejets"
RESUME = "tpe_fraud.gold.kpi_resume"

kpis = []   # (kpi, formule, numerateur, denominateur)

def pct(num, den):
    return num / den if den else None

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 1 : taux de fraude
# MAGIC Seules les transactions **etiquetees** (`is_fraud` = 0 ou 1) comptent au denominateur :
# MAGIC une transaction trop recente n'est pas encore une transaction legitime.

# COMMAND ----------

r = spark.sql(f"""
    SELECT SUM(nb_fraudes)    AS fraudes,
           SUM(nb_etiquetees) AS etiquetees,
           SUM(nb_transactions) AS transactions
    FROM {KPI_AGG}
""").first()

taux_fraude = pct(r.fraudes, r.etiquetees)
print(f"taux de fraude = {r.fraudes} / {r.etiquetees} = {taux_fraude:.2%}")
print(f"transactions non etiquetees (trop recentes) : {r.transactions - r.etiquetees}")
kpis.append(("taux_fraude", "fraudes / transactions etiquetees", r.fraudes, r.etiquetees))

# COMMAND ----------

display(spark.sql(f"""
    SELECT DATE(heure) AS jour,
           SUM(nb_fraudes) AS fraudes,
           SUM(nb_etiquetees) AS etiquetees,
           ROUND(SUM(nb_fraudes) / NULLIF(SUM(nb_etiquetees), 0), 4) AS taux_fraude
    FROM {KPI_AGG}
    GROUP BY DATE(heure)
    ORDER BY jour
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 2 : taux de rejet de l'Edge

# COMMAND ----------

recus = int(dbutils.widgets.get("messages_recus"))
n_rejets_edge = spark.table(REJETS).filter("niveau_rejet = 'Edge'").count()
n_valides = spark.table(BRONZE).count()

taux_rejet = pct(n_rejets_edge, recus)
print(f"taux de rejet de l'Edge = {n_rejets_edge} / {recus} = {taux_rejet:.2%}")
print(f"controle : recus - valides - rejetes = {recus - n_valides - n_rejets_edge} doublons retires par l'Edge")
kpis.append(("taux_rejet_edge", "rejets Edge / messages recus par l'Edge", n_rejets_edge, recus))

# COMMAND ----------

display(spark.sql(f"""
    SELECT raison_rejet, COUNT(*) AS nb,
           ROUND(COUNT(*) / {recus}, 4) AS part_des_messages_recus
    FROM {REJETS}
    WHERE niveau_rejet = 'Edge'
    GROUP BY raison_rejet
    ORDER BY nb DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI 3 : taux de fausses alertes de la baseline (regle de rafale de l'Edge)
# MAGIC Calcule sur les transactions etiquetees seulement. C'est aussi 1 - precision de la baseline.

# COMMAND ----------

r = spark.sql(f"""
    SELECT SUM(nb_suspectes_legitimes) AS fausses_alertes,
           SUM(nb_suspectes_fraude)     AS vraies_alertes,
           SUM(nb_suspectes_edge)       AS suspectes_total,
           SUM(nb_fraudes)              AS fraudes
    FROM {KPI_AGG}
""").first()

suspectes_etiquetees = r.fausses_alertes + r.vraies_alertes
taux_fa = pct(r.fausses_alertes, suspectes_etiquetees)
print(f"taux de fausses alertes = {r.fausses_alertes} / {suspectes_etiquetees} = {taux_fa:.2%}")
print(f"suspectes non etiquetees (trop recentes) : {r.suspectes_total - suspectes_etiquetees}")
kpis.append(("taux_fausses_alertes_baseline", "suspectes legitimes / suspectes etiquetees",
             r.fausses_alertes, suspectes_etiquetees))

# KPI complementaire : part des fraudes vues par l'Edge
taux_detection = pct(r.vraies_alertes, r.fraudes)
print(f"taux de detection de l'Edge (rappel) = {r.vraies_alertes} / {r.fraudes} = {taux_detection:.2%}")
kpis.append(("taux_detection_edge", "suspectes frauduleuses / fraudes", r.vraies_alertes, r.fraudes))

# COMMAND ----------

# MAGIC %md
# MAGIC ## KPI complementaire : montant frauduleux intercepte par l'Edge

# COMMAND ----------

r = spark.sql(f"""
    SELECT SUM(CASE WHEN is_fraud = 1 THEN amount ELSE 0 END)                    AS montant_fraude,
           SUM(CASE WHEN is_fraud = 1 AND suspect THEN amount ELSE 0 END)        AS montant_intercepte
    FROM {SILVER}
""").first()

part_montant = pct(float(r.montant_intercepte), float(r.montant_fraude))
print(f"montant frauduleux : {float(r.montant_fraude):,.2f} MAD | marque suspect par l'Edge : "
      f"{float(r.montant_intercepte):,.2f} MAD ({part_montant:.2%})")
kpis.append(("part_montant_fraude_intercepte", "montant fraude suspect / montant fraude",
             float(r.montant_intercepte), float(r.montant_fraude)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table de synthese `gold.kpi_resume`

# COMMAND ----------

resume = spark.createDataFrame(
    [(k, f, float(n), float(d), pct(float(n), float(d))) for k, f, n, d in kpis],
    "kpi string, formule string, numerateur double, denominateur double, valeur double",
).withColumn("_calcule_le", F.current_timestamp())

(resume.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").saveAsTable(RESUME))
display(spark.table(RESUME))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification a la main
# MAGIC On prend le commercant qui a le plus de fraudes et on recalcule son taux de fraude
# MAGIC en pandas, directement a partir de Silver (sans passer par l'agregat Gold).

# COMMAND ----------

marchand = spark.sql(f"""
    SELECT merchant_id FROM {KPI_AGG}
    GROUP BY merchant_id ORDER BY SUM(nb_fraudes) DESC, merchant_id LIMIT 1
""").first()[0]

# 1) a la main, depuis Silver
pdf = spark.table(SILVER).filter(F.col("merchant_id") == marchand).select("is_fraud").toPandas()
etiq = pdf["is_fraud"].notna().sum()
fraud = (pdf["is_fraud"] == 1).sum()
taux_main = fraud / etiq

# 2) par la requete SQL sur l'agregat Gold
r = spark.sql(f"""
    SELECT SUM(nb_fraudes) AS f, SUM(nb_etiquetees) AS e
    FROM {KPI_AGG} WHERE merchant_id = '{marchand}'
""").first()
taux_sql = r.f / r.e

print(f"commercant {marchand} : a la main {fraud}/{etiq} = {taux_main:.4%} | SQL {r.f}/{r.e} = {taux_sql:.4%}")
assert fraud == r.f and etiq == r.e, "ECART entre le calcul a la main et la requete SQL"
print("OK : le taux de fraude recalcule a la main correspond a la requete SQL")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification globale

# COMMAND ----------

n_silver = spark.table(SILVER).count()
n_etiq_silver = spark.table(SILVER).filter("is_fraud IS NOT NULL").count()
n_fraud_silver = spark.table(SILVER).filter("is_fraud = 1").count()
k = {row.kpi: row for row in spark.table(RESUME).collect()}

assert k["taux_fraude"].numerateur == n_fraud_silver, "ECART fraudes"
assert k["taux_fraude"].denominateur == n_etiq_silver, "ECART transactions etiquetees"
print(f"OK : KPIs coherents avec Silver ({n_silver} transactions, {n_etiq_silver} etiquetees, {n_fraud_silver} fraudes)")
