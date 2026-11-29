# Databricks notebook source
# MAGIC %md
# MAGIC # 11 - Baseline (regle de l'Edge) contre modeles de classification
# MAGIC
# MAGIC **Entree** : `tpe_fraud.gold.features_tx`
# MAGIC **Sorties** :
# MAGIC - `tpe_fraud.gold.resultats_modeles` : metriques de test de la baseline et de chaque modele
# MAGIC - `tpe_fraud.gold.scores_fraude` : score de fraude de chaque transaction par le meilleur modele
# MAGIC - une experience MLflow (parametres et metriques de chaque essai)
# MAGIC
# MAGIC **Methode**
# MAGIC - transactions sans label (`non_etiquete`) exclues de l'entrainement et du test ;
# MAGIC - split **chronologique** : les 70 % les plus anciens pour l'entrainement, les 30 % les plus recents pour le test ;
# MAGIC - baseline = colonne `suspect` (regle de rafale de l'Edge) utilisee comme prediction ;
# MAGIC - modeles Spark MLlib (entrainement distribue) : regression logistique et Gradient Boosted Trees ;
# MAGIC - chaque modele **avec et sans** la feature `suspect`, pour mesurer l'apport de la regle de l'Edge ;
# MAGIC - desequilibre des classes : poids calcules **sur l'entrainement seulement** ;
# MAGIC - metriques sur le test : precision, rappel, F1, aire sous la courbe precision-rappel, matrice de confusion.
# MAGIC
# MAGIC **Limite a garder en tete** : les fraudes sont injectees par le simulateur et faciles a separer
# MAGIC (par exemple, aucune transaction legitime la nuit). Des scores tres eleves ne prouvent pas la qualite du modele.

# COMMAND ----------

dbutils.widgets.text("part_entrainement", "0.7", "Part chronologique pour l'entrainement")
dbutils.widgets.text("seuil", "0.5", "Seuil de decision sur le score")

# COMMAND ----------

import mlflow
import pandas as pd
from pyspark.sql import functions as F
from sklearn.metrics import (average_precision_score, confusion_matrix,
                             f1_score, precision_score, recall_score)

FEATURES = "tpe_fraud.gold.features_tx"
RESULTATS = "tpe_fraud.gold.resultats_modeles"
SCORES = "tpe_fraud.gold.scores_fraude"

PART_TRAIN = float(dbutils.widgets.get("part_entrainement"))
SEUIL = float(dbutils.widgets.get("seuil"))

mlflow.autolog(disable=True)
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/tpe_fraud_modele")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Preparation des features
# MAGIC `ratio_montant_moyenne` est vide pour la premiere transaction d'une carte : on le remplace par 1
# MAGIC (montant egal a l'habitude) et on ajoute `a_historique` pour que le modele sache qu'il n'y avait pas d'historique.

# COMMAND ----------

MODES = ["puce", "sans_contact", "bande_magnetique", "saisie_manuelle"]

df = (spark.table(FEATURES)
      .withColumn("ts", F.col("timestamp").cast("long"))
      .withColumn("a_historique", F.col("ratio_montant_moyenne").isNotNull().cast("int"))
      .withColumn("ratio_montant_moyenne", F.coalesce("ratio_montant_moyenne", F.lit(1.0)))
      .withColumn("pin_verifie", F.col("pin_verified").cast("int"))
      .withColumn("auth_refusee", (F.col("auth_response") == "refusee").cast("int"))
      .withColumn("suspect_edge", F.coalesce(F.col("suspect").cast("int"), F.lit(0))))
for m in MODES:
    df = df.withColumn(f"mode_{m}", (F.col("entry_mode") == m).cast("int"))

FEATS_SANS_EDGE = (["ratio_montant_moyenne", "a_historique", "nb_tx_5min", "nb_tx_passees",
                    "heure", "est_nuit", "jour_semaine", "ratio_plafond", "carte_bloquee",
                    "pin_verifie", "auth_refusee"] + [f"mode_{m}" for m in MODES])
FEATS_AVEC_EDGE = FEATS_SANS_EDGE + ["suspect_edge"]

df = df.fillna(0, subset=FEATS_AVEC_EDGE).withColumn("label", F.col("is_fraud").cast("double"))
etiquetees = df.filter("is_fraud IS NOT NULL")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Split chronologique

# COMMAND ----------

t_coupure = etiquetees.approxQuantile("ts", [PART_TRAIN], 0.0)[0]
train = etiquetees.filter(F.col("ts") < t_coupure)
test = etiquetees.filter(F.col("ts") >= t_coupure)

def resume(d):
    r = d.agg(F.count(F.lit(1)).alias("n"), F.sum("label").alias("fraudes"),
              F.min("timestamp").alias("debut"), F.max("timestamp").alias("fin")).first()
    return r

rt, rs = resume(train), resume(test)
print(f"entrainement : {rt.n} transactions, {int(rt.fraudes)} fraudes, du {rt.debut} au {rt.fin}")
print(f"test         : {rs.n} transactions, {int(rs.fraudes)} fraudes, du {rs.debut} au {rs.fin}")

assert rt.fin < rs.debut, "ECART : le test doit etre strictement posterieur a l'entrainement"
assert rt.n + rs.n == etiquetees.count(), "ECART : des transactions etiquetees sont perdues"
assert rt.fraudes > 0 and rs.fraudes > 0, "Il faut des fraudes dans l'entrainement et dans le test"
print("OK : split chronologique sans chevauchement")

# poids de classe, calcules sur l'entrainement seulement
n_pos, n_neg = rt.fraudes, rt.n - rt.fraudes
poids_fraude = n_neg / n_pos
train = train.withColumn("poids", F.when(F.col("label") == 1, F.lit(poids_fraude)).otherwise(F.lit(1.0)))
print(f"poids d'une fraude a l'entrainement : {poids_fraude:.1f}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Fonction d'evaluation (sur le test uniquement)

# COMMAND ----------

resultats = []

def evaluer(nom, y, score, prediction, params=None):
    tn, fp, fn, tp = confusion_matrix(y, prediction, labels=[0, 1]).ravel()
    m = {
        "precision": precision_score(y, prediction, zero_division=0),
        "rappel": recall_score(y, prediction, zero_division=0),
        "f1": f1_score(y, prediction, zero_division=0),
        "aire_pr": average_precision_score(y, score),
        "tp": int(tp), "fp": int(fp), "fn": int(fn), "tn": int(tn),
    }
    resultats.append({"modele": nom, **m})
    with mlflow.start_run(run_name=nom):
        mlflow.log_params({"part_entrainement": PART_TRAIN, "seuil": SEUIL,
                           "n_train": rt.n, "n_test": rs.n, **(params or {})})
        mlflow.log_metrics({k: float(v) for k, v in m.items()})
    print(f"{nom:28s} precision={m['precision']:.3f} rappel={m['rappel']:.3f} "
          f"F1={m['f1']:.3f} aire_PR={m['aire_pr']:.3f} | TP={tp} FP={fp} FN={fn} TN={tn}")
    return m

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Baseline : la regle de rafale de l'Edge

# COMMAND ----------

base = test.select("label", "suspect_edge").toPandas()
evaluer("baseline_regle_edge", base["label"].astype(int), base["suspect_edge"], base["suspect_edge"],
        {"type": "regle", "regle": "plus de 5 tx par carte en 2 min"})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Modeles Spark MLlib
# MAGIC Test rapide d'abord : si MLlib ne fonctionne pas sur le calcul serverless, la cellule l'indique.

# COMMAND ----------

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.functions import vector_to_array

# test rapide de MLlib sur quelques lignes
_essai = Pipeline(stages=[VectorAssembler(inputCols=["heure"], outputCol="f"),
                          LogisticRegression(featuresCol="f", labelCol="label", maxIter=5)])
_essai.fit(train.limit(500))
print("OK : Spark MLlib fonctionne sur ce calcul")

# COMMAND ----------

def construire(type_modele, feats):
    assembleur = VectorAssembler(inputCols=feats, outputCol="features_brutes")
    if type_modele == "logreg":
        return Pipeline(stages=[
            assembleur,
            StandardScaler(inputCol="features_brutes", outputCol="features"),
            LogisticRegression(featuresCol="features", labelCol="label", weightCol="poids",
                               maxIter=100, regParam=0.01)])
    return Pipeline(stages=[
        assembleur,
        GBTClassifier(featuresCol="features_brutes", labelCol="label", weightCol="poids",
                      maxIter=50, maxDepth=4, seed=42)])

modeles = {}
for type_modele in ["logreg", "gbt"]:
    for variante, feats in [("avec_suspect", FEATS_AVEC_EDGE), ("sans_suspect", FEATS_SANS_EDGE)]:
        nom = f"{type_modele}_{variante}"
        modele = construire(type_modele, feats).fit(train)
        pred = (modele.transform(test)
                .withColumn("score", vector_to_array("probability")[1])
                .select("label", "score")
                .toPandas())
        y = pred["label"].astype(int)
        evaluer(nom, y, pred["score"], (pred["score"] >= SEUIL).astype(int),
                {"type": type_modele, "variante": variante, "n_features": len(feats)})
        modeles[nom] = (modele, feats)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Comparaison

# COMMAND ----------

res = spark.createDataFrame(pd.DataFrame(resultats)).withColumn("_calcule_le", F.current_timestamp())
(res.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(RESULTATS))
display(spark.table(RESULTATS).orderBy(F.desc("f1"), F.desc("aire_pr")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Importance des variables (Gradient Boosted Trees, sans suspect)

# COMMAND ----------

try:
    gbt = modeles["gbt_sans_suspect"][0].stages[-1]
    imp = gbt.featureImportances.toArray()
    display(spark.createDataFrame(
        pd.DataFrame({"feature": FEATS_SANS_EDGE, "importance": imp}).sort_values("importance", ascending=False)))
except Exception as e:
    print(f"importance des variables non disponible sur ce calcul : {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Scores du meilleur modele
# MAGIC Meilleur modele = meilleur F1 sur le test (puis meilleure aire PR). Il note toutes les transactions,
# MAGIC y compris les recentes sans label : c'est ce que verrait l'equipe anti-fraude.

# COMMAND ----------

meilleur = max((r for r in resultats if r["modele"] in modeles), key=lambda r: (r["f1"], r["aire_pr"]))["modele"]
modele, feats = modeles[meilleur]
print(f"meilleur modele : {meilleur}")

scores = (modele.transform(df)
          .withColumn("score", vector_to_array("probability")[1])
          .withColumn("prediction", (F.col("score") >= SEUIL).cast("int"))
          .withColumn("jeu", F.when(F.col("is_fraud").isNull(), "non_etiquete")
                              .when(F.col("ts") < t_coupure, "entrainement")
                              .otherwise("test"))
          .select("transaction_id", "card_id", "merchant_id", "timestamp", "amount",
                  "suspect", "is_fraud", "jeu", "score", "prediction",
                  F.lit(meilleur).alias("modele"), F.lit(SEUIL).alias("seuil"),
                  F.current_timestamp().alias("_calcule_le")))

(scores.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(SCORES))
display(spark.table(SCORES).groupBy("jeu").agg(
    F.count(F.lit(1)).alias("nb"), F.sum("prediction").alias("predites_fraude"),
    F.sum(F.coalesce("is_fraud", F.lit(0))).alias("fraudes_connues")).orderBy("jeu"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

n_feat = spark.table(FEATURES).count()
n_scores = spark.table(SCORES).count()
assert n_scores == n_feat, f"ECART : scores={n_scores}, features={n_feat}"
r = spark.table(RESULTATS)
assert r.count() == 5, "ECART : il faut la baseline et 4 modeles"
n_test_res = r.select((F.col("tp") + F.col("fp") + F.col("fn") + F.col("tn")).alias("n")).distinct().collect()
assert len(n_test_res) == 1 and n_test_res[0]["n"] == rs.n, "ECART : toutes les metriques ne portent pas sur le meme test"
print(f"OK : {n_scores} transactions notees ; baseline et 4 modeles evalues sur les memes {rs.n} transactions de test")
