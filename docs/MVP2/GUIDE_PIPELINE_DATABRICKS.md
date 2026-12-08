# Étapes d'exécution : de l'Edge à Databricks (MVP 2)

```
generate_bank.py -> run_gateways.py + simulate_tpe.py -> upload.py --reset --yes -> notebooks 06a, 06b, 06c
```

Partie A : poste local (PowerShell, `.venv` activé). Partie B : Databricks.

---

## Partie A : poste local

### A1. Démarrer Mosquitto (si ce n'est pas déjà fait)

```powershell
docker compose up -d
```

### A2. Repartir d'un dossier local propre

```powershell
Remove-Item -Recurse -Force data\edge_out, data\sim -ErrorAction SilentlyContinue
Remove-Item data\upload_state.json -ErrorAction SilentlyContinue
```

### A3. Générer la banque (10 villes)

```powershell
python generator/generate_bank.py
```

### A4. Lancer les passerelles Edge (terminal 1)

```powershell
python edge/run_gateways.py --idle 15
```

Attendre que les messages `Edge pret` s'affichent **avant** l'étape A5, sinon Mosquitto jette les messages envoyés sans abonné. Les passerelles s'arrêtent d'elles-mêmes 15 s après le dernier message.

### A5. Lancer le simulateur de TPE (terminal 2)

```powershell
python simulator/simulate_tpe.py
```

Environ 534 000 messages avec les paramètres par défaut, 1 à 2 minutes. Il écrit aussi `data/bank/fraudes_confirmees.csv`.

### A6. Vérifier que rien n'a été perdu

Dans le terminal 1, le bilan de `run_gateways.py` doit se terminer par :

```
TOUT EST COHERENT
```

Sinon, **ne pas envoyer** (voir Dépannage).

### A7. Envoyer vers Databricks

```powershell
python edge/upload.py --reset --yes
```

`--reset` vide les Volumes `iot` et `bank`, supprime `data/upload_state.json`, puis envoie tous les fichiers terminés. Sans `--yes`, il faut taper `SUPPRIMER`. Pour simuler sans rien supprimer : `--reset --dry-run`.

**À la fin, la sortie affiche la ligne dont la personne Databricks a besoin :**

```
Total depuis le debut : {'transactions': {'files': .., 'rows': 24504, 'bytes': ..},
                         'etat_tpe':     {'files': .., 'rows': 504000, 'bytes': ..},
                         'rejets':       {'files': .., 'rows': 4400, 'bytes': ..},
                         'bank':         {'files': 6, 'rows': .., 'bytes': ..}}
```

Le même contenu est dans `data/upload_databricks_report.json`, section `totals_since_start`.

### Valeurs des widgets `expected_rows` des notebooks

Les widgets Databricks se remplissent avec les `rows` de cette sortie :

| Notebook | Dossier de la sortie | Valeur du widget `expected_rows` |
|---|---|---|
| `06a_autoloader_transactions` | `transactions` | `rows` de `transactions` |
| `06b_autoloader_rejets` | `rejets` | `rows` de `rejets` (rejets des transactions **et** de la télémétrie) |
| `06c_autoloader_etat_tpe` | `etat_tpe` | `rows` de `etat_tpe` |

> Valeurs de référence avec les paramètres par défaut (graine 42, 35 jours, télémétrie toutes les 5 min) : transactions **24 504**, etat_tpe **504 000**, rejets **4 400**. Elles changent si les paramètres changent : se fier à la sortie d'`upload.py`. Après un `--reset`, les totaux repartent de zéro et correspondent exactement à cet envoi.

---

## Partie B : Databricks

### B1. Vider les tables et les checkpoints (avant chaque nouveau chargement complet)

`upload.py --reset` ne vide que les Volumes. Sans ce nettoyage, les nouveaux fichiers s'ajoutent **aux anciennes lignes**.

```python
for t in ["tpe_fraud.bronze.transactions", "tpe_fraud.bronze.etat_tpe",
          "tpe_fraud.quarantaine.rejets"]:
    spark.sql(f"DROP TABLE IF EXISTS {t}")
for c in ["bronze_transactions", "bronze_etat_tpe", "quarantaine_rejets"]:
    dbutils.fs.rm(f"/Volumes/tpe_fraud/landing/checkpoints/{c}", True)
```

**Un checkpoint ne se supprime jamais sans sa table, ni une table sans son checkpoint.**

### B2. Exécuter les notebooks, dans cet ordre

Pour chacun : renseigner le widget `expected_rows` (tableau ci-dessus), puis « Run all ».

1. **`06a_autoloader_transactions`** : `iot/transactions` vers `tpe_fraud.bronze.transactions`.
2. **`06b_autoloader_rejets`** : `iot/rejets` vers `tpe_fraud.quarantaine.rejets` (colonne `flux` = `transactions` ou `etat_tpe`).
3. **`06c_autoloader_etat_tpe`** : `iot/etat_tpe` vers `tpe_fraud.bronze.etat_tpe`.

Résultat attendu à la fin de chacun :

```
OK : Bronze = <N> lignes, comme le rapport d'envoi
```

Une `AssertionError: ECART ...` signifie que le nombre de lignes chargées diffère de celui envoyé (voir Dépannage).

### B3. Chargement des CSV de la banque

Les CSV (`clients`, `cartes`, `commercants`, `villes`, `terminaux`, `fraudes_confirmees`) sont dans le Volume `bank`. *(À compléter : nom du notebook qui les charge en tables Bronze, et ordre d'exécution par rapport aux notebooks 06.)*

---

## Dépannage

| Symptôme | Cause probable | Que faire |
|---|---|---|
| `python edge/gateway.py` reste bloqué sur « abonnement à `tpe/+/transactions` » | Lancé sans `--ville` : mode MVP 1, ne reçoit rien du simulateur MVP 2 | Utiliser `run_gateways.py`, ou `gateway.py --ville Agadir` pour une seule ville |
| `Mosquitto injoignable sur localhost:1883` | Mosquitto n'est pas démarré | A1 : `docker compose up -d` |
| `run_gateways.py` : `AU MOINS UNE PASSERELLE EST EN ECART` | Passerelles lancées après le simulateur, ou messages perdus | Reprendre à partir de A2, passerelles d'abord. Si le volume est en cause : `simulate_tpe.py --telemetry-interval 15` |
| Les passerelles ne s'arrêtent pas | Elles attendent 15 s sans message | Patienter (un `Ctrl+C` rend le bilan incomplet : refaire proprement) |
| `ECHEC ... taille distante != taille locale` | Envoi interrompu | `upload.py` réessaie 3 fois ; relancer `python edge/upload.py` (sans `--reset`) n'envoie que ce qui manque |
| `AssertionError: ECART` dans un notebook 06 | Mauvaise valeur dans le widget, ou tables/checkpoints non vidés | Revérifier la valeur dans la sortie d'`upload.py` ; refaire B1 puis B2 |
| Lignes en double en Bronze | Checkpoint supprimé sans la table, ou envoi sans `--reset` | Refaire B1 (tables et checkpoints ensemble), puis A7 et B2 |
| `RecursionError` en lançant `upload.py` | `edge/upload.py` contient par erreur le fichier de test | Y remettre le vrai script ; le test va dans `tests/test_upload_reset.py` |

## Rappels

- **Ordre des terminaux** : passerelles (A4) d'abord, simulateur (A5) ensuite.
- **Ne jamais envoyer** si le bilan A6 n'indique pas `TOUT EST COHERENT`.
- **Le label `is_fraud` n'existe pas dans les messages.** Il se calcule plus tard en Silver à partir de `fraudes_confirmees.csv`, par jointure sur `transaction_id`.
- **Relancer un envoi complet** : A2 à A7, puis B1 et B2, toujours dans cet ordre.