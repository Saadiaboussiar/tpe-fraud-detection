# Card Fraud Detection on a POS Terminal Network

IoT–Edge–Cloud and Big Data project · ENSA Agadir
Group: Saadia BOUSSIAR, Ouissal MAOUN, Nisrine BOULAKHBAR, Yassmine OUKHRIS

This repository contains a card-fraud detection platform for a network of simulated payment terminals (POS, called "TPE" in French): terminal simulation, Edge processing, transport to Databricks, Delta tables (Bronze, Quarantine), then Silver, Gold, KPIs and the model.

> **Progress (MVP 1)**
>
> | Task | Content | Status |
> |---|---|---|
> | Task 1 | Steps 0 to 6: generator, simulator, Mosquitto, Edge, upload, Auto Loader into Bronze and Quarantine | **Done** |
> | Task 2 | Steps 7 to 9: bank Bronze tables, Silver (`is_fraud` label), Gold (features) | **Done** |
> | Task 3 | Steps 10 to 13: SQL KPIs, baseline and model, visible result, end-to-end tests | **Done** |

## 1. MVP 1 architecture

```mermaid
flowchart LR
    SIM[TPE simulator<br/>Python] -->|MQTT QoS 1| MQ[Mosquitto<br/>Docker]
    MQ --> EDGE[Edge<br/>validate, deduplicate, burst rule]
    EDGE --> PQ[Local Parquet<br/>transactions + rejects]
    GEN[Bank generator<br/>CSV] --> UP
    PQ --> UP[upload.py]
    UP --> VOL[Databricks Volumes<br/>landing/iot, landing/bank]
    VOL -->|Auto Loader| BR[Bronze<br/>tpe_fraud.bronze.transactions]
    VOL -->|Auto Loader| Q[Quarantine<br/>tpe_fraud.quarantaine.rejets]
    VOL -->|batch notebook| BB[Bronze bank tables]
    BR --> SI[Silver<br/>clean, joined, is_fraud]
    BB --> SI
    SI -->|Silver rejects| Q
    SI --> GO[Gold<br/>features_tx, KPI aggregate]
    GO --> KPI[SQL KPIs]
    GO --> ML[Baseline vs MLlib models<br/>MLflow]
    ML --> SC[Fraud scores]
    KPI --> RES[Charts]
    SC --> RES
```

- **Local:** bank generator, simulator, Mosquitto (Docker), Edge, upload script.
- **Cloud (Databricks):** Volumes, Auto Loader, Delta tables, then Silver, Gold, KPIs, model.
- **Hybrid:** the Edge-to-Cloud crossing is done by dropping Parquet files into a Databricks Volume.

MVP 1 is a subset of the validated architecture. Postponed to later versions: terminal telemetry (the `tpe/<id>/status` flow), Kafka, PostgreSQL, several gateways, terminal registry, scheduled jobs, risk levels, full dashboard.

## 2. Repository structure

```
config/                  mosquitto.conf (queue limits, see section 9)
docs/proofs/             Task 1 proofs (JSON counts)
edge/
  gateway.py             Edge: validation, deduplication, burst rule, Parquet output
  upload.py              sends finished files to the Databricks Volumes
generator/
  generate_bank.py       clients, cards, merchants, card profiles, terminals
pipeline/
  sql/                   Databricks schema creation
  notebooks/             Databricks notebooks, one per step:
                           06a, 06b Auto Loader | 07 bank Bronze | 08 Silver | 09 Gold
                           10 KPIs | 11 model | 12 visible result | 13 end-to-end test
simulator/
  simulate_tpe.py        TPE simulator (MQTT publisher), injects frauds and invalid messages
  count_subscriber.py    test subscriber: messages received = messages emitted
tests/                   60 automated tests (pytest), upload_check.py,
                         trace_rafale.py (picks a known burst for the end-to-end test)
docker-compose.yml       Mosquitto
.env.example             variables to copy into .env (never committed)
```

The `data/` folder is created at run time and is not versioned.

## 3. Prerequisites

- Python 3.10, Docker Desktop (running), Git
- A Databricks workspace with serverless compute, a schema and Volumes (see section 4)
- A Databricks personal access token (kept out of the repository)

## 4. Installation

```powershell
git clone https://github.com/<user>/tpe-fraud-detection.git
cd tpe-fraud-detection
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
copy .env.example .env        # then fill in .env
```

**`.env`** (never committed):

```
MQTT_HOST=localhost
MQTT_PORT=1883
DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
DATABRICKS_TOKEN=<your-token>
DATABRICKS_VOLUME_IOT=/Volumes/tpe_fraud/landing/iot
DATABRICKS_VOLUME_BANK=/Volumes/tpe_fraud/landing/bank
```

**On the Databricks side** (once, in the SQL Editor):

```sql
CREATE CATALOG IF NOT EXISTS tpe_fraud;
CREATE SCHEMA  IF NOT EXISTS tpe_fraud.landing;
CREATE VOLUME  IF NOT EXISTS tpe_fraud.landing.iot;
CREATE VOLUME  IF NOT EXISTS tpe_fraud.landing.bank;
CREATE VOLUME  IF NOT EXISTS tpe_fraud.landing.checkpoints;
CREATE SCHEMA  IF NOT EXISTS tpe_fraud.bronze;
CREATE SCHEMA  IF NOT EXISTS tpe_fraud.quarantaine;
```

Installation check: `pytest` must show **60 passed**.

## 5. Execution guide

Run every command **from the project root**, with `.venv` activated.

| # | Command | Role |
|---|---|---|
| 1 | `docker compose up -d` | Starts Mosquitto |
| 2 | `python generator/generate_bank.py` | Generates the bank CSVs (`data/bank/`), card profiles and terminals (`data/`) |
| 3 | `python edge/gateway.py --idle 30` | Starts the Edge **before** the simulator (stops 30 s after the last message) |
| 4 | `python simulator/simulate_tpe.py` | Publishes transactions over MQTT, writes `fraudes_confirmees.csv`, `ground_truth.csv`, `counts.json` |
| 5 | `python edge/upload.py --dry-run`, then `python edge/upload.py` | Sends the finished files to the Volumes |
| 6 | Notebooks `06a` then `06b` in Databricks | Auto Loader into Bronze and Quarantine |
| 7 | Notebook `07` | Bank CSVs into Bronze (batch, separate from Auto Loader) |
| 8 | Notebook `08` | Silver: deduplication, typing, joins, Silver rejects, `is_fraud` label |
| 9 | Notebook `09` | Gold: `features_tx` (past-only features) and `kpi_heure_commercant` |
| 10 | Notebook `10` | SQL KPIs, hand check, `gold.kpi_resume` (widget `messages_recus` = `received` from `edge_stats.json`) |
| 11 | Notebook `11` | Edge-rule baseline vs Spark MLlib models, chronological split, MLflow, `gold.scores_fraude` |
| 12 | Notebook `12` | Visible result: KPI table and charts from Gold |
| 13 | `python tests/trace_rafale.py`, then notebook `13` | End-to-end test of a known burst (paste the printed ids into the `transaction_ids` widget) and proof table |

Notes:

- An MQTT message published with no subscriber is lost: the Edge (or `count_subscriber.py`) must be listening **before** the simulator starts.
- To check step 3 on its own: run `python simulator/count_subscriber.py` in one terminal, then the simulator in another.
- Real-time demo: `python simulator/simulate_tpe.py --mode realtime --days 1 --speed 600` (ids `TXR-…`, does not overwrite `fraudes_confirmees.csv`).
- Notebooks `06a` and `06b` are imported into Databricks (**Workspace**, **Import**) and run on serverless compute. The `expected_rows` widget takes the total expected from the upload report (8232 for `06a`, 124 for `06b`).

### Starting over from scratch

If the Edge is run again, the new files have different names. Clear the old state first, otherwise Bronze ends up with duplicates.

```powershell
Remove-Item -Recurse -Force data/edge_out
Remove-Item data/upload_state.json, data/sim/counts.json
```

```sql
DROP TABLE IF EXISTS tpe_fraud.bronze.transactions;
DROP TABLE IF EXISTS tpe_fraud.quarantaine.rejets;
```

Then, in the Databricks interface, delete the `bronze_transactions` and `quarantaine_rejets` folders in the `checkpoints` Volume, and the old files in `iot/transactions` and `iot/rejets`. **Never delete a checkpoint on its own:** Auto Loader would read every file again.

## 6. Data

All data is synthetic. Identifiers (`card_id`, `merchant_id`, `terminal_id`) are shared between the simulator and the bank.

| Item | Default value |
|---|---|
| Clients, cards, merchants, terminals | 150, 200, 20, 10 |
| City | Agadir (one city in MVP 1) |
| Simulated period | 35 days from 2026-01-05 (accelerated mode) |
| Fraud share | about 2% of valid transactions |
| Confirmation delay (chargeback) | 3 to 21 days |
| Random seed | 42 (same data on every run) |

**Message published by the terminal** (topic `tpe/<terminal_id>/transactions`, JSON): `transaction_id`, `terminal_id`, `merchant_id`, `timestamp` (ISO 8601 UTC, `2026-01-05T09:14:03Z`), `amount`, `currency` (MAD), `card_id`, `entry_mode`, `pin_verified`, `auth_response`, `mcc`. The `is_fraud` label is never in it.

**Added by the Edge:** `suspect`, `raison_suspect`, `gateway_id`, `edge_timestamp`.

**Values written without accents:** `entry_mode` is one of `puce`, `sans_contact`, `bande_magnetique`, `saisie_manuelle`; `auth_response` is `approuvee` or `refusee`; card status is `Active` or `Bloquee`; merchant status is `Actif`.

**Bank files** (`data/bank/`, sent to Databricks): `clients.csv`, `cartes.csv`, `commercants.csv`, `fraudes_confirmees.csv` (with `date_confirmation`, later than the transaction).

**Files that stay local** (never sent): `data/card_profiles.json` and `data/terminals.json` (simulator inputs), `data/sim/ground_truth.csv` (ground truth). They must never enter the pipeline, to avoid data leakage.

**Injected anomalies**

| Family | Types |
|---|---|
| Frauds | burst (6 to 10 transactions on one card within 2 minutes), abnormal amount (8 to 20 times the card's habit, at night) |
| Invalid messages | negative amount, missing field, duplicate, date in the future (5 years ahead) |
| Unusual legitimate | large purchases (label 0), 0.5% |

### Delta tables created

| Table | Content |
|---|---|
| `tpe_fraud.bronze.transactions` | Valid transactions from the Edge, with the Edge columns, `_source_file`, `_ingested_at`. Append only |
| `tpe_fraud.quarantaine.rejets` | Edge rejects (`niveau_rejet = 'Edge'`). Silver will add its own (`niveau_rejet = 'Silver'`) |

## 7. Results and proofs

The proof files are in `docs/proofs/`.

| Step | Proof | Result |
|---|---|---|
| Simulator | `counts.json` | 8397 messages emitted: 8232 valid, 124 invalid to be rejected, 41 duplicates; 165 fraudulent transactions |
| Mosquitto | `received.json` | 8397 received = 8397 emitted |
| Edge | `edge_stats.json` | received 8397 = valid 8232 + rejected 124 + duplicates 41; 33 transactions flagged suspect |
| Edge rejects | `edge_stats.json` | `date_future` 41, `montant_non_positif` 42, `champ_manquant` 41 |
| Parquet files | `edge_stats.json` | 9 transaction files (8232 rows), 1 rejects file (124 rows) |
| Upload | `upload_report.json` | 14 files sent (10 Parquet, 4 CSV), sizes checked on the Databricks side |
| Auto Loader | notebooks `06a`, `06b` | Bronze = 8232 rows, Quarantine = 124 rows, equal to the upload counts; rerun without duplicates |
| Bank batch | notebook `07` | clients 150, cards 200, merchants 20, confirmed frauds 165; rerun without duplicates |
| Silver | notebook `08` | Bronze 8232 = Silver 8232 + Silver rejects 0 + duplicates 0; 165 `is_fraud = 1`, 7545 labelled, 687 too recent (no label) |
| Gold | notebook `09` | `features_tx` = 8232 rows; KPI aggregate gives back 8232 transactions, 165 frauds, 33 suspects; 3 features recomputed by hand on card CARD-00102 |
| KPIs | notebook `10` | see table below; fraud rate recomputed by hand on merchant M-010 (33/784) = SQL result |
| Model | notebook `11` | see table below; test strictly after training, same 2264 test rows for every model |
| End-to-end | notebook `13` | burst `burst_2` (card CARD-00039, 9 transactions in 69 s) found in Bronze, Silver, Gold and scores |
| Persistence | notebook `13` | all counts reread from the Delta tables after the simulator stopped |

**KPIs (step 10)**

| KPI | Formula | Value |
|---|---|---|
| Fraud rate | frauds / labelled transactions | 165 / 7545 = **2.19%** |
| Edge reject rate | Edge rejects / messages received by the Edge | 124 / 8397 = **1.48%** |
| Baseline false-alert rate | legitimate suspects / labelled suspects | 0 / 33 = **0%** |
| Edge detection rate | fraudulent suspects / frauds | 33 / 165 = **20%** |
| Fraud amount flagged by the Edge | flagged fraud amount / fraud amount | 9,496.55 / 341,159.67 MAD = **2.78%** |

The burst rule never raises a false alert but sees only one fraud in five, and almost none of the stolen amount: abnormal-amount frauds are invisible to the Edge.

**Model (step 11)** — chronological split: training 5281 transactions (113 frauds, 5 to 27 Jan), test 2264 (52 frauds, 27 Jan to 8 Feb). Unlabelled transactions excluded, class weights computed on training only, threshold 0.5.

| Model | Precision | Recall | F1 | PR AUC | TP / FP / FN |
|---|---|---|---|---|---|
| Baseline (Edge burst rule) | 1.00 | 0.21 | 0.35 | 0.23 | 11 / 0 / 41 |
| Logistic regression, with `suspect` | 0.27 | 0.98 | 0.42 | 0.89 | 51 / 140 / 1 |
| Logistic regression, without `suspect` | 0.27 | 0.98 | 0.42 | 0.90 | 51 / 138 / 1 |
| **GBT, with `suspect`** | 0.61 | 0.87 | **0.71** | **0.91** | 45 / 29 / 7 |
| GBT, without `suspect` | 0.61 | 0.87 | 0.71 | 0.91 | 45 / 29 / 7 |

- The GBT model finds 45 of the 52 test frauds; 36 of them were missed by the Edge.
- `suspect` adds nothing: the model already sees the burst through `nb_tx_5min`.
- The logistic regression ranks well (PR AUC 0.89) but its 0.5 threshold is too low once frauds are weighted 45.7: hence 140 false alerts.

**End-to-end test (step 13)** — burst `burst_2`: the Edge flags transactions 6 to 9; all 9 are labelled `is_fraud = 1` in Silver; `nb_tx_5min` rises from 0 to 8 in Gold; the GBT model flags 6 of 9, including 3 the Edge had not flagged.

## 8. Tests

```powershell
pytest
```

60 tests: generator (9), simulator (14), Edge (24), upload script with a fake Databricks client (13). The Databricks notebooks are not covered by `pytest`: they are checked by the counts in section 7.

## 9. Known limits and lessons learned

- **Synthetic data:** the frauds are injected by the team, so they are easy to detect. Model scores must be read with that caveat.
- **The model learns the generator:** the most important GBT features are `pin_verifie` (0.50) and `mode_sans_contact` (0.21), i.e. the way the simulator builds frauds, more than real fraud behaviour. No legitimate transaction happens at night in the simulated data.
- **Small test set:** 52 frauds in the test period, so one more or one less detected fraud moves recall by about 2 points.
- **Decision threshold:** fixed at 0.5. It should be chosen on a validation period taken from the end of training (never on the test), as planned for the risk levels of MVP 2.
- **First transactions of a burst:** neither the Edge nor the model can flag them, since nothing yet distinguishes them from a normal purchase.
- **Distributed training:** MLlib runs on serverless compute with about 8,000 rows, so it brings no speed gain here; it is used so the same code scales to the multi-million-row history of MVP 2. Test metrics are computed with scikit-learn on the collected test predictions.
- **Edge burst rule:** it flags from the 6th transaction on. The first ones in a burst have already left as normal, and abnormal amounts are not seen by the Edge (33 suspects out of 165 frauds). The baseline will therefore be limited.
- **One IoT flow in MVP 1:** transactions. Terminal telemetry and terminal-level fraud come in MVP 2.
- **Mosquitto and message loss:** with the default settings (queue of 1000 messages, 20 in flight), the Edge received only part of the stream (4265, 3924, then 5523 messages out of 8397). Two changes gave 8397: a separate thread that processes messages (the network thread is no longer blocked by file writing) and, in `config/mosquitto.conf`, `max_queued_messages 100000` and `max_inflight_messages 500`. We did not test each change in isolation: the broker queue is the most likely decisive cause. It is also the argument for Kafka (durable buffer, replay) in MVP 2.
- **Databricks environment:** serverless compute, usage quotas, Auto Loader run by hand in "read new files, then stop" mode.
- **Local machine:** Mosquitto, simulator and Edge run together; available memory must be enough.
- **Rerunning the simulator** rewrites `fraudes_confirmees.csv`: only do it after clearing Bronze, otherwise the confirmed frauds no longer match the transactions already ingested.

## 10. Working method

- One branch per step (`task1/setup`, `task1/generator`, `task1/simulator`, …), merged into `main`, preferably by a pull request reviewed by the next person.
- Sequential handover: Task 2 starts once the Task 1 counts are validated (section 7).
- **No secrets in Git:** `.env` is ignored; only `.env.example` (fake values) is committed. If a token is published by mistake, revoke it immediately in Databricks.
- The repository is the source of truth: any notebook change made in Databricks must be exported and committed.