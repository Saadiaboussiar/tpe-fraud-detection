"""Script d'envoi vers Databricks (MVP 1, etape 5) : passage officiel de l'Edge au Cloud.

Envoie dans les Volumes Databricks, et uniquement les fichiers TERMINES (jamais les .tmp) :
  data/edge_out/transactions/*.parquet -> <VOLUME_IOT>/transactions/
  data/edge_out/etat_tpe/*.parquet     -> <VOLUME_IOT>/etat_tpe/
  data/edge_out/rejets/*.parquet       -> <VOLUME_IOT>/rejets/
  data/bank/*.csv                      -> <VOLUME_BANK>/

Pour chaque fichier : envoi, verification de la taille distante, reessais en cas d'echec,
puis enregistrement dans data/upload_state.json ("deja envoye").

Les identifiants viennent du fichier .env :
  DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_VOLUME_IOT, DATABRICKS_VOLUME_BANK

  python edge/upload.py --reset          # VIDE d'abord les deux Volumes (iot et bank), puis envoie tout
  python edge/upload.py --reset --yes    # idem sans question de confirmation

--reset supprime le contenu des Volumes (pas les Volumes eux-memes) et le fichier d'etat local.
Il NE touche NI aux tables Delta NI aux checkpoints Auto Loader : voir le message affiche.
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath

import pyarrow.parquet as pq


def collect(edge_out, bank_dir, iot_vol, bank_vol):
    """Liste les fichiers locaux et leurs chemins distants."""
    items = []

    for family in ("transactions", "etat_tpe", "rejets"):
        folder = Path(edge_out) / family

        if folder.is_dir():
            items += [
                (f, f"{iot_vol}/{family}/{f.name}")
                for f in sorted(folder.glob("*.parquet"))
            ]

    bank = Path(bank_dir)

    if bank.is_dir():
        items += [
            (f, f"{bank_vol}/{f.name}")
            for f in sorted(bank.glob("*.csv"))
        ]

    return items


def check_volume_path(root):
    """Garde-fou : n'accepte qu'un Volume entier (/Volumes/<catalogue>/<schema>/<volume>[/...])."""
    parts = [x for x in str(root).split("/") if x]
    if len(parts) < 4 or parts[0] != "Volumes":
        raise ValueError(f"chemin refuse (pas un Volume) : {root}")


def wipe_volume(client, root, dry_run=False, log=print):
    """Supprime tout le contenu d'un Volume (fichiers et sous-dossiers), pas le Volume lui-meme.

    Retourne le nombre de fichiers supprimes (ou qui le seraient avec dry_run).
    Un dossier qui n'existe pas encore compte pour 0.
    """
    check_volume_path(root)
    deleted = 0

    def walk(path):
        nonlocal deleted
        for entry in list(client.files.list_directory_contents(path)):
            if entry.is_directory:
                walk(entry.path)
                if not dry_run:
                    client.files.delete_directory(entry.path)
            else:
                if not dry_run:
                    client.files.delete(entry.path)
                deleted += 1

    try:
        walk(root)
    except Exception as exc:
        text = str(exc).lower()
        if "not_found" in text or "not found" in text or "does not exist" in text:
            log(f"[RESET] {root} : introuvable, rien a supprimer ({exc})")
            return 0
        raise
    return deleted


def count_rows(path):
    path = Path(path)

    if path.suffix == ".parquet":
        return pq.ParquetFile(path).metadata.num_rows

    with open(path, encoding="utf-8") as f:
        return max(0, sum(1 for _ in f) - 1)


class Uploader:

    def __init__(self, client, state_path, retries=3, backoff=2.0, sleep=time.sleep):
        self.client = client
        self.state_path = Path(state_path)
        self.retries = retries
        self.backoff = backoff
        self.sleep = sleep
        self.state = {}

        if self.state_path.exists():
            self.state = json.loads(
                self.state_path.read_text(encoding="utf-8")
            )

    def _save(self):
        self.state_path.parent.mkdir(parents=True, exist_ok=True)

        self.state_path.write_text(
            json.dumps(self.state, indent=2),
            encoding="utf-8"
        )

    @staticmethod
    def _key(path):
        return Path(path).as_posix()

    def is_sent(self, local):
        entry = self.state.get(self._key(local))
        st = Path(local).stat()

        return (
            bool(entry)
            and entry["size"] == st.st_size
            and entry["mtime"] == int(st.st_mtime)
        )

    # MODIFIED FUNCTION: debugging messages added
    def _send(self, local, remote):
        last = None

        for attempt in range(1, self.retries + 1):
            try:
                print(
                    f"[UPLOAD] Tentative {attempt}: {local} -> {remote}",
                    flush=True
                )

                with open(local, "rb") as fh:
                    self.client.files.upload(
                        remote,
                        fh,
                        overwrite=True
                    )

                print(
                    "[UPLOAD] Upload termine. Verification...",
                    flush=True
                )

                size = os.path.getsize(local)

                remote_size = self.client.files.get_metadata(
                    remote
                ).content_length

                print(
                    f"[DEBUG] Local: {size} bytes | Remote: {remote_size} bytes",
                    flush=True
                )

                if remote_size != size:
                    raise OSError(
                        f"taille distante {remote_size} != taille locale {size}"
                    )

                print("[SUCCESS] Fichier verifie !", flush=True)

                return

            except Exception as exc:
                last = exc

                print(f"[ERROR] {exc}", flush=True)

                if attempt < self.retries:
                    wait_time = self.backoff * 2 ** (attempt - 1)

                    print(
                        f"[RETRY] Nouvelle tentative dans {wait_time} secondes...",
                        flush=True
                    )

                    self.sleep(wait_time)

        raise last

    def run(self, items, dry_run=False):
        sent = []
        skipped = 0
        failed = []
        made_dirs = set()

        for local, remote in items:

            print(f"\n[FILE] Traitement : {local}", flush=True)

            if self.is_sent(local):
                skipped += 1
                print("[SKIP] Fichier deja envoye.", flush=True)
                continue

            if dry_run:
                sent.append(remote)
                print(f"[DRY-RUN] A envoyer : {remote}", flush=True)
                continue

            parent = str(PurePosixPath(remote).parent)

            if parent not in made_dirs:
                try:
                    print(f"[DIR] Creation/verfication : {parent}", flush=True)
                    self.client.files.create_directory(parent)
                except Exception as exc:
                    print(f"[DIR] Information : {exc}", flush=True)

                made_dirs.add(parent)

            try:
                self._send(local, remote)

            except Exception as exc:
                failed.append({
                    "file": str(local),
                    "error": str(exc)
                })

                print(f"[FAILED] {local}: {exc}", flush=True)
                continue

            st = Path(local).stat()

            self.state[self._key(local)] = {
                "remote": remote,
                "size": st.st_size,
                "mtime": int(st.st_mtime),
                "rows": count_rows(local),
                "sent_at": datetime.now(timezone.utc).strftime(
                    "%Y-%m-%dT%H:%M:%SZ"
                )
            }

            self._save()

            sent.append(remote)

        return {
            "sent": sent,
            "skipped_already_sent": skipped,
            "failed": failed
        }

    def totals(self):
        """Lignes et fichiers envoyes depuis le debut."""
        out = {}

        for entry in self.state.values():
            folder = PurePosixPath(entry["remote"]).parent.name

            t = out.setdefault(
                folder,
                {"files": 0, "rows": 0, "bytes": 0}
            )

            t["files"] += 1
            t["rows"] += entry["rows"]
            t["bytes"] += entry["size"]

        return out


def main():

    p = argparse.ArgumentParser(
        description="Envoi des fichiers termines vers les Volumes Databricks"
    )

    p.add_argument("--edge-out", default="data/edge_out")
    p.add_argument("--bank-dir", default="data/bank")
    p.add_argument("--state", default="data/upload_state.json")
    p.add_argument("--report", default="data/upload_databricks_report.json")
    p.add_argument("--retries", type=int, default=3)

    p.add_argument(
        "--watch",
        type=float,
        default=0.0,
        help="repete toutes les N secondes"
    )

    p.add_argument(
        "--reset",
        action="store_true",
        help="vide d'abord les Volumes iot et bank, efface l'etat local, puis envoie tout"
    )

    p.add_argument(
        "--yes",
        action="store_true",
        help="avec --reset : ne demande pas de confirmation"
    )

    p.add_argument(
        "--dry-run",
        action="store_true",
        help="liste les fichiers sans rien envoyer"
    )

    a = p.parse_args()

    from dotenv import load_dotenv
    load_dotenv()

    env = {
        k: os.getenv(k)
        for k in (
            "DATABRICKS_HOST",
            "DATABRICKS_TOKEN",
            "DATABRICKS_VOLUME_IOT",
            "DATABRICKS_VOLUME_BANK"
        )
    }

    missing = [k for k, v in env.items() if not v]

    if missing:
        sys.exit(
            f"Variables manquantes dans .env : {', '.join(missing)}"
        )

    iot_vol = env["DATABRICKS_VOLUME_IOT"].rstrip("/")
    bank_vol = env["DATABRICKS_VOLUME_BANK"].rstrip("/")

    if a.dry_run:
        client = None
    else:
        from databricks.sdk import WorkspaceClient

        print("[INIT] Connexion au workspace Databricks...", flush=True)

        client = WorkspaceClient(
            host=env["DATABRICKS_HOST"],
            token=env["DATABRICKS_TOKEN"]
        )

        print("[INIT] Client Databricks initialise.", flush=True)

    if a.reset:
        roots = [iot_vol, bank_vol]
        for r in roots:
            check_volume_path(r)
        if a.dry_run:
            print(f"[RESET][DRY-RUN] serait vide : {roots} + fichier d'etat {a.state}", flush=True)
        else:
            print(f"[RESET] ATTENTION : va SUPPRIMER tout le contenu de : {roots}", flush=True)
            if not a.yes and input("Tapez SUPPRIMER pour confirmer : ").strip() != "SUPPRIMER":
                sys.exit("Annule : rien n'a ete supprime.")
            for r in roots:
                n = wipe_volume(client, r)
                print(f"[RESET] {r} : {n} fichier(s) supprime(s)", flush=True)
            if Path(a.state).exists():
                Path(a.state).unlink()
                print(f"[RESET] etat local supprime : {a.state}", flush=True)
            print(
                "[RESET] RAPPEL : les tables Delta (bronze.*, quarantaine.rejets) et les checkpoints "
                "Auto Loader existent toujours. Videz-les AVANT de lancer les notebooks 06, sinon "
                "les lignes seront comptees en double.", flush=True)

    up = Uploader(
        client,
        a.state,
        retries=a.retries
    )

    exit_code = 0

    try:
        while True:

            items = collect(
                a.edge_out,
                a.bank_dir,
                iot_vol,
                bank_vol
            )

            print(
                f"\n[DEBUG] Nombre de fichiers detectes : {len(items)}",
                flush=True
            )

            for local, remote in items:
                print(f"[DEBUG] Local  : {local}", flush=True)
                print(f"[DEBUG] Remote : {remote}", flush=True)

            report = up.run(items, dry_run=a.dry_run)

            verb = "a envoyer" if a.dry_run else "envoyes"

            print(
                f"\n{len(report['sent'])} fichier(s) {verb}, "
                f"{report['skipped_already_sent']} deja envoye(s), "
                f"{len(report['failed'])} echec(s)",
                flush=True
            )

            for r in report["sent"]:
                print("  ->", r, flush=True)

            for f in report["failed"]:
                print(
                    "  ECHEC", f["file"], "-", f["error"],
                    flush=True
                )

                exit_code = 1

            if not a.dry_run:

                report["totals_since_start"] = up.totals()

                Path(a.report).parent.mkdir(
                    parents=True,
                    exist_ok=True
                )

                Path(a.report).write_text(
                    json.dumps(report, indent=2),
                    encoding="utf-8"
                )

                print(
                    "Total depuis le debut :", up.totals(),
                    flush=True
                )

            if not a.watch:
                break

            print(
                f"[WATCH] Prochaine verification dans {a.watch} secondes...",
                flush=True
            )

            time.sleep(a.watch)

    except KeyboardInterrupt:
        print("\n[STOP] Arret manuel.", flush=True)

    sys.exit(exit_code)


if __name__ == "__main__":
    main()