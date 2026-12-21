"""Génère notebooks/Mobile_Money_Fraud_Group05.ipynb à partir des cellules ci-dessous."""
import nbformat as nbf
from pathlib import Path

cells = []
md = lambda s: cells.append(nbf.v4.new_markdown_cell(s.strip()))
def code(s):
    s = s.strip()
    last = s.splitlines()[-1]
    if last.startswith(("save(", "show(")): s += ";"   # évite l'affichage en double du tableau retourné
    cells.append(nbf.v4.new_code_cell(s))

md("""
# Financial Fraud Intelligence — Analyse des transactions Mobile Money — Groupe 05
**Projet Big Data avec PySpark — Master 2 Informatique**

| Membre | Nom | Tâches |
|---|---|---|
| A | Meziane Akram | 1–3 |
| B | Amara Sami Anis | 4–5 |
| C | Rezouali Raouf | 6–7 |
| D | Hamani Mohammed Dhiaeddine | 8 |
| E | Adjal Ziad | 9 |

**Question centrale :** quelles caractéristiques distinguent les transactions étiquetées comme frauduleuses
et comment les comportements varient-ils selon le type d'opération ?

Données : PaySim (Kaggle `ealaxi/paysim1`), dataset **synthétique**. Toutes les tables de résultats sont
écrites dans `output/tables/`, les figures dans `output/figures/`.
""")

md("## 0. Configuration de l'environnement Spark")
code(r"""
import os, sys, time, json, platform, ctypes, subprocess
from pathlib import Path

ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
DATA = ROOT / "data"
CSV = DATA / "PS_20174392719_1491204439457_log.csv"
OUT, FIG, TAB, SHOT = ROOT/"output", ROOT/"output"/"figures", ROOT/"output"/"tables", ROOT/"output"/"screenshots"
for d in (FIG, TAB, SHOT): d.mkdir(parents=True, exist_ok=True)
SPARK_TMP = ROOT / "tmp" / "spark"; SPARK_TMP.mkdir(parents=True, exist_ok=True)

# Le JAVA_HOME système de cette machine pointe vers un dossier absent : on le fixe pour ce processus.
os.environ["JAVA_HOME"] = r"C:\Program Files\Java\jdk-17.0.21.1"
os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["TEMP"] = os.environ["TMP"] = str(SPARK_TMP)   # C: est presque plein : spills Spark sur D:

import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from IPython.display import display, Image
from pyspark.sql import SparkSession, functions as F, Window
from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType

def make_spark(master="local[*]", app="MobileMoneyFraud_G05"):
    return (SparkSession.builder.master(master).appName(app)
            .config("spark.driver.memory", "6g")
            .config("spark.sql.shuffle.partitions", "16")
            .config("spark.local.dir", str(SPARK_TMP))
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())

spark = make_spark()
spark.sparkContext.setLogLevel("ERROR")
pd.set_option("display.width", 200); pd.set_option("display.max_columns", 30)
pd.set_option("display.float_format", lambda v: f"{v:,.4f}")

def save(pdf, name):
    # Sauvegarde chaque tableau présenté dans le rapport (CSV) puis l'affiche.
    pdf.to_csv(TAB / f"{name}.csv", index=False)
    display(pdf)
    return pdf

def show(sdf, name, n=1000):
    return save(sdf.limit(n).toPandas(), name)

class _MEMSTAT(ctypes.Structure):
    _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong)] + \
               [(f, ctypes.c_ulonglong) for f in ("tot", "avail", "totpf", "availpf", "totv", "availv", "ext")]
m = _MEMSTAT(); m.dwLength = ctypes.sizeof(m); ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m))
env = {"machine": platform.processor(), "os": platform.platform(), "cpu_logiques": os.cpu_count(),
       "ram_go": round(m.tot / 1024**3, 1), "python": platform.python_version(),
       "spark": spark.version, "java": subprocess.run([os.environ["JAVA_HOME"] + r"\bin\java", "-version"],
                                                     capture_output=True, text=True).stderr.splitlines()[0],
       "spark_ui": spark.sparkContext.uiWebUrl}
json.dump(env, open(TAB / "environment.json", "w"), indent=1); env
""")

# ---------------------------------------------------------------- Task 1
md("""
## Task 1 — Chargement, exploration et qualité *(Membre A)*
Schéma explicite (pas d'`inferSchema`, qui relit tout le fichier et peut se tromper de type).
""")
code(r"""
schema = StructType([
    StructField("step", IntegerType()), StructField("type", StringType()), StructField("amount", DoubleType()),
    StructField("nameOrig", StringType()), StructField("oldbalanceOrg", DoubleType()),
    StructField("newbalanceOrig", DoubleType()), StructField("nameDest", StringType()),
    StructField("oldbalanceDest", DoubleType()), StructField("newbalanceDest", DoubleType()),
    StructField("isFraud", IntegerType()), StructField("isFlaggedFraud", IntegerType())])

raw = spark.read.csv(str(CSV), header=True, schema=schema)
raw.printSchema()
n_raw = raw.count()
print("Fichier :", CSV.name, f"{CSV.stat().st_size/1024**2:,.1f} Mo", "| lignes :", f"{n_raw:,}")
raw.show(5, truncate=False)
""")
code(r"""
# Valeurs manquantes (null ou NaN) par colonne
nulls = raw.select([F.sum((F.col(c).isNull() | (F.isnan(c) if t in ("double",) else F.lit(False))).cast("int")).alias(c)
                    for c, t in raw.dtypes]).toPandas().T.reset_index()
nulls.columns = ["colonne", "nb_null"]
save(nulls, "t1_nulls")

n_distinct = raw.dropDuplicates().count()
dup = n_raw - n_distinct
step_rng = raw.agg(F.min("step").alias("min"), F.max("step").alias("max"), F.countDistinct("step").alias("n_steps")).first()
print("Doublons exacts :", dup, "| steps :", step_rng)
raw.select("type").distinct().show()
""")
code(r"""
# Valeurs incohérentes : montants/soldes négatifs, montants nuls, erreurs de soldes avant/après
EPS = 0.01
q = raw.select(
    F.sum((F.col("amount") < 0).cast("int")).alias("amount_negatif"),
    F.sum((F.col("amount") == 0).cast("int")).alias("amount_zero"),
    F.sum(((F.col("oldbalanceOrg") < 0) | (F.col("newbalanceOrig") < 0) |
           (F.col("oldbalanceDest") < 0) | (F.col("newbalanceDest") < 0)).cast("int")).alias("solde_negatif"),
    F.sum((F.abs(F.col("oldbalanceOrg") - F.col("amount") - F.col("newbalanceOrig")) > EPS).cast("int")).alias("incoherence_solde_emetteur"),
    F.sum((F.abs(F.col("oldbalanceDest") + F.col("amount") - F.col("newbalanceDest")) > EPS).cast("int")).alias("incoherence_solde_destinataire"),
    F.sum(((F.col("oldbalanceOrg") == 0) & (F.col("newbalanceOrig") == 0) & (F.col("amount") > 0)).cast("int")).alias("emetteur_solde_0_avant_apres"),
    F.sum(((F.col("oldbalanceDest") == 0) & (F.col("newbalanceDest") == 0) & (F.col("amount") > 0)).cast("int")).alias("dest_solde_0_avant_apres"),
    F.sum((F.col("amount") > F.col("oldbalanceOrg")).cast("int")).alias("montant_superieur_solde_emetteur"),
    F.sum(F.col("nameDest").startswith("M").cast("int")).alias("dest_marchand_M"),
).toPandas().T.reset_index()
q.columns = ["controle", "nb_lignes"]
q["pct"] = 100 * q["nb_lignes"] / n_raw
save(q, "t1_incoherences")
""")
code(r"""
# Incohérences de soldes ventilées par type et étiquette
by_type = (raw.groupBy("type", "isFraud").agg(
    F.count("*").alias("n"),
    F.avg((F.abs(F.col("oldbalanceOrg") - F.col("amount") - F.col("newbalanceOrig")) > EPS).cast("int")).alias("pct_incoh_emetteur"),
    F.avg((F.abs(F.col("oldbalanceDest") + F.col("amount") - F.col("newbalanceDest")) > EPS).cast("int")).alias("pct_incoh_dest"),
    F.avg(((F.col("oldbalanceDest") == 0) & (F.col("newbalanceDest") == 0)).cast("int")).alias("pct_dest_0_0"),
    F.avg((F.col("amount") == 0).cast("int")).alias("pct_amount_0"))
    .orderBy("type", "isFraud"))
show(by_type, "t1_incoherences_par_type")
""")
md("""
**Règles de nettoyage.** On supprime uniquement ce qui est inutilisable : lignes avec clé ou montant manquant,
doublons exacts et montants négatifs. Les incohérences de soldes **ne sont pas supprimées** : elles sont
fréquentes (y compris pour les fraudes) et constituent un signal à étudier ; on les transforme en colonnes
indicatrices (`errorBalanceOrig`, `errorBalanceDest`, drapeaux). Les montants nuls sont conservés et signalés.
""")
code(r"""
def build_df(src):
    # Nettoyage + enrichissement, réutilisé tel quel en Task 8/9 sur d'autres sources (Parquet).
    return (src.dropna(subset=["step", "type", "amount", "nameOrig", "nameDest", "isFraud"])
            .dropDuplicates()
            .filter(F.col("amount") >= 0)
            .withColumn("day", ((F.col("step") - 1) / 24).cast("int") + 1)
            .withColumn("hour", ((F.col("step") - 1) % 24).cast("int"))
            .withColumn("destKind", F.substring("nameDest", 1, 1))
            .withColumn("errorBalanceOrig", F.col("newbalanceOrig") + F.col("amount") - F.col("oldbalanceOrg"))
            .withColumn("errorBalanceDest", F.col("oldbalanceDest") + F.col("amount") - F.col("newbalanceDest"))
            .withColumn("origEmptied", ((F.col("oldbalanceOrg") > 0) & (F.col("newbalanceOrig") == 0)).cast("int"))
            .withColumn("amountEqOldOrg", ((F.col("amount") > 0) & (F.abs(F.col("amount") - F.col("oldbalanceOrg")) <= EPS)).cast("int"))
            .withColumn("destZeroBoth", ((F.col("oldbalanceDest") == 0) & (F.col("newbalanceDest") == 0)).cast("int")))

df = build_df(raw).cache()
n_clean = df.count()
total_fraud = df.filter("isFraud = 1").count()
GLOBAL_RATE = total_fraud / n_clean
quality = pd.DataFrame({"controle": ["lignes_avant", "lignes_apres", "doublons", "lignes_supprimees",
                                     "fraudes", "taux_fraude_pct", "step_min", "step_max", "n_steps", "taille_csv_mo"],
                        "valeur": [n_raw, n_clean, dup, n_raw - n_clean, total_fraud, 100 * GLOBAL_RATE,
                                   step_rng["min"], step_rng["max"], step_rng["n_steps"], CSV.stat().st_size / 1024**2]})
save(quality, "t1_qualite")
""")

# ---------------------------------------------------------------- Task 2
md("""
## Task 2 — Filtrage et exploration avancés *(Membre A)*
Chaque filtre est accompagné de son nombre de fraudes : un montant élevé n'est **pas** supposé frauduleux.
""")
code(r"""
filters = {
    "type = TRANSFER": F.col("type") == "TRANSFER",
    "type = CASH_OUT": F.col("type") == "CASH_OUT",
    "type = PAYMENT": F.col("type") == "PAYMENT",
    "amount > 200 000": F.col("amount") > 200000,
    "amount > 1 000 000": F.col("amount") > 1000000,
    "amount > 200 000 ET type = PAYMENT/CASH_IN/DEBIT": (F.col("amount") > 200000) & F.col("type").isin("PAYMENT", "CASH_IN", "DEBIT"),
    "step 1-24 (premier jour)": F.col("step").between(1, 24),
    "step > 400": F.col("step") > 400,
    "heure 0-5 (nuit simulée)": F.col("hour").between(0, 5),
    "solde émetteur vidé (old>0, new=0)": F.col("origEmptied") == 1,
    "montant = solde émetteur": F.col("amountEqOldOrg") == 1,
    "isFlaggedFraud = 1": F.col("isFlaggedFraud") == 1,
    "isFraud = 1": F.col("isFraud") == 1,
}
rows = []
for name, cond in filters.items():
    r = df.filter(cond).agg(F.count("*").alias("n"), F.sum("isFraud").alias("n_fraud"), F.avg("amount").alias("montant_moyen")).first()
    rows.append({"filtre": name, "n": r["n"], "n_fraud": r["n_fraud"] or 0,
                 "taux_fraude_pct": 100 * (r["n_fraud"] or 0) / r["n"] if r["n"] else None,
                 "part_des_fraudes_pct": 100 * (r["n_fraud"] or 0) / total_fraud, "montant_moyen": r["montant_moyen"]})
save(pd.DataFrame(rows), "t2_filtres")
""")
code(r"""
# Distribution des montants (quantiles approchés, erreur relative 0.1 %)
qs = [0.01, 0.25, 0.5, 0.75, 0.9, 0.99, 0.999]
qrows = []
for lab, sub in [("toutes", df), ("normales", df.filter("isFraud = 0")), ("frauduleuses", df.filter("isFraud = 1"))]:
    qrows.append(dict(zip(["groupe"] + [f"q{q}" for q in qs] + ["max"],
                          [lab] + sub.approxQuantile("amount", qs, 0.001) + [sub.agg(F.max("amount")).first()[0]])))
save(pd.DataFrame(qrows), "t2_quantiles_montant")

# Cas extrêmes : 20 plus gros montants
extremes = df.orderBy(F.desc("amount")).select("step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
                                               "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud", "isFlaggedFraud")
show(extremes, "t2_extremes_top20", 20)
# Montants les plus fréquents parmi les fraudes (valeur plafond éventuelle)
show(df.filter("isFraud = 1").groupBy("amount").count().orderBy(F.desc("count")), "t2_montants_frequents_fraude", 5)
""")

# ---------------------------------------------------------------- Task 3
md("""
## Task 3 — Agrégations multidimensionnelles *(Membre A)*
**Dénominateurs :** `taux_fraude = fraudes du groupe / transactions du groupe` ;
`part_des_fraudes = fraudes du groupe / total des fraudes` ; `part_montant = montant du groupe / montant total`.
Seuil minimal : un taux n'est interprété que si le groupe compte au moins 1 000 transactions.
""")
code(r"""
MIN_N = 1000
total_amount = df.agg(F.sum("amount")).first()[0]
fraud_amount_total = df.filter("isFraud = 1").agg(F.sum("amount")).first()[0]
agg_type = (df.groupBy("type").agg(
        F.count("*").alias("n"), F.sum("amount").alias("montant_total"), F.avg("amount").alias("montant_moyen"),
        F.sum("isFraud").alias("n_fraud"),
        F.sum(F.when(F.col("isFraud") == 1, F.col("amount")).otherwise(0)).alias("montant_fraude"))
    .withColumn("taux_fraude_pct", 100 * F.col("n_fraud") / F.col("n"))
    .withColumn("part_transactions_pct", 100 * F.col("n") / F.lit(n_clean))
    .withColumn("part_montant_pct", 100 * F.col("montant_total") / F.lit(total_amount))
    .withColumn("part_des_fraudes_pct", 100 * F.col("n_fraud") / F.lit(total_fraud))
    .withColumn("part_montant_fraude_pct", 100 * F.col("montant_fraude") / F.lit(fraud_amount_total))
    .withColumn("interpretable", F.col("n") >= MIN_N)
    .orderBy(F.desc("taux_fraude_pct")))
agg_type_pd = show(agg_type, "t3_par_type")
""")
code(r"""
agg_day = (df.groupBy("day").agg(F.count("*").alias("n"), F.sum("isFraud").alias("n_fraud"), F.sum("amount").alias("montant_total"),
                                 F.sum(F.when(F.col("isFraud") == 1, F.col("amount"))).alias("montant_fraude"))
           .withColumn("taux_fraude_pct", 100 * F.col("n_fraud") / F.col("n")).orderBy("day"))
agg_day_pd = show(agg_day, "t3_par_jour")
agg_hour = (df.groupBy("hour").agg(F.count("*").alias("n"), F.sum("isFraud").alias("n_fraud"))
            .withColumn("taux_fraude_pct", 100 * F.col("n_fraud") / F.col("n")).orderBy("hour"))
agg_hour_pd = show(agg_hour, "t3_par_heure")
# Type x période : fraudes par type et par semaine simulée
pivot = (df.withColumn("semaine", ((F.col("day") - 1) / 7).cast("int") + 1)
         .groupBy("semaine").pivot("type", ["TRANSFER", "CASH_OUT", "PAYMENT", "CASH_IN", "DEBIT"]).agg(F.sum("isFraud")).orderBy("semaine"))
show(pivot, "t3_fraudes_type_semaine")
""")

# ---------------------------------------------------------------- Task 4
md("""
## Task 4 — Jointures et enrichissement *(Membre B)*
Clés : `nameOrig` (compte émetteur) et `nameDest` (compte destinataire). Préfixe `C` = client, `M` = marchand.
On construit des agrégats par compte puis on les joint aux transactions, avec contrôle des lignes avant/après
et des non-appariés.
""")
code(r"""
card = df.agg(F.countDistinct("nameOrig").alias("emetteurs_distincts"), F.countDistinct("nameDest").alias("destinataires_distincts")).first()
orig_agg = df.groupBy("nameOrig").agg(F.count("*").alias("n_tx_orig"), F.sum("amount").alias("montant_envoye"),
                                      F.sum("isFraud").alias("n_fraud_orig"))
dest_agg = df.groupBy("nameDest").agg(F.count("*").alias("n_tx_dest"), F.sum("amount").alias("montant_recu"),
                                      F.sum("isFraud").alias("n_fraud_dest"), F.countDistinct("nameOrig").alias("n_emetteurs_distincts"),
                                      F.min("step").alias("premier_step"), F.max("step").alias("dernier_step"))
orig_agg.cache(); dest_agg.cache()
dist_orig = orig_agg.groupBy("n_tx_orig").count().orderBy("n_tx_orig")
dist_dest = dest_agg.select(F.max("n_tx_dest").alias("max_tx_par_dest"), F.avg("n_tx_dest").alias("moy_tx_par_dest"),
                            F.expr("percentile_approx(n_tx_dest, 0.5)").alias("mediane_tx_par_dest")).first()
print(card, dist_dest)
show(dist_orig, "t4_distribution_tx_par_emetteur")
""")
code(r"""
# Petit référentiel construit en SQL (VALUES) : reste dans la JVM, sans worker Python.
TYPE_REF_SQL = '''SELECT * FROM VALUES
    ("CASH_IN", "Dépôt d'espèces chez un marchand", "entrant"), ("CASH_OUT", "Retrait d'espèces", "sortant"),
    ("DEBIT", "Débit vers un compte bancaire", "sortant"), ("PAYMENT", "Paiement d'un marchand", "sortant"),
    ("TRANSFER", "Transfert vers un autre client", "sortant") AS t(type, description, sens)'''
type_ref = spark.sql(TYPE_REF_SQL)

joins = []
def check_join(name, kind, left, out, key_col):
    n_in, n_out = left.count(), out.count()
    unmatched = out.filter(F.col(key_col).isNull()).count()
    joins.append({"jointure": name, "type": kind, "lignes_entree": n_in, "lignes_sortie": n_out, "non_appariees": unmatched})

j1 = df.join(dest_agg, "nameDest", "left");                 check_join("tx ⟕ agrégats destinataire (nameDest)", "left", df, j1, "n_tx_dest")
j2 = df.join(orig_agg, "nameOrig", "left");                 check_join("tx ⟕ agrégats émetteur (nameOrig)", "left", df, j2, "n_tx_orig")
j3 = df.join(F.broadcast(type_ref), "type", "left");        check_join("tx ⟕ référentiel des types (broadcast)", "left (broadcast)", df, j3, "description")
both = orig_agg.withColumnRenamed("nameOrig", "account").join(dest_agg.withColumnRenamed("nameDest", "account"), "account", "inner")
joins.append({"jointure": "émetteurs ⋈ destinataires (même identifiant)", "type": "inner",
              "lignes_entree": orig_agg.count(), "lignes_sortie": both.count(), "non_appariees": orig_agg.count() - both.count()})
save(pd.DataFrame(joins), "t4_jointures")
""")
code(r"""
# Enrichissement : historique du destinataire et comptes ayant reçu plusieurs fraudes
enriched = j1.withColumn("dest_a_deja_recu_fraude", (F.col("n_fraud_dest") - F.col("isFraud") > 0).cast("int"))
show(enriched.groupBy("isFraud").agg(F.count("*").alias("n"), F.avg("n_tx_dest").alias("moy_tx_du_destinataire"),
                                     F.avg("n_emetteurs_distincts").alias("moy_emetteurs_du_destinataire"),
                                     F.avg("dest_a_deja_recu_fraude").alias("part_dest_avec_autre_fraude")), "t4_profil_destinataire")
show(dest_agg.filter("n_fraud_dest > 0").groupBy("n_fraud_dest").count().orderBy("n_fraud_dest"), "t4_dest_nb_fraudes_recues")
show(dest_agg.orderBy(F.desc("n_tx_dest")), "t4_top_destinataires", 10)
""")

# ---------------------------------------------------------------- Task 5
md("""
## Task 5 — Spark SQL *(Membre B)*
Vue temporaire `tx`. Dénominateurs explicités dans chaque requête.
""")
code(r"""
df.createOrReplaceTempView("tx")
SQL1 = '''
-- Q1 : taux et montants de fraude par type.
-- taux_fraude = fraudes du type / transactions du type ; part = fraudes du type / toutes les fraudes
SELECT type,
       COUNT(*)                                              AS n_transactions,
       SUM(isFraud)                                          AS n_fraudes,
       ROUND(100.0 * SUM(isFraud) / COUNT(*), 4)             AS taux_fraude_pct,
       ROUND(SUM(CASE WHEN isFraud = 1 THEN amount END), 2)  AS montant_fraude,
       ROUND(AVG(CASE WHEN isFraud = 1 THEN amount END), 2)  AS montant_moyen_fraude,
       ROUND(100.0 * SUM(isFraud) / SUM(SUM(isFraud)) OVER (), 2) AS part_des_fraudes_pct
FROM tx GROUP BY type ORDER BY taux_fraude_pct DESC
'''
t0 = time.perf_counter(); q1 = spark.sql(SQL1).toPandas(); t_sql = time.perf_counter() - t0
save(q1, "t5_q1_sql")
""")
code(r"""
SQL2 = '''
-- Q2 : taux de fraude par type et tranche de montant (groupes d'au moins 1 000 transactions)
SELECT type,
       CASE WHEN amount < 10000 THEN '1: <10k' WHEN amount < 100000 THEN '2: 10k-100k'
            WHEN amount < 1000000 THEN '3: 100k-1M' ELSE '4: >=1M' END AS tranche,
       COUNT(*) AS n, SUM(isFraud) AS n_fraudes,
       ROUND(100.0 * SUM(isFraud) / COUNT(*), 4) AS taux_fraude_pct
FROM tx GROUP BY 1, 2 HAVING COUNT(*) >= 1000 ORDER BY type, tranche
'''
save(spark.sql(SQL2).toPandas(), "t5_q2_sql")

SQL3 = '''
-- Q3 : la règle système isFlaggedFraud face à l'étiquette isFraud (matrice de confusion)
-- précision = VP / signalées ; rappel = VP / fraudes réelles
SELECT SUM(CASE WHEN isFlaggedFraud = 1 AND isFraud = 1 THEN 1 ELSE 0 END) AS VP,
       SUM(CASE WHEN isFlaggedFraud = 1 AND isFraud = 0 THEN 1 ELSE 0 END) AS FP,
       SUM(CASE WHEN isFlaggedFraud = 0 AND isFraud = 1 THEN 1 ELSE 0 END) AS FN,
       SUM(CASE WHEN isFlaggedFraud = 0 AND isFraud = 0 THEN 1 ELSE 0 END) AS VN,
       ROUND(100.0 * SUM(isFlaggedFraud * isFraud) / NULLIF(SUM(isFlaggedFraud), 0), 2) AS precision_pct,
       ROUND(100.0 * SUM(isFlaggedFraud * isFraud) / SUM(isFraud), 4)                   AS rappel_pct
FROM tx
'''
save(spark.sql(SQL3).toPandas(), "t5_q3_sql")
""")
code(r"""
# Comparaison SQL vs DataFrame pour Q1 : mêmes comptes, même optimiseur Catalyst
t0 = time.perf_counter()
q1_df = (df.groupBy("type").agg(F.count("*").alias("n_transactions"), F.sum("isFraud").alias("n_fraudes"),
                                F.round(100 * F.sum("isFraud") / F.count("*"), 4).alias("taux_fraude_pct"))
         .orderBy(F.desc("taux_fraude_pct")).toPandas())
t_df = time.perf_counter() - t0
same = (q1[["type", "n_transactions", "n_fraudes"]].reset_index(drop=True)
        .equals(q1_df[["type", "n_transactions", "n_fraudes"]].reset_index(drop=True)))
cmp = pd.DataFrame([{"implementation": "Spark SQL", "temps_s": t_sql}, {"implementation": "DataFrame API", "temps_s": t_df}])
cmp["resultats_identiques"] = same
assert same, "SQL et DataFrame doivent donner les mêmes comptes"
save(cmp, "t5_sql_vs_dataframe")
""")

# ---------------------------------------------------------------- Task 6
md("""
## Task 6 — Analyse temporelle et visualisations *(Membre C)*
Les agrégations sont faites par Spark ; seuls les résultats agrégés (quelques centaines de lignes) passent à pandas.
""")
code(r"""
# Figure 1 : distribution de log10(montant) — normales vs frauduleuses (densité, car classes déséquilibrées)
h = (df.filter("amount > 0").withColumn("b", F.floor(F.log10("amount") * 10) / 10)
     .groupBy("isFraud", "b").count().toPandas())
fig, ax = plt.subplots(figsize=(9, 4.5))
for lab, col, name in [(0, "#4C78A8", "Normales"), (1, "#E45756", "Frauduleuses")]:
    s = h[h.isFraud == lab].sort_values("b")
    ax.bar(s.b, s["count"] / s["count"].sum(), width=0.1, alpha=0.6, color=col, label=f"{name} (n={s['count'].sum():,})")
ax.set_xlabel("log10(montant)"); ax.set_ylabel("Part des transactions du groupe"); ax.legend()
ax.set_title("Fig. 1 — Distribution des montants (échelle log)")
fig.tight_layout(); fig.savefig(FIG / "fig1_distribution_montants.png", dpi=130); plt.close(fig)
display(Image(FIG / "fig1_distribution_montants.png"))
""")
code(r"""
# Figure 2 : volume et proportion de fraudes par step (heure simulée)
st = (df.groupBy("step").agg(F.count("*").alias("n"), F.sum("isFraud").alias("n_fraud"))
      .withColumn("taux_pct", 100 * F.col("n_fraud") / F.col("n")).orderBy("step").toPandas())
st.to_csv(TAB / "t6_par_step.csv", index=False)
fig, (a1, a2) = plt.subplots(2, 1, figsize=(11, 6.5), sharex=True)
a1.plot(st.step, st.n, color="#4C78A8", lw=0.8, label="transactions"); a1.set_ylabel("Transactions / step")
a1b = a1.twinx(); a1b.plot(st.step, st.n_fraud, color="#E45756", lw=0.8, label="fraudes"); a1b.set_ylabel("Fraudes / step", color="#E45756")
a1.set_title("Fig. 2 — Volume, fraudes et proportion de fraudes par step (1 step = 1 heure simulée)")
a2.plot(st.step, st.taux_pct, color="#E45756", lw=0.6, alpha=0.5, label="taux par step")
# Taux mobile = fraudes / transactions sur 24 steps (et non moyenne des taux, biaisée par les steps quasi vides)
a2.plot(st.step, 100 * st.n_fraud.rolling(24, min_periods=1).sum() / st.n.rolling(24, min_periods=1).sum(),
        color="black", lw=1.2, label="taux mobile 24 steps (Σ fraudes / Σ transactions)")
a2.set_yscale("log"); a2.set_ylabel("% de fraudes (log)"); a2.set_xlabel("step"); a2.legend()
fig.tight_layout(); fig.savefig(FIG / "fig2_fraude_par_step.png", dpi=130); plt.close(fig)
display(Image(FIG / "fig2_fraude_par_step.png"))
""")
code(r"""
# Figure 3 : heure du jour simulée ; Figure 4 : parts par type
fig, ax = plt.subplots(figsize=(9, 4))
ax.bar(agg_hour_pd.hour, agg_hour_pd.n, color="#9ecae9", label="transactions")
ax.set_xlabel("heure simulée ((step-1) mod 24)"); ax.set_ylabel("Transactions")
ax2 = ax.twinx(); ax2.plot(agg_hour_pd.hour, agg_hour_pd.taux_fraude_pct, "o-", color="#E45756"); ax2.set_ylabel("% de fraudes", color="#E45756")
ax.set_title("Fig. 3 — Volume et taux de fraude par heure simulée")
fig.tight_layout(); fig.savefig(FIG / "fig3_fraude_par_heure.png", dpi=130); plt.close(fig)

p = agg_type_pd.set_index("type")[["part_transactions_pct", "part_montant_pct", "part_des_fraudes_pct", "part_montant_fraude_pct"]]
ax = p.plot.bar(figsize=(9, 4.5), color=["#4C78A8", "#72B7B2", "#E45756", "#F58518"], rot=0)
ax.set_ylabel("%"); ax.set_title("Fig. 4 — Part de chaque type : transactions, montant, fraudes, montant fraudé")
ax.legend(["% transactions", "% montant total", "% des fraudes", "% du montant fraudé"])
plt.tight_layout(); plt.savefig(FIG / "fig4_parts_par_type.png", dpi=130); plt.close()
display(Image(FIG / "fig3_fraude_par_heure.png")); display(Image(FIG / "fig4_parts_par_type.png"))
""")

# ---------------------------------------------------------------- Task 7
md("""
## Task 7 — Fonctions de fenêtre *(Membre C)*
`nameOrig` ne se répète presque jamais (voir Task 4) : les séquences par compte sont donc analysées côté
**destinataire** (`nameDest`), ordonnées par `step` puis `amount` pour un ordre déterministe.

**Fenêtre vs `groupBy`.** Un `groupBy` regroupe les lignes et ne renvoie qu'**une ligne par groupe** (le détail disparaît). Une fonction de fenêtre calcule une valeur **pour chaque ligne** à partir des lignes voisines de sa partition (`partitionBy`, `orderBy`, cadre `rowsBetween`) et **conserve toutes les lignes** : c'est ce qui permet de classer, de comparer à l'événement précédent ou de cumuler sans perdre le détail.
""")
code(r"""
# 1) Classement par groupe : top 3 des montants par type
w_rank = Window.partitionBy("type").orderBy(F.desc("amount"))
show(df.withColumn("rang", F.row_number().over(w_rank)).filter("rang <= 3")
     .select("type", "rang", "step", "amount", "isFraud", "nameOrig", "nameDest"), "t7_top3_par_type")

# 2) Variation entre périodes : fraudes par jour, écart avec la veille (lag) et rang du jour
w_day = Window.orderBy("day")
day_var = (agg_day.withColumn("fraudes_veille", F.lag("n_fraud").over(w_day))
           .withColumn("variation", F.col("n_fraud") - F.col("fraudes_veille"))
           .withColumn("rang_jour_fraudes", F.dense_rank().over(Window.orderBy(F.desc("n_fraud")))).orderBy("day"))
show(day_var, "t7_variation_jour")
""")
code(r"""
# 3) Cumul et moyenne mobile sur les steps
st_s = df.groupBy("step").agg(F.count("*").alias("n"), F.sum("isFraud").alias("n_fraud"))
w_cum = Window.orderBy("step").rowsBetween(Window.unboundedPreceding, 0)
w_mov = Window.orderBy("step").rowsBetween(-23, 0)
cum = (st_s.withColumn("fraudes_cumulees", F.sum("n_fraud").over(w_cum))
       .withColumn("tx_cumulees", F.sum("n").over(w_cum))
       .withColumn("taux_mobile_24_pct", 100 * F.sum("n_fraud").over(w_mov) / F.sum("n").over(w_mov)).orderBy("step"))
cum_pd = cum.toPandas(); cum_pd.to_csv(TAB / "t7_cumul_steps.csv", index=False)
show(cum.filter(F.col("step").isin(24, 168, 336, 504, 718, 743)), "t7_cumul_points")
""")
code(r"""
# 4) Séquences par compte destinataire : transaction précédente, écart, cumul, moyenne mobile
w_dest = Window.partitionBy("nameDest").orderBy("step", "amount")
seq = (df.filter(F.col("destKind") == "C")
       .withColumn("rang_dans_compte", F.row_number().over(w_dest))
       .withColumn("step_precedent", F.lag("step").over(w_dest))
       .withColumn("ecart_steps", F.col("step") - F.col("step_precedent"))
       .withColumn("montant_precedent", F.lag("amount").over(w_dest))
       .withColumn("montant_cumule_recu", F.sum("amount").over(w_dest.rowsBetween(Window.unboundedPreceding, 0)))
       .withColumn("moy_mobile_3", F.avg("amount").over(w_dest.rowsBetween(-2, 0)))
       .withColumn("type_suivant", F.lead("type").over(w_dest))
       .withColumn("fraude_precedente", F.lag("isFraud").over(w_dest)))
seq_stats = seq.groupBy("isFraud").agg(
    F.count("*").alias("n"), F.avg("rang_dans_compte").alias("rang_moyen_dans_compte"),
    F.avg((F.col("rang_dans_compte") == 1).cast("int")).alias("part_premiere_reception"),
    F.expr("percentile_approx(ecart_steps, 0.5)").alias("ecart_median_steps"),
    F.avg("ecart_steps").alias("ecart_moyen_steps"),
    F.avg(F.col("amount") / F.col("moy_mobile_3")).alias("ratio_montant_moy_mobile"),
    F.avg("fraude_precedente").alias("part_precedente_fraude"))
show(seq_stats, "t7_sequences_destinataire")
show(seq.filter("isFraud = 1").select("nameDest", "step", "type", "amount", "rang_dans_compte", "step_precedent",
                                       "ecart_steps", "montant_cumule_recu", "moy_mobile_3"), "t7_exemples_sequences", 8)
""")

# ---------------------------------------------------------------- Task 8
md("""
## Task 8 — Expérimentation des performances *(Membre D)*
**Opération mesurée :** agrégation par type (`count`, `sum(amount)`, `sum(isFraud)`) sur les 6,3 M lignes,
suivie d'un `collect()`. Chaque configuration est exécutée 3 fois (temps « mur » en secondes).

*Limite d'environnement :* sous Windows, l'écriture de fichiers par Spark nécessite `winutils.exe`/`hadoop.dll`
(non installés). Les fichiers Parquet sont donc écrits avec **pyarrow**, puis **lus par Spark** pour les mesures. Le listage d'un dossier exige aussi `hadoop.dll` : le Parquet partitionné
est lu en donnant à Spark la liste explicite des fichiers avec l'option `basePath`.
""")
code(r"""
import pyarrow.csv as pacsv, pyarrow.parquet as pq, shutil
PQ, PQ_PART = DATA / "paysim.parquet", DATA / "paysim_by_type"
if not PQ.exists():
    tbl = pacsv.read_csv(CSV)
    pq.write_table(tbl, PQ, compression="snappy", row_group_size=500_000)
    if PQ_PART.exists(): shutil.rmtree(PQ_PART)
    pq.write_to_dataset(tbl, PQ_PART, partition_cols=["type"], compression="snappy")
    del tbl
size_mb = lambda p: sum(f.stat().st_size for f in ([p] if p.is_file() else p.rglob("*") ) if f.is_file()) / 1024**2
sizes = pd.DataFrame([{"format": "CSV", "taille_mo": size_mb(CSV)}, {"format": "Parquet (snappy)", "taille_mo": size_mb(PQ)},
                      {"format": "Parquet partitionné par type", "taille_mo": size_mb(PQ_PART)}])
save(sizes, "t8_tailles")

def timeit(fn, runs=3):
    out = []
    for _ in range(runs):
        t0 = time.perf_counter(); fn(); out.append(time.perf_counter() - t0)
    return out
# Lister un dossier exige hadoop.dll sous Windows : on passe la liste explicite des fichiers + basePath,
# Spark découvre quand même la colonne de partition 	ype (partition pruning vérifié dans le plan).
read_part = lambda: spark.read.option("basePath", str(PQ_PART)).parquet(*[str(p) for p in sorted(PQ_PART.glob("*/*.parquet"))])
AGG = lambda d: d.groupBy("type").agg(F.count("*"), F.sum("amount"), F.sum("isFraud")).collect()
perf = []
def record(cfg, times): perf.append({"configuration": cfg, **{f"run{i+1}_s": t for i, t in enumerate(times)}, "moyenne_s": sum(times) / len(times)})
""")
code(r"""
# local[1] vs local[*] sur la source brute (nouvelle session pour changer le nombre de cœurs)
df.unpersist(); orig_agg.unpersist(); dest_agg.unpersist(); spark.stop()
spark = make_spark("local[1]"); spark.sparkContext.setLogLevel("ERROR")
record("local[1], CSV brut", timeit(lambda: AGG(spark.read.csv(str(CSV), header=True, schema=schema))))
spark.stop()
spark = make_spark("local[*]"); spark.sparkContext.setLogLevel("ERROR")
record("local[*], CSV brut", timeit(lambda: AGG(spark.read.csv(str(CSV), header=True, schema=schema))))
record("local[*], Parquet", timeit(lambda: AGG(spark.read.parquet(str(PQ)))))
""")
code(r"""
# Partition pruning : filtre sur type=TRANSFER, Parquet simple vs Parquet partitionné par type
FILT = lambda d: d.filter(F.col("type") == "TRANSFER").agg(F.count("*"), F.sum("isFraud")).collect()
record("Parquet non partitionné, filtre type=TRANSFER", timeit(lambda: FILT(spark.read.parquet(str(PQ)))))
record("Parquet partitionné par type, filtre type=TRANSFER", timeit(lambda: FILT(read_part())))

# Cache : trois agrégations successives sur le DataFrame nettoyé, sans puis avec cache
def three_queries(d):
    d.groupBy("type").agg(F.sum("isFraud")).collect()
    d.groupBy("day").agg(F.sum("isFraud")).collect()
    d.filter("isFraud = 1").groupBy("hour").count().collect()
base = build_df(spark.read.parquet(str(PQ)))
record("Sans cache (3 requêtes)", timeit(lambda: three_queries(base)))
cached = build_df(spark.read.parquet(str(PQ))).cache(); cached.count()
record("Avec cache (3 requêtes, après matérialisation)", timeit(lambda: three_queries(cached)))
""")
code(r"""
# Partitionnement A/B : agrégation par compte destinataire après repartition(8) vs repartition(64)
ACC = lambda d: d.groupBy("nameDest").agg(F.count("*").alias("n"), F.sum("isFraud").alias("f")).filter("f > 0").count()
pA, pB = cached.repartition(8, "nameDest").cache(), cached.repartition(64, "nameDest").cache()
pA.count(); pB.count()
record("Partitionnement A : 8 partitions (nameDest)", timeit(lambda: ACC(pA)))
record("Partitionnement B : 64 partitions (nameDest)", timeit(lambda: ACC(pB)))
pA.unpersist(); pB.unpersist()

# Stratégie de jointure : broadcast hash join vs sort-merge join avec le référentiel des types
type_ref = spark.sql(TYPE_REF_SQL)  # recréé : l'ancienne session a été arrêtée
JB = lambda: cached.join(F.broadcast(type_ref), "type").groupBy("sens").agg(F.sum("isFraud")).collect()
JM = lambda: cached.join(type_ref.hint("merge"), "type").groupBy("sens").agg(F.sum("isFraud")).collect()
record("Jointure broadcast hash", timeit(JB))
record("Jointure sort-merge (hint merge)", timeit(JM))
perf_pd = save(pd.DataFrame(perf), "t8_performances")
""")
code(r"""
# Plans physiques (explain formatted) sauvegardés pour le rapport
def explain_str(d): return d._sc._jvm.PythonSQLUtils.explainString(d._jdf.queryExecution(), "formatted")
plans = {"plan_agg_csv": spark.read.csv(str(CSV), header=True, schema=schema).groupBy("type").agg(F.count("*"), F.sum("isFraud")),
         "plan_filtre_parquet_partitionne": read_part().filter(F.col("type") == "TRANSFER").agg(F.count("*")),
         "plan_join_broadcast": cached.join(F.broadcast(type_ref), "type").groupBy("sens").agg(F.sum("isFraud")),
         "plan_join_sortmerge": cached.join(type_ref.hint("merge"), "type").groupBy("sens").agg(F.sum("isFraud"))}
for k, d in plans.items():
    s = explain_str(d); (OUT / f"explain_{k}.txt").write_text(s, encoding="utf-8")
print(explain_str(plans["plan_filtre_parquet_partitionne"])[:2500])
""")
code(r"""
# Captures de l'interface Spark (Edge headless) pendant que la session est active
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
ui = spark.sparkContext.uiWebUrl
for page, name in [("jobs/", "spark_ui_jobs"), ("stages/", "spark_ui_stages"), ("storage/", "spark_ui_storage"),
                   ("SQL/", "spark_ui_sql")]  # executors/ : page rendue en JS, capture vide:
    subprocess.run([EDGE, "--headless=new", "--disable-gpu", "--hide-scrollbars", f"--screenshot={SHOT / (name + '.png')}",
                    "--window-size=1400,900", f"{ui}/{page}"], capture_output=True, timeout=60)
print(sorted(p.name for p in SHOT.glob("spark_ui_*.png")))
""")
md("### Effet du déséquilibre des classes sur les statistiques")
code(r"""
df = cached   # DataFrame nettoyé, désormais lu depuis Parquet
n_clean = df.count(); total_fraud = df.filter("isFraud = 1").count(); GLOBAL_RATE = total_fraud / n_clean
imb = [{"indicateur": "taux de fraude global (%)", "valeur": 100 * GLOBAL_RATE},
       {"indicateur": "accuracy d'un modèle qui prédit toujours 'normal' (%)", "valeur": 100 * (1 - GLOBAL_RATE)},
       {"indicateur": "rappel de ce modèle (%)", "valeur": 0.0},
       {"indicateur": "ratio normales / fraudes", "valeur": (n_clean - total_fraud) / total_fraud}]
# Échantillons aléatoires de 1 % : variabilité du nombre de fraudes observées
for seed in (1, 2, 3):
    s = df.sample(fraction=0.01, seed=seed).agg(F.count("*"), F.sum("isFraud")).first()
    imb.append({"indicateur": f"échantillon aléatoire 1 % (seed {seed}) : fraudes / lignes", "valeur": f"{s[1]} / {s[0]}"})
strat = df.sampleBy("isFraud", {0: 0.01, 1: 1.0}, seed=1).agg(F.count("*"), F.sum("isFraud")).first()
imb.append({"indicateur": "échantillon stratifié (1 % normales, 100 % fraudes) : fraudes / lignes", "valeur": f"{strat[1]} / {strat[0]}"})
imb.append({"indicateur": "montant moyen global vs fraudes", "valeur":
            "{:,.0f} vs {:,.0f}".format(*df.agg(F.avg("amount"), F.avg(F.when(F.col("isFraud") == 1, F.col("amount")))).first())})
save(pd.DataFrame(imb).astype({"valeur": str}), "t8_desequilibre")
""")

# ---------------------------------------------------------------- Task 9
md("""
## Task 9 — Analyse spécialisée : Fraud Behaviour Analysis *(Membre E)*
1. Combinaisons type × montant × soldes : taux de fraude, **lift** (= taux du groupe / taux global) et couverture
   (= fraudes du groupe / toutes les fraudes).
2. Séquences : un destinataire de TRANSFER frauduleux réapparaît-il comme émetteur d'un CASH_OUT ?
3. Règles d'alerte exploratoires mesurées par VP / FP / FN / VN, précision, rappel, F1, sur deux périodes
   (steps ≤ 400 et > 400) pour vérifier leur stabilité.
""")
code(r"""
combo = (df.withColumn("tranche", F.when(F.col("amount") < 10000, "1:<10k").when(F.col("amount") < 100000, "2:10k-100k")
                       .when(F.col("amount") < 1000000, "3:100k-1M").otherwise("4:>=1M"))
         .groupBy("type", "tranche", "origEmptied", "destZeroBoth")
         .agg(F.count("*").alias("n"), F.sum("isFraud").alias("n_fraud"))
         .withColumn("taux_fraude_pct", 100 * F.col("n_fraud") / F.col("n"))
         .withColumn("lift", (F.col("n_fraud") / F.col("n")) / F.lit(GLOBAL_RATE))
         .withColumn("couverture_pct", 100 * F.col("n_fraud") / F.lit(total_fraud))
         .filter(F.col("n") >= 500).orderBy(F.desc("lift")))
show(combo, "t9_combinaisons", 15)

prof = df.groupBy("type", "isFraud").agg(
    F.count("*").alias("n"), F.avg("amount").alias("montant_moyen"),
    F.avg("origEmptied").alias("part_solde_emetteur_vide"), F.avg("amountEqOldOrg").alias("part_montant_egal_solde"),
    F.avg("destZeroBoth").alias("part_dest_solde_0_0"),
    F.avg((F.abs("errorBalanceOrig") > EPS).cast("int")).alias("part_erreur_solde_emetteur"),
    F.avg((F.abs("errorBalanceDest") > EPS).cast("int")).alias("part_erreur_solde_dest")
).filter(F.col("type").isin("TRANSFER", "CASH_OUT")).orderBy("type", "isFraud")
show(prof, "t9_profil_fraude_vs_normal")
""")
code(r"""
# Séquence TRANSFER frauduleux -> CASH_OUT depuis le compte destinataire
tf = df.filter("isFraud = 1 AND type = 'TRANSFER'").select(F.col("nameDest").alias("acct"), F.col("step").alias("step_transfer"))
co = df.filter("type = 'CASH_OUT'").select(F.col("nameOrig").alias("acct"), F.col("step").alias("step_cashout"), "isFraud")
chain = tf.join(co, "acct", "inner").filter("step_cashout >= step_transfer")
# Paires dans la même step entre TRANSFER et CASH_OUT frauduleux de même montant (motif de PaySim)
pair = (df.filter("isFraud = 1 AND type = 'TRANSFER'").select("step", "amount", F.col("nameOrig").alias("o_t"))
        .join(df.filter("isFraud = 1 AND type = 'CASH_OUT'").select("step", "amount", F.col("nameOrig").alias("o_c")), ["step", "amount"]))
seq_res = pd.DataFrame([
    {"analyse": "TRANSFER frauduleux", "valeur": tf.count()},
    {"analyse": "dont destinataire réapparaissant comme émetteur d'un CASH_OUT ultérieur", "valeur": chain.select("acct").distinct().count()},
    {"analyse": "CASH_OUT frauduleux ayant un TRANSFER frauduleux de même step et même montant", "valeur": pair.select("o_c", "step", "amount").distinct().count()},
    {"analyse": "CASH_OUT frauduleux au total", "valeur": df.filter("isFraud = 1 AND type = 'CASH_OUT'").count()}])
save(seq_res, "t9_sequences")
""")
code(r"""
R = {
    "R0 système : isFlaggedFraud = 1": F.col("isFlaggedFraud") == 1,
    "R1 : type ∈ {TRANSFER, CASH_OUT}": F.col("type").isin("TRANSFER", "CASH_OUT"),
    "R2 : R1 ET solde émetteur vidé (old>0, new=0)": F.col("type").isin("TRANSFER", "CASH_OUT") & (F.col("origEmptied") == 1),
    "R3 : R1 ET montant = solde émetteur": F.col("type").isin("TRANSFER", "CASH_OUT") & (F.col("amountEqOldOrg") == 1),
    "R4 : TRANSFER ET solde dest. 0 avant et après": (F.col("type") == "TRANSFER") & (F.col("destZeroBoth") == 1),
    "R5 : R3 OU R4": (F.col("type").isin("TRANSFER", "CASH_OUT") & (F.col("amountEqOldOrg") == 1)) | ((F.col("type") == "TRANSFER") & (F.col("destZeroBoth") == 1)),
    "R6 : R2 ET montant > 100 000": F.col("type").isin("TRANSFER", "CASH_OUT") & (F.col("origEmptied") == 1) & (F.col("amount") > 100000),
}
def evaluate(d, period):
    exprs = []
    for i, cond in enumerate(R.values()):
        c = F.coalesce(cond, F.lit(False))
        exprs += [F.sum((c & (F.col("isFraud") == 1)).cast("int")).alias(f"tp{i}"), F.sum((c & (F.col("isFraud") == 0)).cast("int")).alias(f"fp{i}"),
                  F.sum((~c & (F.col("isFraud") == 1)).cast("int")).alias(f"fn{i}"), F.sum((~c & (F.col("isFraud") == 0)).cast("int")).alias(f"tn{i}")]
    r = d.agg(*exprs).first(); rows = []
    for i, name in enumerate(R):
        tp, fp, fn, tn = (r[f"{k}{i}"] for k in ("tp", "fp", "fn", "tn"))
        prec = tp / (tp + fp) if tp + fp else 0.0; rec = tp / (tp + fn) if tp + fn else 0.0
        rows.append({"periode": period, "regle": name, "VP": tp, "FP": fp, "FN": fn, "VN": tn,
                     "precision_pct": 100 * prec, "rappel_pct": 100 * rec,
                     "F1": 2 * prec * rec / (prec + rec) if prec + rec else 0.0,
                     "taux_faux_positifs_pct": 100 * fp / (fp + tn), "accuracy_pct": 100 * (tp + tn) / (tp + fp + fn + tn)})
    return rows
rules = pd.DataFrame(evaluate(df, "tout") + evaluate(df.filter("step <= 400"), "steps 1-400") + evaluate(df.filter("step > 400"), "steps 401-743"))
save(rules, "t9_regles")
""")
md("""
### Extension facultative — Spark MLlib (arbre de décision)
Séparation **temporelle** sans fuite : apprentissage sur steps ≤ 400, test sur steps > 400. On se limite aux types
TRANSFER et CASH_OUT (les seuls où des fraudes existent, cf. Task 3). Évaluation : précision, rappel, F1,
PR-AUC et matrice de confusion.
""")
code(r"""
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
feats = ["amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest", "errorBalanceOrig", "errorBalanceDest", "typeIdx"]
ml = df.filter(F.col("type").isin("TRANSFER", "CASH_OUT")).withColumn("label", F.col("isFraud").cast("double"))
train, test = ml.filter("step <= 400"), ml.filter("step > 400")
pipe = Pipeline(stages=[StringIndexer(inputCol="type", outputCol="typeIdx"),
                        VectorAssembler(inputCols=feats, outputCol="features"),
                        DecisionTreeClassifier(labelCol="label", maxDepth=6, seed=42)])
model = pipe.fit(train)
pred = model.transform(test).cache()
cm = pred.groupBy("label", "prediction").count().toPandas()
g = lambda l, p: int(cm[(cm.label == l) & (cm.prediction == p)]["count"].sum())
tp, fp, fn, tn = g(1, 1), g(0, 1), g(1, 0), g(0, 0)
prec, rec = tp / (tp + fp), tp / (tp + fn)
pr_auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="probability", metricName="areaUnderPR").evaluate(pred)
mlres = pd.DataFrame([{"train_lignes": train.count(), "test_lignes": test.count(), "VP": tp, "FP": fp, "FN": fn, "VN": tn,
                       "precision_pct": 100 * prec, "rappel_pct": 100 * rec, "F1": 2 * prec * rec / (prec + rec),
                       "PR_AUC": pr_auc, "accuracy_pct": 100 * (tp + tn) / (tp + fp + fn + tn)}])
save(mlres, "t9_mllib_arbre")
imp = sorted(zip(feats, model.stages[-1].featureImportances.toArray()), key=lambda x: -x[1])
save(pd.DataFrame(imp, columns=["variable", "importance"]), "t9_mllib_importances")
""")
md("## Fin du pipeline")
code(r"""
print("Tables :", len(list(TAB.glob('*.csv'))), "| figures :", len(list(FIG.glob('fig*.png'))))
spark.stop()
""")

# En-têtes d'auteur (règle du module : chaque section identifie son auteur)
HEADERS = [
    ("import os, sys, time", "Configuration de l'environnement Spark", "Meziane Akram"),
    ("schema = StructType", "Task 1: Chargement, exploration et qualité", "Meziane Akram"),
    ("filters = {", "Task 2: Filtrage et exploration avancés", "Meziane Akram"),
    ("MIN_N = 1000", "Task 3: Agrégations multidimensionnelles", "Meziane Akram"),
    ("card = df.agg", "Task 4: Jointures et enrichissement", "Amara Sami Anis"),
    ('df.createOrReplaceTempView("tx")', "Task 5: Spark SQL", "Amara Sami Anis"),
    ("# Figure 1 :", "Task 6: Analyse temporelle et visualisations", "Rezouali Raouf"),
    ("# 1) Classement par groupe", "Task 7: Fonctions de fenêtre", "Rezouali Raouf"),
    ("import pyarrow.csv", "Task 8: Expérimentation des performances", "Hamani Mohammed Dhiaeddine"),
    ("df = cached", "Task 8 (suite): Effet du déséquilibre des classes", "Hamani Mohammed Dhiaeddine"),
    ("combo = (df", "Task 9: Analyse spécialisée : Fraud Behaviour Analysis", "Adjal Ziad"),
    ("from pyspark.ml import Pipeline", "Task 9 (extension): Spark MLlib", "Adjal Ziad"),
]
def add_headers(cells):
    for needle, title, author in HEADERS:
        cell = next(c for c in cells if c.cell_type == "code" and needle in c.source)
        if "# Auteur :" not in cell.source:
            cell.source = f"# ============================================\n# {title}\n# Auteur : {author}\n# ============================================\n" + cell.source
add_headers(cells)

nb = nbf.v4.new_notebook(cells=cells, metadata={"kernelspec": {"name": "python3", "display_name": "Python 3", "language": "python"}})
out = Path(__file__).resolve().parent.parent / "notebooks" / "Mobile_Money_Fraud_Group05.ipynb"
nbf.write(nb, out)
print("écrit :", out)
