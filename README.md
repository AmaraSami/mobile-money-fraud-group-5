# Mobile Money Fraud Detection — Groupe 05

Projet Big Data avec PySpark (Master 2 Informatique) — sujet 5 : *Financial Fraud Intelligence — analyse des transactions Mobile Money* sur le dataset synthétique **PaySim**.

## Équipe

| Membre | Rôle | Identifiant étudiant | GitHub |
|---|---|---|---|
| Amara Sami Anis | Chef de projet (responsable du groupe) | [ID à fournir] | https://github.com/AmaraSami |
| Meziane Akram | Membre | [ID à fournir] | https://github.com/akrammeziane |
| Rezouali Raouf | Membre | [ID à fournir] | https://github.com/RezoualiRaouf |
| Hamani Mohammed Dhiaeddine | Membre | [ID à fournir] | https://github.com/DHiaa03 |
| Adjal Ziad | Membre | [ID à fournir] | [GitHub à ajouter] |

## Répartition des tâches

| Membre | Nom | Tâches |
|---|---|---|
| A | Meziane Akram | 1–3 |
| B | Amara Sami Anis | 4–5 |
| C | Rezouali Raouf | 6–7 |
| D | Hamani Mohammed Dhiaeddine | 8 |
| E | Adjal Ziad | 9 |

## Contenu

```text
mobile-money-fraud-group-05/
├── README.md
├── RAPPORT.md / RAPPORT_Groupe05.docx   rapport final (captures intégrées)
├── notebooks/Mobile_Money_Fraud_Group05.ipynb   notebook exécuté (tâches 1 à 9 + extension MLlib)
├── src/build_notebook.py   génère le notebook ;  src/md_to_docx.py   rapport .md -> .docx
├── output/figures/   graphiques (fig1 à fig4) et logo
├── output/screenshots/   captures Spark UI et notebook
├── output/tables/   tous les tableaux de résultats (CSV) cités dans le rapport
├── output/explain_<plan>.txt   plans physiques explain("formatted")
├── data/   local uniquement (ignoré par Git)
├── docs/   notes de chaque membre et guide GitHub
└── .gitignore
```

`data/` reste local (jamais dans Git) et contient à la fois le CSV brut et les fichiers Parquet dérivés ; le cours suggère `data/raw` et `data/processed`, mais nous gardons un seul dossier `data/` pour ne pas casser les chemins du notebook.

## Reproduire

1. Télécharger `paysim1` depuis Kaggle (https://www.kaggle.com/datasets/ealaxi/paysim1) et décompresser
   `PS_20174392719_1491204439457_log.csv` dans `data/`.
2. Environnement : Java 17, Python 3.12, `pip install "pyspark==3.5.*" pandas matplotlib pyarrow jupyter setuptools`.
3. Exécuter de haut en bas :
   `jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=3600 notebooks/Mobile_Money_Fraud_Group05.ipynb`

Sous Windows sans `winutils.exe`/`hadoop.dll`, Spark ne peut ni écrire de fichiers ni lister un dossier :
le notebook écrit le Parquet avec pyarrow et passe à Spark la liste explicite des fichiers (voir Task 8).
La première cellule fixe `JAVA_HOME` : adaptez le chemin à votre machine.
