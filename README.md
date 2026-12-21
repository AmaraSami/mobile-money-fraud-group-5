# Mobile Money Fraud Detection — Groupe 05

**Projet Big Data avec PySpark — Master 2 Informatique, Université Akli Mohand Oulhadj – Bouira (2026–2027)**
Sujet 5 : *Financial Fraud Intelligence — analyse des transactions Mobile Money* sur le dataset synthétique **PaySim**.

**Scénario.** Nous jouons le rôle de l'équipe data d'un prestataire de paiement mobile. Question centrale : *quelles caractéristiques distinguent les transactions étiquetées comme frauduleuses et comment les comportements varient-ils selon le type d'opération ?*

Rapport complet (captures d'écran incluses) : [`RAPPORT_Groupe05.pdf`](RAPPORT_Groupe05.pdf) / `RAPPORT_Groupe05.docx`. Notebook : [`notebooks/Mobile_Money_Fraud_Group05.ipynb`](notebooks/Mobile_Money_Fraud_Group05.ipynb).
Tous les chiffres ci-dessous proviennent de l'exécution complète du notebook ; chaque tableau est aussi enregistré en CSV dans `output/tables/`.

## Équipe

| Membre | Rôle | Identifiant étudiant | GitHub |
|---|---|---|---|
| Amara Sami Anis | Chef de projet (responsable du groupe) | 222233183211 | https://github.com/AmaraSami |
| Meziane Akram | Membre | 192033027242 | https://github.com/akrammeziane |
| Rezouali Raouf | Membre | 222233146816 | https://github.com/RezoualiRaouf |
| Hamani Mohammed Dhiaeddine | Membre | 212133023664 | https://github.com/DHiaa03 |
| Adjal Ziad | Membre | 212133030679 | https://github.com/ZiadAdal |

| Membre | Nom | Tâches |
|---|---|---|
| A | Meziane Akram | 1–3 : chargement, qualité, filtrage, agrégations. |
| B | Amara Sami Anis | 4–5 : jointures et Spark SQL. |
| C | Rezouali Raouf | 6–7 : visualisations et fonctions Window. |
| D | Hamani Mohammed Dhiaeddine | 8 : performances. |
| E | Adjal Ziad | 9 : analyse spécialisée (Fraud Behaviour Analysis). |

Chaque section du notebook indique son auteur. Les notes personnelles de chaque membre sont dans `docs/`.

## Données

| Élément | Valeur |
|---|---|
| Source | Kaggle — PaySim, *Synthetic Financial Dataset for Fraud Detection* — https://www.kaggle.com/datasets/ealaxi/paysim1 |
| Date de téléchargement | 19/12/2026 (archive `paysim1.zip` via l'API Kaggle) |
| Période / volume traités | steps 1 à 743 (1 step = 1 heure simulée, ≈ 31 jours) ; **6 362 620 lignes**, dataset complet, aucun échantillon |
| Fichier utilisé | `PS_20174392719_1491204439457_log.csv` (seul fichier de l'archive) |
| Taille | CSV 470,7 Mo ; Parquet snappy dérivé 265,0 Mo |
| Colonnes | `step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig, nameDest, oldbalanceDest, newbalanceDest, isFraud, isFlaggedFraud` |

Les données ne sont jamais dans Git (`data/` est ignoré).

## Résumé exécutif

Nous avons analysé l'intégralité de PaySim : **6 362 620 transactions** simulées sur 743 heures, dont **8 213 frauduleuses (0,129 %)**.
La fraude n'existe que dans **TRANSFER** (4 097 cas, taux 0,769 %, le plus élevé) et **CASH_OUT** (4 116 cas, taux 0,184 %).
Sa signature est le **vidage exact du compte émetteur** (montant = solde avant), présent dans 97,6 % des fraudes.
Leur nombre reste stable dans le temps alors que l'activité normale suit un cycle jour/nuit : le taux de fraude explose donc la nuit et après le step 400.
Une règle simple (compte vidé OU TRANSFER vers un destinataire à solde 0/0) atteint 98,7 % de précision et 99,4 % de rappel, contre 0,19 % pour `isFlaggedFraud`.
Ces associations sont propres au simulateur et ne se généralisent pas à la fraude réelle.

## Résultats des Tasks 1 à 7

### Task 1 — Qualité des données
| Contrôle | Résultat |
|---|---|
| Lignes avant / après nettoyage | 6 362 620 / 6 362 620 (0 ligne supprimée) |
| Doublons exacts | 0 |
| Valeurs nulles | 0 sur les 11 colonnes |
| Valeurs impossibles | 0 montant négatif, 0 solde négatif ; 16 montants nuls (tous des CASH_OUT frauduleux) |
| Soldes incohérents | émetteur : 5 077 691 lignes (79,8 %) ; destinataire : 4 188 647 (65,8 %) ; montant > solde émetteur : 4 079 080 (64,1 %) |

Schéma explicite (`StructType`, sans `inferSchema`). Les incohérences de soldes concernent la majorité des lignes et leur profil diffère fortement entre fraudes et normales : elles sont **conservées** et transformées en indicateurs (`errorBalanceOrig`, `origEmptied`, `destZeroBoth`…), pas supprimées. Le CSV brut est aussi converti en Parquet (avec pyarrow, Task 8) ; le nettoyage est refait par Spark à la lecture. Classes : 6 354 407 normales pour 8 213 fraudes (774 pour 1).

### Task 2 — Filtrage et exploration
| Filtre | n | Fraudes | Taux de fraude | Part des fraudes |
|---|---:|---:|---:|---:|
| type = TRANSFER | 532 909 | 4 097 | 0,769 % | 49,9 % |
| type = CASH_OUT | 2 237 500 | 4 116 | 0,184 % | 50,1 % |
| type = PAYMENT | 2 151 495 | 0 | 0 % | 0 % |
| amount > 200 000 | 1 673 570 | 5 471 | 0,327 % | 66,6 % |
| amount > 1 000 000 | 130 626 | 2 706 | 2,07 % | 32,9 % |
| amount > 200 000 ET type ∈ {PAYMENT, CASH_IN, DEBIT} | 475 901 | 0 | 0 % | 0 % |
| step 1–24 (premier jour) | 574 255 | 271 | 0,047 % | 3,3 % |
| step > 400 | 575 590 | 3 736 | 0,649 % | 45,5 % |
| heure simulée 0–5 | 44 438 | 2 054 | 4,62 % | 25,0 % |
| solde émetteur vidé (old > 0, new = 0) | 1 520 581 | 8 012 | 0,527 % | 97,6 % |
| montant = solde émetteur | 8 020 | 8 018 | 99,98 % | 97,6 % |
| isFlaggedFraud = 1 | 16 | 16 | 100 % | 0,19 % |

**20 cas extrêmes** (`output/tables/t2_extremes_top20.csv`) : aucun n'est frauduleux ; ce sont tous des TRANSFER entre les steps 276 et 303, de 57,4 à 92,4 millions, et 19 sur 20 ont un émetteur à solde 0 avant et après. Ces cas sont des incohérences du simulateur, pas des erreurs à supprimer. Le plus gros montant frauduleux est exactement 10 000 000 (287 fois) : plafond du simulateur. Un montant élevé n'est donc pas une preuve de fraude. Outliers : quantiles `approxQuantile` (erreur relative 0,1 %).

### Task 3 — Agrégations
Dénominateurs : taux = fraudes du type / transactions du type ; part des fraudes = fraudes du type / 8 213 ; seuil minimal de 1 000 transactions par groupe.

| Type | Transactions | Montant total (Md) | Fraudes | Taux de fraude | Montant fraudé (Md) |
|---|---:|---:|---:|---:|---:|
| TRANSFER | 532 909 | 485,29 | 4 097 | 0,769 % | 6,07 |
| CASH_OUT | 2 237 500 | 394,41 | 4 116 | 0,184 % | 5,99 |
| PAYMENT | 2 151 495 | 28,09 | 0 | 0 % | 0 |
| DEBIT | 41 432 | 0,23 | 0 | 0 % | 0 |
| CASH_IN | 1 399 284 | 236,37 | 0 | 0 % | 0 |

Par période : les fraudes sont presque constantes (945, 929, 927, 896 par semaine simulée), et il y en a 300 à 375 à chaque heure de la journée ; le taux va de 0,05 % (18 h) à 22,3 % (4 h) uniquement parce que le volume normal varie.

### Task 4 — Jointures
| Jointure | Type | Entrée | Sortie | Non appariées |
|---|---|---:|---:|---:|
| transactions ⟕ agrégats destinataire (`nameDest`) | left | 6 362 620 | 6 362 620 | 0 |
| transactions ⟕ agrégats émetteur (`nameOrig`) | left | 6 362 620 | 6 362 620 | 0 |
| transactions ⟕ référentiel des types (broadcast) | left | 6 362 620 | 6 362 620 | 0 |
| émetteurs ⋈ destinataires (même compte) | inner | 6 353 307 | 1 769 | 6 351 538 |

Aucune multiplication de lignes (relations N:1). Seuls 1 769 comptes sont à la fois émetteurs et destinataires ; les séquences par compte se font donc côté destinataire. Le référentiel des types (5 lignes) est diffusé (broadcast) ; ce serait inadapté à une grande table.

### Task 5 — Spark SQL
Trois requêtes sur la vue temporaire `tx` (`GROUP BY`, `HAVING`, fonction de fenêtre) :
- **Q1** taux et montants par type : TRANSFER 0,7688 % (6 067 213 184,01 fraudé), CASH_OUT 0,1840 % (5 989 202 243,83), les trois autres types 0.
- **Q2** taux par type et tranche de montant : pour CASH_OUT, 0,10–0,20 % jusqu'à 1 M puis 81,6 % au-delà ; pour TRANSFER, le taux le plus élevé est dans la tranche < 10 000 (2,15 %).
- **Q3** `isFlaggedFraud` : VP 16, FP 0, FN 8 197 → précision 100 %, rappel 0,1948 %.

Comparaison SQL / DataFrame : comptes par type identiques (vérifié par `assert`), même optimiseur Catalyst ; SQL 1,36 s contre DataFrame 1,01 s (la requête SQL calcule aussi une fenêtre et des montants).

### Task 6 — Visualisations
Les agrégations sont calculées par Spark ; seuls les résultats agrégés sont convertis en pandas.

![Fig. 1](output/figures/fig1_distribution_montants.png)
**Fig. 1.** Les montants frauduleux sont décalés vers la droite (médiane environ 5,9 fois plus élevée) et s'arrêtent net à 10^7 (plafond de 10 000 000). Les distributions se recouvrent entre 10^4 et 10^6 : le montant seul ne sépare pas les classes.

![Fig. 2](output/figures/fig2_fraude_par_step.png)
**Fig. 2.** Le volume normal suit un cycle journalier marqué et chute après le step ≈ 400, alors que le nombre de fraudes par step reste du même ordre (environ 5 à 25). La proportion de fraudes (taux mobile sur 24 steps) passe de 0,05–0,1 % sur les steps actifs à 1–3 % après le step 430, et atteint 100 % quand seules des fraudes sont enregistrées.

![Fig. 3](output/figures/fig3_fraude_par_heure.png)
**Fig. 3.** Par heure simulée, les fraudes sont réparties uniformément alors que l'activité normale varie fortement : le taux de fraude est de 22,3 % à 4 h contre 0,05 % à 18 h.

![Fig. 4](output/figures/fig4_parts_par_type.png)
**Fig. 4.** PAYMENT représente 33,8 % des transactions mais 0 % des fraudes, alors que TRANSFER pèse 8,4 % des transactions, 42,4 % du montant et 49,9 % des fraudes.

### Task 7 — Fonctions de fenêtre
| Analyse | Fonction(s) | Résultat principal |
|---|---|---|
| Classement par groupe | `row_number()` sur `partitionBy("type").orderBy(desc("amount"))` ; `dense_rank()` des jours | Les 3 plus gros CASH_OUT sont des fraudes de 10 000 000 ; les 3 plus gros TRANSFER (jusqu'à 92,4 M) sont normaux |
| Variation entre périodes | `lag("n_fraud")` sur `orderBy("day")` | Les fraudes varient peu d'un jour à l'autre (271 → 309 → 310 → 262) alors que le volume passe de 574 255 à 1 070 |
| Cumul / moyenne mobile | `sum().over(rowsBetween(unboundedPreceding, 0))` ; taux mobile `rowsBetween(-23, 0)` | Au step 336 : 75,2 % des transactions mais 45,9 % des fraudes sont passées |
| Séquences par destinataire | `row_number`, `lag`, `lead`, cumul, moyenne mobile sur `partitionBy("nameDest")` | 62,5 % des fraudes sont la première réception du compte (13,5 % pour les normales) |

**Fenêtre vs groupBy.** Un `groupBy` renvoie une seule ligne par groupe (le détail disparaît) ; une fonction de fenêtre calcule une valeur pour chaque ligne à partir des lignes voisines de sa partition (`partitionBy`, `orderBy`, cadre `rowsBetween`) et conserve toutes les lignes.

## Task 8 — Expérimentation des performances

Opération mesurée : agrégation par type (`count`, `sum(amount)`, `sum(isFraud)`) suivie d'un `collect()` sur les 6 362 620 lignes, 3 exécutions par configuration. Machine : AMD Ryzen 3 4300GE (4 cœurs / 8 threads), 15,4 Go de RAM, Windows 11, Java 17, Python 3.12, Spark 3.5.10 en mode local, `spark.driver.memory = 6g`, `spark.sql.shuffle.partitions = 16`, AQE activé.

| Configuration | Run 1 (s) | Run 2 (s) | Run 3 (s) | Moyenne (s) | Écart-type (s) |
|---|---:|---:|---:|---:|---:|
| local[1], CSV brut | 11,49 | 7,08 | 7,24 | 8,60 | 2,50 |
| local[*], CSV brut | 2,37 | 2,12 | 2,17 | 2,22 | 0,13 |
| local[*], Parquet | 5,68 | 0,55 | 0,49 | 2,24 | 2,98 |
| Parquet non partitionné, filtre type=TRANSFER | 0,42 | 0,25 | 0,29 | 0,32 | 0,09 |
| Parquet partitionné par type, filtre type=TRANSFER | 3,93 | 0,22 | 0,25 | 1,47 | 2,13 |
| Sans cache (3 requêtes) | 30,27 | 33,98 | 45,49 | 36,58 | 7,93 |
| Avec cache (3 requêtes) | 2,52 | 1,27 | 1,22 | 1,67 | 0,74 |
| Partitionnement A : 8 partitions (nameDest) | 1,07 | 0,88 | 0,79 | 0,91 | 0,14 |
| Partitionnement B : 64 partitions (nameDest) | 0,90 | 1,06 | 0,90 | 0,95 | 0,10 |
| Jointure broadcast hash | 0,77 | 0,50 | 0,48 | 0,58 | 0,16 |
| Jointure sort-merge | 2,86 | 2,71 | 2,62 | 2,73 | 0,12 |

- **Cœurs** : `local[1]` → `local[*]` : ×3,9 (parsing CSV parallélisé par blocs).
- **CSV → Parquet** : ×4 en lecture après la première exécution (lecture colonnaire de 3 colonnes), −44 % d'espace ; la première lecture est plus lente (session froide) et gonfle la moyenne.
- **Cache** : ×22 pour trois requêtes réutilisant le même DataFrame ; sans cache, chaque requête relit le Parquet et refait le nettoyage (dont `dropDuplicates()`).
- **Partitionnement 8 vs 64** : différence non significative à cette échelle.
- **Broadcast vs sort-merge** : ×4,7, car le sort-merge redistribue et trie 6,3 M de lignes (`Exchange` + `Sort`) alors que le broadcast envoie la table de 5 lignes.
- **Limites** : une seule machine, 3 exécutions par configuration, sensibilité au cache disque de Windows et au réchauffement de la JVM. Plans `explain("formatted")` dans `output/explain_<plan>.txt` ; captures Spark UI dans `output/screenshots/` et dans le rapport.

Effet du déséquilibre : un modèle qui répond toujours « normal » obtient 99,87 % d'accuracy avec un rappel nul ; un échantillon aléatoire de 1 % ne contient que 73 à 92 fraudes selon le tirage ; l'échantillon stratifié (`sampleBy`) conserve les 8 213 fraudes.

## Task 9 — Fraud Behaviour Analysis

**Méthode.** Profil fraudes / normales (TRANSFER et CASH_OUT) ; combinaisons type × tranche de montant × émetteur vidé × destinataire à 0/0 avec taux, lift et couverture (groupes ≥ 500 lignes) ; séquences TRANSFER → CASH_OUT ; règles d'alerte évaluées par matrice de confusion sur toute la période puis sur deux sous-périodes (steps 1–400 et 401–743) ; extension MLlib.

**Combinaisons les plus associées à la fraude** : « TRANSFER ≥ 1 M, émetteur vidé, destinataire 0/0 » (1 198 fraudes sur 1 206, 99,3 %, lift 770) et « CASH_OUT ≥ 1 M, émetteur vidé » (98,5 %). À l'inverse, « CASH_OUT 100 k – 1 M avec émetteur vidé » (721 115 lignes) n'a que 0,26 % de fraudes : vider son compte n'est pas suspect en soi.

**Séquences.** 4 075 des 4 116 CASH_OUT frauduleux ont un TRANSFER frauduleux de même step et même montant, mais le destinataire du transfert ne réapparaît presque jamais comme émetteur du retrait : le lien passe par le step et le montant, pas par l'identifiant de compte.

**Règles d'alerte (toute la période)**

| Règle | VP | FP | FN | Précision | Rappel | F1 |
|---|---:|---:|---:|---:|---:|---:|
| R0 système : `isFlaggedFraud` = 1 | 16 | 0 | 8 197 | 100 % | 0,19 % | 0,004 |
| R1 : type ∈ {TRANSFER, CASH_OUT} | 8 213 | 2 762 196 | 0 | 0,30 % | 100 % | 0,006 |
| R2 : R1 ET émetteur vidé | 8 012 | 1 180 062 | 201 | 0,67 % | 97,55 % | 0,013 |
| R3 : R1 ET montant = solde émetteur | 8 018 | 1 | 195 | 99,99 % | 97,63 % | 0,988 |
| R4 : TRANSFER ET destinataire 0/0 | 4 068 | 106 | 4 145 | 97,46 % | 49,53 % | 0,657 |
| **R5 : R3 OU R4** | 8 166 | 107 | 47 | 98,71 % | 99,43 % | 0,991 |
| R6 : R2 ET montant > 100 000 | 6 327 | 929 493 | 1 886 | 0,68 % | 77,04 % | 0,013 |

Stabilité temporelle (règles fixées a priori) : R5 obtient F1 = 0,984 sur les steps 1–400 et 0,998 sur les steps 401–743.

**Extension MLlib** — arbre de décision (profondeur 6), TRANSFER et CASH_OUT seulement, apprentissage sur les steps ≤ 400 et test sur les steps > 400 (sans fuite temporelle) : précision 99,84 %, rappel 99,63 %, F1 0,997, PR-AUC 0,9999. Ce score quasi parfait confirme que les fraudes PaySim sont trivialement séparables par les soldes ; il ne présage pas des performances sur des données réelles.

**Réponses aux questions métier.**
1. *Type au taux de fraude le plus élevé ?* TRANSFER : 0,769 % (4 097 / 532 909), quatre fois CASH_OUT (0,184 %).
2. *Le type avec le plus de fraudes a-t-il aussi le montant total le plus élevé ?* Non : CASH_OUT a le plus de fraudes (4 116 contre 4 097), mais TRANSFER a le plus gros montant total (485,3 Md) et le plus gros montant fraudé (6,07 Md).
3. *Incohérences de soldes ?* 79,8 % côté émetteur, 65,8 % côté destinataire ; les comptes marchands ont tous un solde 0/0 ; CASH_IN suit une convention de signe inverse ; 16 fraudes ont un montant nul.
4. *Pourquoi l'accuracy trompe ?* Avec 0,129 % de fraudes, prédire « normal » partout donne 99,87 % d'accuracy et 0 fraude détectée : il faut lire précision, rappel, F1 et PR-AUC.
5. *Limites du caractère synthétique ?* Les règles et le modèle « apprennent le simulateur » (vidage du compte, plafond de 10 M, rythme constant) ; aucune généralisation à la fraude réelle.

## Limites

- Données entièrement simulées, 31 jours, pas de dates réelles : « nuit » et « jour » sont des heures simulées.
- Des soldes à 0 jouent le rôle de valeurs manquantes (comptes marchands, émetteurs 0/0) ; nous les avons gardés. Les soldes sont directement liés à l'étiquette dans le simulateur (risque de fuite d'information).
- Seuils exploratoires choisis par le groupe (200 000, 1 000 et 500 observations minimum, coupure au step 400) ; les règles ont été construites en regardant toute la période.
- Un taux de fraude élevé sur une période peu active vient d'un petit dénominateur ; le lift est instable pour les petits groupes.
- Environnement : un seul PC en mode local, 3 exécutions par configuration ; sans `winutils.exe`/`hadoop.dll`, le Parquet a été écrit avec pyarrow et lu par Spark.
- Les données ne permettent de conclure ni à une causalité, ni à une règle universelle de fraude réelle, ni à un coût réel des faux positifs.

## Contributions individuelles

| Membre | Tâches | Contribution |
|---|---|---|
| Meziane Akram | 1–3 | Chargement avec schéma explicite, contrôles de qualité et de cohérence des soldes, filtres et cas extrêmes, agrégations par type, jour, heure et semaine |
| Amara Sami Anis | 4–5 | Agrégats par compte, jointures contrôlées, trois requêtes Spark SQL et comparaison avec l'API DataFrame |
| Rezouali Raouf | 6–7 | Figures 1 à 4, analyse temporelle, fonctions de fenêtre (classement, lag, cumuls, taux mobile, séquences) |
| Hamani Mohammed Dhiaeddine | 8 | Conversion Parquet, mesures de performance, partitionnement, cache, jointures, plans `explain`, captures Spark UI, effet du déséquilibre |
| Adjal Ziad | 9 | Profil des fraudes, combinaisons et lift, séquences, règles d'alerte, stabilité temporelle, extension MLlib |

## Conclusion

Les transactions frauduleuses de PaySim se distinguent d'abord par leur type, puis par l'état des soldes, et non par leur montant ou leur heure. (1) La fraude n'existe que dans TRANSFER (taux le plus élevé, 0,769 %) et CASH_OUT, à parts presque égales. (2) Le vidage exact du compte émetteur couvre 97,6 % des fraudes ; combiné au destinataire à solde 0/0, il donne une règle à 98,7 % de précision et 99,4 % de rappel. (3) La fraude est constante dans le temps alors que l'activité normale varie : les pics de taux la nuit ou après le step 400 sont des effets de dénominateur, et l'accuracy est trompeuse. Ces résultats sont des artefacts du simulateur : une validation sur des données réelles ou un autre simulateur reste nécessaire.

## Contenu du dépôt

```text
mobile-money-fraud-group-5/
├── README.md
├── RAPPORT_Groupe05.pdf / .docx / RAPPORT.md   rapport final (captures intégrées)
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
