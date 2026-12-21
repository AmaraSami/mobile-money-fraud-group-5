<!--COVER-->

<div class="pagebreak"></div>

**Équipe du projet**

| Membre | Rôle | Identifiant étudiant | GitHub |
|---|---|---|---|
| Amara Sami Anis | Chef de projet (responsable du groupe) | [ID à fournir] | https://github.com/AmaraSami |
| Meziane Akram | Membre | [ID à fournir] | https://github.com/akrammeziane |
| Rezouali Raouf | Membre | [ID à fournir] | https://github.com/RezoualiRaouf |
| Hamani Mohammed Dhiaeddine | Membre | [ID à fournir] | https://github.com/DHiaa03 |
| Adjal Ziad | Membre | [ID à fournir] | [GitHub à ajouter] |

Notebook : `notebooks/Mobile_Money_Fraud_Group05.ipynb` — Date : 19 décembre 2026. Tous les chiffres de ce rapport proviennent de l'exécution complète du notebook (de haut en bas) ; chaque tableau est aussi enregistré en CSV dans `output/tables/`.

<div class="pagebreak"></div>

## 1. Résumé exécutif

Nous avons analysé l'intégralité de PaySim : **6 362 620 transactions** simulées sur 743 heures, dont **8 213 frauduleuses (0,129 %)**. La fraude n'existe que dans **TRANSFER** (4 097 cas, taux 0,769 %, le plus élevé) et **CASH_OUT** (4 116 cas, taux 0,184 %). Sa signature est le **vidage exact du compte émetteur** (montant = solde avant), présent dans 97,6 % des fraudes. Leur nombre reste stable dans le temps alors que l'activité normale suit un cycle jour/nuit : le taux de fraude explose donc la nuit et après le step 400. Une règle simple (compte vidé OU TRANSFER vers un destinataire à solde 0/0) atteint 98,7 % de précision et 99,4 % de rappel, contre 0,19 % pour `isFlaggedFraud`. Ces associations sont propres au simulateur et ne se généralisent pas à la fraude réelle.

## 2. Description des données

| Élément | Valeur |
|---|---|
| Source / URL | Kaggle — PaySim, Synthetic Financial Dataset for Fraud Detection — https://www.kaggle.com/datasets/ealaxi/paysim1 |
| Date de téléchargement | 19/12/2026 (archive `paysim1.zip` via l'API Kaggle) |
| Période couverte | steps 1 à 743 (1 step = 1 heure simulée, ≈ 31 jours) ; aucune date réelle |
| Fichiers utilisés | `PS_20174392719_1491204439457_log.csv` (seul fichier de l'archive) |
| Format source | CSV avec en-tête (archive ZIP de 177,8 Mo) |
| Taille totale sur disque | 470,7 Mo (493 534 783 octets) ; Parquet snappy dérivé : 265,0 Mo |
| Nombre de lignes avant nettoyage | 6 362 620 |
| Nombre de lignes après nettoyage | 6 362 620 |
| Principales colonnes | `step`, `type`, `amount`, `nameOrig`, `oldbalanceOrg`, `newbalanceOrig`, `nameDest`, `oldbalanceDest`, `newbalanceDest`, `isFraud` (cible), `isFlaggedFraud` |

Colonnes dérivées : `day`, `hour` (= (step−1) mod 24), `destKind` (C client / M marchand), `errorBalanceOrig`,
`errorBalanceDest`, `origEmptied`, `amountEqOldOrg`, `destZeroBoth`.

**Déséquilibre des classes :** 6 354 407 transactions normales pour 8 213 fraudes, soit **774 normales pour 1 fraude**.

## 3. Task 1 — Qualité des données

| Contrôle | Résultat |
|---|---|
| Lignes avant nettoyage | 6 362 620 |
| Lignes après nettoyage | 6 362 620 (0 ligne supprimée) |
| Doublons détectés | 0 doublon exact |
| Valeurs nulles principales | 0 null / NaN dans les 11 colonnes |
| Valeurs incohérentes détectées | 0 montant négatif, 0 solde négatif ; 16 montants nuls (tous des CASH_OUT frauduleux) ; 5 077 691 lignes (79,8 %) avec solde émetteur incohérent ; 4 188 647 (65,8 %) avec solde destinataire incohérent ; 4 079 080 (64,1 %) où le montant dépasse le solde émetteur |
| Règles de nettoyage appliquées | suppression des lignes à clé/montant manquant, des doublons exacts et des montants négatifs ; les incohérences sont **conservées** et transformées en indicateurs |

![Capture 1 — Chargement avec schéma explicite (Task 1)](output/screenshots/nb_task1_chargement.png){width=15}

Le schéma est déclaré explicitement (`StructType`) : `inferSchema` relirait les 470 Mo et pourrait typer `step` ou les
indicateurs autrement. La règle de cohérence testée est : émetteur `oldbalanceOrg − amount = newbalanceOrig`,
destinataire `oldbalanceDest + amount = newbalanceDest` (tolérance 0,01).

| Type | Étiquette | n | % incohérence émetteur | % incohérence destinataire | % destinataire solde 0 avant/après |
|---|---|---:|---:|---:|---:|
| CASH_IN | normale | 1 399 284 | 100,0 | 100,0 | 11,4 |
| CASH_OUT | normale | 2 233 384 | 89,2 | 22,7 | 0,1 |
| CASH_OUT | fraude | 4 116 | 0,6 | 13,2 | 0,2 |
| DEBIT | normale | 41 432 | 30,1 | 23,2 | 0,0 |
| PAYMENT | normale | 2 151 495 | 54,2 | 100,0 | 100,0 |
| TRANSFER | normale | 528 812 | 96,2 | 22,1 | 0,0 |
| TRANSFER | fraude | 4 097 | 0,5 | 99,95 | 99,3 |

**Choix de nettoyage et informations perdues.** Aucune ligne n'a dû être supprimée : le fichier ne contient ni null,
ni doublon, ni montant négatif. Nous n'avons volontairement **pas** filtré les incohérences de soldes : elles concernent
la majorité des lignes et leur profil diffère fortement entre fraudes et non-fraudes (les fraudes sont *cohérentes* côté
émetteur à 99,4 %, les normales ne le sont pas). Les supprimer aurait détruit le signal principal de l'analyse. Pour CASH_IN,
l'incohérence de 100 % s'explique par une convention de signe (le compte émetteur est crédité) ; pour PAYMENT, les
comptes marchands (`M…`) n'ont pas de solde renseigné (0 avant et après). Les 16 montants nuls sont gardés et signalés.

![Capture 2 — Contrôles de qualité et nettoyage (Task 1)](output/screenshots/nb_task1_qualite.png){width=15}

## 4. Task 2 — Filtrage et exploration

Chaque filtre est accompagné de son taux de fraude (fraudes du filtre / lignes du filtre) et de sa part des fraudes
(fraudes du filtre / 8 213).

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

**Un montant élevé n'est pas une preuve de fraude :** au-dessus de 1 000 000, 97,9 % des transactions sont normales, et
les 475 901 grosses opérations PAYMENT/CASH_IN/DEBIT ne comptent aucune fraude.

**Quantiles des montants** (approxQuantile, erreur relative 0,1 %) :

| Groupe | 1 % | 25 % | Médiane | 75 % | 90 % | 99 % | Max |
|---|---:|---:|---:|---:|---:|---:|---:|
| Normales | 456 | 13 345 | 74 581 | 208 168 | 363 439 | 1 568 156 | 92 445 517 |
| Frauduleuses | 1 650 | 126 690 | 438 859 | 1 504 870 | 4 480 592 | 10 000 000 | 10 000 000 |

**Cas extrêmes (20 plus gros montants) :**

| step | type | amount | oldbalanceOrg | newbalanceOrig | oldbalanceDest | newbalanceDest | isFraud |
|---:|---|---:|---:|---:|---:|---:|---:|
| 276 | TRANSFER | 92 445 516,64 | 0 | 0 | 9 595,98 | 92 455 112,62 | 0 |
| 300 | TRANSFER | 73 823 490,36 | 0 | 0 | 93 624 010,19 | 167 447 500,55 | 0 |
| 303 | TRANSFER | 71 172 480,42 | 0 | 0 | 113 461 513,64 | 184 633 994,07 | 0 |
| 286 | TRANSFER | 69 886 731,30 | 0 | 0 | 151 538 710,86 | 221 425 442,16 | 0 |
| 284 | TRANSFER | 69 337 316,27 | 0 | 0 | 113 007 240,28 | 182 344 556,54 | 0 |
| 286 | TRANSFER | 67 500 761,29 | 0 | 0 | 86 356 149,52 | 153 856 910,81 | 0 |
| 302 | TRANSFER | 66 761 272,21 | 0 | 0 | 68 742 058,42 | 135 503 330,62 | 0 |
| 284 | TRANSFER | 64 234 448,19 | 0 | 0 | 65 976 908,56 | 166 302 068,86 | 0 |
| 298 | TRANSFER | 63 847 992,58 | 0 | 0 | 72 171 494,33 | 136 019 486,91 | 0 |
| 303 | TRANSFER | 63 294 839,63 | 0 | 0 | 75 125 284,21 | 138 420 123,84 | 0 |
| 301 | TRANSFER | 62 785 416,91 | 0 | 0 | 142 473 625,74 | 205 259 042,65 | 0 |
| 303 | TRANSFER | 61 733 761,65 | 0 | 0 | 189 381 199,14 | 251 114 960,79 | 0 |
| 276 | TRANSFER | 60 965 275,64 | 0 | 0 | 0 | 60 965 275,64 | 0 |
| 285 | TRANSFER | 60 642 003,00 | 0 | 0 | 90 896 707,86 | 151 538 710,86 | 0 |
| 278 | TRANSFER | 60 154 456,05 | 0 | 0 | 68 187 825,99 | 128 342 282,04 | 0 |
| 283 | TRANSFER | 59 579 503,33 | 0 | 0 | 61 888 198,69 | 121 467 702,01 | 0 |
| 276 | TRANSFER | 58 944 752,64 | 0 | 0 | 91 069 898,17 | 150 014 650,81 | 0 |
| 302 | TRANSFER | 58 318 373,20 | 0 | 0 | 92 009 755,45 | 150 328 128,64 | 0 |
| 303 | TRANSFER | 57 787 800,93 | 42 228,75 | 0 | 136 873 580,83 | 194 661 381,76 | 0 |
| 281 | TRANSFER | 57 436 619,46 | 0 | 0 | 71 731 839,82 | 129 168 459,28 | 0 |

Ces cas sont intéressants car **aucun n'est frauduleux** : ce sont tous des TRANSFER, concentrés entre les steps
276 et 303, et tous sont **aberrants comptablement**. Pour 19 des 20, l'émetteur a un solde de 0 avant et après
alors qu'il envoie de 57,4 à 92,4 millions ; le 19e (step 303, 57 787 800,93) n'avait que
42 228,75 avant l'opération. À l'inverse,
le montant frauduleux maximal est exactement **10 000 000**, valeur répétée 287 fois parmi les fraudes : c'est vraisemblablement un
plafond du simulateur, pas un comportement observé dans la réalité.

## 5. Task 3 — Agrégations

**Dénominateurs :** taux de fraude = fraudes du type / transactions du type ; part des fraudes = fraudes du type / 8 213 ;
part du montant = montant du type / montant total (1 144,39 milliards). Seuil minimal : un taux n'est interprété que pour
un groupe d'au moins 1 000 transactions (tous les types le dépassent).

| Type | Transactions | % des transactions | Montant total (milliards) | % du montant | Fraudes | Taux de fraude | Montant fraudé (milliards) | % du montant fraudé |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| TRANSFER | 532 909 | 8,38 % | 485,29 | 42,41 % | 4 097 | **0,769 %** | 6,07 | 50,3 % |
| CASH_OUT | 2 237 500 | 35,17 % | 394,41 | 34,46 % | 4 116 | 0,184 % | 5,99 | 49,7 % |
| PAYMENT | 2 151 495 | 33,81 % | 28,09 | 2,45 % | 0 | 0 % | 0 | 0 % |
| DEBIT | 41 432 | 0,65 % | 0,23 | 0,02 % | 0 | 0 % | 0 | 0 % |
| CASH_IN | 1 399 284 | 21,99 % | 236,37 | 20,65 % | 0 | 0 % | 0 | 0 % |

![Capture 3 — Agrégation par type (Task 3)](output/screenshots/nb_task3_par_type.png){width=15}

**Par période.** Les fraudes sont presque constantes dans le temps : 945, 929, 927 et 896 par semaine simulée
(semaines 1 à 4), puis 400 sur les 3 derniers jours ; chaque semaine, TRANSFER et CASH_OUT en comptent presque autant
(par ex. 945 / 959 en semaine 1). Par heure simulée, il y a 300 à 375 fraudes à **chaque** heure, alors que le volume
normal varie de 1 241 transactions (heure 3) à 647 814 (heure 18). Le taux de fraude va donc de 0,05 % (18 h) à
22,3 % (4 h).

**Interprétation :** TRANSFER se distingue par le taux le plus élevé ; CASH_OUT apporte autant de fraudes, mais diluées
dans un volume quatre fois plus grand. Les périodes « à risque » (nuit simulée, steps > 400) sont surtout des périodes de
**faible activité normale** : le nombre de fraudes n'y augmente pas, c'est le dénominateur qui baisse.

## 6. Task 4 — Jointures

Cardinalités : **6 353 307 émetteurs distincts** et **2 722 362 destinataires distincts** pour 6 362 620 transactions. Un destinataire reçoit en moyenne 2,34 transactions (médiane 1, maximum 113).

| Jointure | Type | Lignes en entrée | Lignes en sortie | Non-appariées |
|---|---|---:|---:|---:|
| transactions ⟕ agrégats par destinataire (clé `nameDest`) | left | 6 362 620 | 6 362 620 | 0 |
| transactions ⟕ agrégats par émetteur (clé `nameOrig`) | left | 6 362 620 | 6 362 620 | 0 |
| transactions ⟕ référentiel des types (clé `type`, broadcast) | left | 6 362 620 | 6 362 620 | 0 |
| émetteurs ⋈ destinataires (même identifiant de compte) | inner | 6 353 307 | 1 769 | 6 351 538 |

**Clés et cardinalités.** Les agrégats par compte ont une ligne par clé, donc les jointures transactions → agrégats sont
de type N:1 : le nombre de lignes doit rester exactement 6 362 620, ce qui est vérifié, sans aucune ligne non appariée ni
clé nulle. Le référentiel des types (5 lignes, créé en SQL `VALUES`) est diffusé (`broadcast`). La jointure
émetteurs/destinataires montre que seuls **1 769 comptes** apparaissent dans les deux rôles : les identifiants émetteurs
sont presque tous uniques (6 344 009 émetteurs n'ont qu'une transaction, 9 283 en ont 2, 15 en ont 3). Les séquences par
compte se font donc côté destinataire.

**Enrichissement.** Les destinataires de fraudes ont en moyenne un historique plus court (8,1 transactions reçues contre
11,2 pour les destinataires de transactions normales). 8 125 destinataires ont reçu exactement une fraude et seulement 44
en ont reçu deux : il n'y a pas de « compte mule » réutilisé de façon massive dans PaySim. Les 10 destinataires les plus
actifs reçoivent 97 à 113 transactions chacun, sans aucune fraude.

![Capture 4 — Contrôle des jointures (Task 4)](output/screenshots/nb_task4_jointures.png){width=15}

## 7. Task 5 — Spark SQL

Les trois requêtes interrogent la vue temporaire `tx` (le DataFrame nettoyé).

**Q1 — taux et montants de fraude par type** (taux = fraudes du type / transactions du type ; part = fraudes du type /
toutes les fraudes, via une fonction de fenêtre `SUM(SUM(isFraud)) OVER ()`) :

```sql
SELECT type, COUNT(*) AS n_transactions, SUM(isFraud) AS n_fraudes,
       ROUND(100.0 * SUM(isFraud) / COUNT(*), 4) AS taux_fraude_pct,
       ROUND(SUM(CASE WHEN isFraud = 1 THEN amount END), 2) AS montant_fraude,
       ROUND(AVG(CASE WHEN isFraud = 1 THEN amount END), 2) AS montant_moyen_fraude,
       ROUND(100.0 * SUM(isFraud) / SUM(SUM(isFraud)) OVER (), 2) AS part_des_fraudes_pct
FROM tx GROUP BY type ORDER BY taux_fraude_pct DESC
```

| type | n_transactions | n_fraudes | taux_fraude_pct | montant_fraude | montant_moyen_fraude | part_des_fraudes_pct |
|---|---:|---:|---:|---:|---:|---:|
| TRANSFER | 532 909 | 4 097 | 0,7688 | 6 067 213 184,01 | 1 480 891,67 | 49,88 |
| CASH_OUT | 2 237 500 | 4 116 | 0,1840 | 5 989 202 243,83 | 1 455 102,59 | 50,12 |
| PAYMENT | 2 151 495 | 0 | 0 | — | — | 0 |
| DEBIT | 41 432 | 0 | 0 | — | — | 0 |
| CASH_IN | 1 399 284 | 0 | 0 | — | — | 0 |

**Q2 — taux de fraude par type et tranche de montant** (groupes d'au moins 1 000 transactions, `HAVING COUNT(*) >= 1000`) :

```sql
SELECT type, CASE WHEN amount < 10000 THEN '1: <10k' WHEN amount < 100000 THEN '2: 10k-100k'
                  WHEN amount < 1000000 THEN '3: 100k-1M' ELSE '4: >=1M' END AS tranche,
       COUNT(*) AS n, SUM(isFraud) AS n_fraudes, ROUND(100.0 * SUM(isFraud) / COUNT(*), 4) AS taux_fraude_pct
FROM tx GROUP BY 1, 2 HAVING COUNT(*) >= 1000 ORDER BY type, tranche
```

| type | tranche | n | n_fraudes | taux_fraude_pct |
|---|---|---:|---:|---:|
| CASH_IN | 1: <10k | 47 608 | 0 | 0,0000 |
| CASH_IN | 2: 10k-100k | 449 798 | 0 | 0,0000 |
| CASH_IN | 3: 100k-1M | 901 759 | 0 | 0,0000 |
| CASH_OUT | 1: <10k | 72 757 | 147 | 0,2020 |
| CASH_OUT | 2: 10k-100k | 701 312 | 718 | 0,1024 |
| CASH_OUT | 3: 100k-1M | 1 461 783 | 1 906 | 0,1304 |
| CASH_OUT | 4: >=1M | 1 648 | 1 345 | 81,6141 |
| DEBIT | 1: <10k | 37 648 | 0 | 0,0000 |
| DEBIT | 2: 10k-100k | 3 631 | 0 | 0,0000 |
| PAYMENT | 1: <10k | 1 121 906 | 0 | 0,0000 |
| PAYMENT | 2: 10k-100k | 1 028 553 | 0 | 0,0000 |
| PAYMENT | 3: 100k-1M | 1 036 | 0 | 0,0000 |
| TRANSFER | 1: <10k | 6 084 | 131 | 2,1532 |
| TRANSFER | 2: 10k-100k | 55 959 | 711 | 1,2706 |
| TRANSFER | 3: 100k-1M | 342 007 | 1 894 | 0,5538 |
| TRANSFER | 4: >=1M | 128 859 | 1 361 | 1,0562 |

Pour CASH_OUT, le taux reste entre 0,10 % et 0,20 % jusqu'à 1 000 000 puis atteint 81,6 % au-delà : la quasi-totalité des CASH_OUT de plus d'un million sont frauduleux. Pour TRANSFER au contraire, le taux le plus élevé est dans la tranche < 10 000 (2,15 %) et il retombe à 1,06 % au-delà de 1 000 000, car les gros transferts normaux sont nombreux.

**Q3 — la règle système `isFlaggedFraud` face à l'étiquette** (précision = VP / signalées ; rappel = VP / fraudes) :

```sql
SELECT SUM(CASE WHEN isFlaggedFraud = 1 AND isFraud = 1 THEN 1 ELSE 0 END) AS VP,
       SUM(CASE WHEN isFlaggedFraud = 1 AND isFraud = 0 THEN 1 ELSE 0 END) AS FP,
       SUM(CASE WHEN isFlaggedFraud = 0 AND isFraud = 1 THEN 1 ELSE 0 END) AS FN,
       SUM(CASE WHEN isFlaggedFraud = 0 AND isFraud = 0 THEN 1 ELSE 0 END) AS VN,
       ROUND(100.0 * SUM(isFlaggedFraud * isFraud) / NULLIF(SUM(isFlaggedFraud), 0), 2) AS precision_pct,
       ROUND(100.0 * SUM(isFlaggedFraud * isFraud) / SUM(isFraud), 4) AS rappel_pct
FROM tx
```

| VP | FP | FN | VN | Précision | Rappel |
|---:|---:|---:|---:|---:|---:|
| 16 | 0 | 8 197 | 6 354 407 | 100 % | 0,1948 % |

La règle système ne se trompe jamais quand elle signale, mais elle ne signale que 16 fraudes sur 8 213.

**Comparaison SQL / DataFrame.** Q1 a été réécrite avec l'API DataFrame (`groupBy("type").agg(...)`). Les comptes par
type sont identiques (vérifié par `assert`) ; les deux passent par le même optimiseur Catalyst (la requête SQL ajoute une fenêtre et deux agrégats, leurs plans ne sont donc pas identiques). Temps mesurés (une exécution, données en cache) : SQL 1,36 s, DataFrame 1,01 s ; la requête SQL calcule en plus des montants et une fenêtre, l'écart n'est donc pas un avantage intrinsèque de l'API DataFrame.

![Capture 5 — Requête SQL Q1 et résultat (Task 5)](output/screenshots/nb_task5_sql_q1.png){width=15}

## 8. Task 6 — Visualisations

Toutes les agrégations sont faites par Spark ; seuls les résultats agrégés (quelques centaines de lignes) sont convertis
en pandas pour matplotlib.

![Figure 1 — Distribution de log10(montant), normales vs frauduleuses](output/figures/fig1_distribution_montants.png){width=15}

Les montants frauduleux sont décalés vers la droite (médiane environ 5,9 fois plus élevée) et s'arrêtent net à 10^7 (plafond
de 10 000 000). Les distributions se recouvrent largement entre 10^4 et 10^6 : le montant seul ne sépare pas les classes.

![Figure 2 — Volume, fraudes et proportion de fraudes par step](output/figures/fig2_fraude_par_step.png){width=16}

Le volume normal suit un cycle journalier marqué et chute fortement après le step ≈ 400, alors que le nombre de fraudes
par step reste du même ordre (environ 5 à 25) sur toute la période. La proportion de fraudes (taux mobile sur 24 steps =
Σ fraudes / Σ transactions) passe ainsi d'environ 0,05–0,1 % sur les steps actifs à 1–3 % après le step 430, et atteint
100 % sur les steps où seules des fraudes sont enregistrées.

![Figure 3 — Volume et taux de fraude par heure simulée](output/figures/fig3_fraude_par_heure.png){width=14}

![Figure 4 — Part de chaque type dans les transactions, le montant, les fraudes et le montant fraudé](output/figures/fig4_parts_par_type.png){width=14}

La figure 4 résume la différence entre volume et risque : PAYMENT représente 33,8 % des transactions mais 0 % des
fraudes, alors que TRANSFER pèse 8,4 % des transactions, 42,4 % du montant et 49,9 % des fraudes.

## 9. Task 7 — Window Functions

| Analyse | Fonction(s) utilisée(s) | Résultat principal |
|---|---|---|
| Classement par groupe | `row_number()` sur `partitionBy("type").orderBy(desc("amount"))` ; `dense_rank()` des jours par nombre de fraudes | Les 3 plus gros CASH_OUT sont des fraudes de 10 000 000 ; les 3 plus gros TRANSFER (jusqu'à 92,4 M) sont normaux |
| Variation entre périodes | `lag("n_fraud")` sur `orderBy("day")` | Les fraudes varient peu d'un jour à l'autre (ex. 271 → 309 → 310 → 262 sur les jours 1 à 4) alors que le volume passe de 574 255 à 1 070 transactions |
| Cumul ou moyenne mobile | `sum().over(rowsBetween(unboundedPreceding, 0))` ; taux mobile `rowsBetween(-23, 0)` | Au step 336 (2 semaines), 75,2 % des transactions mais seulement 45,9 % des fraudes sont passées ; au step 504 : 95,3 % des transactions contre 68,4 % des fraudes |
| Séquences par compte destinataire | `row_number`, `lag("step")`, `lag("amount")`, `lead("type")`, cumul et moyenne mobile sur 3 transactions, `partitionBy("nameDest").orderBy("step","amount")` | 62,5 % des fraudes sont la **première** réception du compte (13,5 % pour les normales) ; écart médian avec la réception précédente : 47 steps contre 15 ; montant 1,21 × la moyenne mobile contre 1,00 × |

**Définition des fenêtres.** Le classement utilise une fenêtre partitionnée par type et triée par montant décroissant.
Les variations et cumuls utilisent une fenêtre globale triée par jour ou par step (petite table agrégée : le passage par une
seule partition n'est pas coûteux). Les séquences utilisent une fenêtre partitionnée par compte destinataire client (`C…`),
triée par `step` puis `amount` pour un ordre déterministe en cas d'égalité ; les comptes marchands sont exclus (aucune fraude).
Côté émetteur, la fenêtre serait vide de sens : 99,85 % des émetteurs n'ont qu'une transaction.

**Fenêtre vs `groupBy`.** Un `groupBy` regroupe les lignes et ne renvoie qu'**une ligne par groupe** (le détail disparaît). Une fonction de fenêtre calcule une valeur **pour chaque ligne** à partir des lignes voisines de sa partition (`partitionBy`, `orderBy`, cadre `rowsBetween`) et **conserve toutes les lignes** : c'est ce qui permet de classer, de comparer à l'événement précédent ou de cumuler sans perdre le détail.

**Intérêt.** Ces analyses montrent que la fraude arrive sur des comptes « neufs » ou peu actifs et en rupture avec leur
historique de montants, et que son rythme est indépendant de l'activité normale.

![Capture 6 — Fenêtres par compte destinataire (Task 7)](output/screenshots/nb_task7_sequences.png){width=15}

## 10. Task 8 — Performance

**Opération mesurée :** agrégation par type (`count`, `sum(amount)`, `sum(isFraud)`) sur les 6 362 620 lignes suivie
d'un `collect()` ; d'autres opérations sont indiquées dans le tableau. Chaque configuration est exécutée 3 fois (temps mur) ; l'écart-type est calculé sur ces 3 exécutions (écart-type d'échantillon).

**Environnement :** AMD Ryzen 3 4300GE (4 cœurs / 8 threads logiques), 15,4 Go de RAM, Windows 11 Pro, disque local D:, Java 17.0.21.1, Python 3.12.16, Spark 3.5.10 (PySpark, mode local), `spark.driver.memory = 6g`,
`spark.sql.shuffle.partitions = 16`, Adaptive Query Execution activé (défaut).

**Tailles :** CSV 470,7 Mo ; Parquet snappy 265,0 Mo (−44 %) ; Parquet partitionné par `type` 292,6 Mo.

| Configuration | Run 1 (s) | Run 2 (s) | Run 3 (s) | Moyenne (s) | Écart-type (s) |
|---|---:|---:|---:|---:|---:|
| local[1], CSV brut | 11,49 | 7,08 | 7,24 | 8,60 | 2,50 |
| local[*], CSV brut | 2,37 | 2,12 | 2,17 | 2,22 | 0,13 |
| local[*], Parquet | 5,68 | 0,55 | 0,49 | 2,24 | 2,98 |
| Parquet non partitionné, filtre type=TRANSFER | 0,42 | 0,25 | 0,29 | 0,32 | 0,09 |
| Parquet partitionné par type, filtre type=TRANSFER | 3,93 | 0,22 | 0,25 | 1,47 | 2,13 |
| Sans cache (3 requêtes) | 30,27 | 33,98 | 45,49 | 36,58 | 7,93 |
| Avec cache (3 requêtes, après matérialisation) | 2,52 | 1,27 | 1,22 | 1,67 | 0,74 |
| Partitionnement A : 8 partitions (nameDest) | 1,07 | 0,88 | 0,79 | 0,91 | 0,14 |
| Partitionnement B : 64 partitions (nameDest) | 0,90 | 1,06 | 0,90 | 0,95 | 0,10 |
| Jointure broadcast hash | 0,77 | 0,50 | 0,48 | 0,58 | 0,16 |
| Jointure sort-merge (hint merge) | 2,86 | 2,71 | 2,62 | 2,73 | 0,12 |

**Lecture des résultats.**

- **Nombre de cœurs (CSV) :** `local[1]` → `local[*]` : 8,60 s → 2,22 s, soit ×3,9 avec 8 threads logiques (4 cœurs physiques) : le parsing CSV se parallélise bien par blocs du fichier.
- **CSV → Parquet :** après la première exécution, Parquet répond en 0,49–0,55 s contre 2,1–2,4 s pour le CSV (×4) : format colonnaire, seules 3 colonnes sont lues et décompressées, pas de parsing texte. La première lecture (5,7 s) inclut l'ouverture du fichier dans une nouvelle session (métadonnées, cache disque froid, réchauffement de la JVM) : elle gonfle la moyenne (2,24 s), d'où l'intérêt de regarder aussi les runs 2 et 3.
- **Partition pruning :** avec un filtre `type = TRANSFER`, le Parquet partitionné ne lit qu'un dossier sur cinq (plan : `PartitionFilters`), 0,22–0,25 s contre 0,25–0,29 s ; le gain reste faible car le Parquet simple bénéficie déjà de la lecture par colonnes et des statistiques de row groups. Même effet de première exécution (3,9 s).
- **Cache :** 36,58 s sans cache contre 1,67 s avec cache (×22) pour trois requêtes. Sans cache, chaque requête relit le Parquet et recalcule tout le nettoyage, dont `dropDuplicates()` sur toutes les colonnes (shuffle complet de 6,3 M lignes).
- **Partitionnement 8 vs 64 :** 0,91 s contre 0,95 s, différence non significative : 8 partitions suffisent pour 8 threads, 64 ajoutent de petites tâches, et l'AQE fusionne de toute façon les partitions de shuffle trop petites.
- **Broadcast vs sort-merge :** 0,58 s contre 2,73 s (×4,7) : le sort-merge trie et redistribue les 6,3 M lignes (`Exchange` + `Sort` dans le plan) alors que le broadcast envoie la table de 5 lignes à chaque tâche.

![Capture 7 — Mesures de performance dans le notebook (Task 8)](output/screenshots/nb_task8_performances.png){width=15}

**Plans physiques.** Sorties de `explain("formatted")`, enregistrées dans `output/explain_<plan>.txt`. Lecture du Parquet partitionné avec
filtre : Spark ne lit que la partition `type=TRANSFER` (partition pruning) et ne lit aucune colonne (`ReadSchema: struct<>`) :

```text
(1) Scan parquet
Output [1]: [type#...]
Batched: true
Location: InMemoryFileIndex [file:/D:/.../paysim_by_type/type=CASH_IN/...parquet, ... 4 entries]
PartitionFilters: [isnotnull(type#...), (type#... = TRANSFER)]
ReadSchema: struct<>
```

Jointure avec le référentiel des types — broadcast vs sort-merge :

```text
+- BroadcastHashJoin Inner BuildRight (18)        |   +- SortMergeJoin Inner (21)
   :- Filter (15)                                 |      :- Sort (17)
   :  +- InMemoryTableScan (1)                    |      :  +- Exchange (16)   <- shuffle des 6,3 M lignes
                                                  |      :     +- Filter (15)
```

**Captures Spark UI** (prises pendant l'exécution du notebook, session `local[*]`) :

![Capture 8 — Spark UI : liste des jobs](output/screenshots/spark_ui_jobs.png){width=15}

![Capture 9 — Spark UI : onglet SQL / DataFrame](output/screenshots/spark_ui_sql.png){width=15}

![Capture 10 — Spark UI : Storage (DataFrame en cache)](output/screenshots/spark_ui_storage.png){width=15}

![Capture 11 — Spark UI : liste des stages](output/screenshots/spark_ui_stages.png){width=15}

**Effet du déséquilibre des classes sur les statistiques :**

| Indicateur | Valeur |
|---|---|
| taux de fraude global (%) | 0,1291 |
| accuracy d'un modèle qui prédit toujours 'normal' (%) | 99,87 |
| rappel de ce modèle (%) | 0,0000 |
| ratio normales / fraudes | 773,70 |
| échantillon aléatoire 1 % (seed 1) : fraudes / lignes | 73 / 63374 |
| échantillon aléatoire 1 % (seed 2) : fraudes / lignes | 83 / 63468 |
| échantillon aléatoire 1 % (seed 3) : fraudes / lignes | 92 / 63371 |
| échantillon stratifié (1 % normales, 100 % fraudes) : fraudes / lignes | 8213 / 71514 |
| montant moyen global vs fraudes | 179,862 vs 1,467,967 |

Un modèle qui répond toujours « normal » obtient **99,87 % d'accuracy** avec un rappel nul. Un échantillon aléatoire de 1 %
ne contient qu'environ 70 à 90 fraudes, et ce nombre varie d'un tirage à l'autre : toute statistique sur les fraudes
calculée sur un petit échantillon aléatoire est instable. L'échantillonnage stratifié (`sampleBy`) conserve toutes les fraudes.
Enfin, la moyenne globale des montants (179 862) est dominée par les transactions normales et masque complètement la moyenne
des fraudes (1 467 967).

**Conclusion de performance :** sur ce volume (≈ 470 Mo), les leviers les plus efficaces sont le **cache** d'un DataFrame réutilisé (×22), le passage
au **Parquet** (×4 en lecture, −44 % d'espace), le **parallélisme local** (×3,9) et le **broadcast** des petites tables
(×4,7). Le partitionnement physique par `type` et le nombre de partitions n'ont qu'un effet marginal à cette échelle ;
ils deviendraient utiles sur un volume beaucoup plus grand ou sur un cluster. Validité : une seule machine, 3 exécutions
par configuration, temps sensibles au cache disque de Windows et au réchauffement de la JVM (premières exécutions plus
lentes) ; les écarts inférieurs à ~0,1 s ne doivent pas être interprétés.

## 11. Task 9 — Analyse spécialisée : Fraud Behaviour Analysis

**Méthode.** (1) Profil comparé fraudes / normales pour TRANSFER et CASH_OUT ; (2) combinaisons type × tranche de montant ×
solde émetteur vidé × solde destinataire 0/0, avec taux de fraude, **lift** (taux du groupe / taux global 0,129 %) et
**couverture** (fraudes du groupe / 8 213), groupes d'au moins 500 lignes ; (3) séquences TRANSFER → CASH_OUT ; (4) règles
d'alerte évaluées par matrice de confusion sur toute la période puis sur deux sous-périodes (steps 1–400 et 401–743) ;
(5) extension MLlib.

**Profil fraudes vs normales :**

| Type | Étiquette | n | Montant moyen | % émetteur vidé | % montant = solde émetteur | % dest. solde 0/0 | % erreur solde émetteur | % erreur solde dest. |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| CASH_OUT | normale | 2 233 384 | 173 917 | 42,8 | 0,00 | 0,1 | 89,2 | 22,7 |
| CASH_OUT | fraude | 4 116 | 1 455 103 | 99,1 | 99,0 | 0,2 | 0,6 | 13,2 |
| TRANSFER | normale | 528 812 | 906 229 | 42,5 | 0,00 | 0,0 | 96,3 | 22,1 |
| TRANSFER | fraude | 4 097 | 1 480 892 | 96,0 | 96,2 | 99,3 | 0,5 | 99,95 |

**Combinaisons les plus associées à la fraude** (lift ≥ 15, n ≥ 500) :

| Type | Tranche | Émetteur vidé | Dest. 0/0 | n | Fraudes | Taux | Lift | Couverture |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| TRANSFER | ≥ 1 M | oui | oui | 1 206 | 1 198 | 99,3 % | 770 | 14,6 % |
| CASH_OUT | ≥ 1 M | oui | non | 1 366 | 1 345 | 98,5 % | 763 | 16,4 % |
| TRANSFER | 100 k – 1 M | oui | oui | 1 933 | 1 877 | 97,1 % | 752 | 22,9 % |
| TRANSFER | 10 k – 100 k | oui | oui | 730 | 707 | 96,8 % | 750 | 8,6 % |
| CASH_OUT | < 10 k | oui | non | 6 687 | 131 | 2,0 % | 15 | 1,6 % |

À l'inverse, le grand groupe CASH_OUT 100 k – 1 M avec émetteur vidé (721 115 lignes) contient 1 889 fraudes (23 % des
fraudes) mais avec un taux de 0,26 % seulement (lift 2) : vider son compte n'est pas suspect en soi.

**Séquences.**

| Analyse | Valeur |
|---|---:|
| TRANSFER frauduleux | 4 097 |
| dont destinataire réapparaissant comme émetteur d'un CASH_OUT ultérieur | 1 |
| CASH_OUT frauduleux ayant un TRANSFER frauduleux de même step et même montant | 4 075 |
| CASH_OUT frauduleux au total | 4 116 |

Le lien entre TRANSFER et CASH_OUT frauduleux ne passe **pas** par l'identifiant du compte (le destinataire du transfert ne
réapparaît presque jamais comme émetteur du retrait), mais par le **même step et le même montant** : c'est la
signature du scénario simulé (prise de contrôle d'un compte, transfert puis retrait immédiat du même montant).

**Règles d'alerte exploratoires (toute la période, 6 362 620 lignes) :**

| Règle | VP | FP | FN | Précision | Rappel | F1 | Taux de FP | Accuracy |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| R0 système : isFlaggedFraud = 1 | 16 | 0 | 8 197 | 100 % | 0,19 % | 0,004 | 0 % | 99,871 % |
| R1 : type ∈ {TRANSFER, CASH_OUT} | 8 213 | 2 762 196 | 0 | 0,30 % | 100 % | 0,006 | 43,47 % | 56,59 % |
| R2 : R1 ET émetteur vidé | 8 012 | 1 180 062 | 201 | 0,67 % | 97,55 % | 0,013 | 18,57 % | 81,45 % |
| R3 : R1 ET montant = solde émetteur | 8 018 | 1 | 195 | 99,99 % | 97,63 % | 0,988 | 0,00002 % | 99,997 % |
| R4 : TRANSFER ET dest. solde 0/0 | 4 068 | 106 | 4 145 | 97,46 % | 49,53 % | 0,657 | 0,0017 % | 99,933 % |
| **R5 : R3 OU R4** | **8 166** | **107** | **47** | **98,71 %** | **99,43 %** | **0,991** | 0,0017 % | 99,998 % |
| R6 : R2 ET montant > 100 000 | 6 327 | 929 493 | 1 886 | 0,68 % | 77,04 % | 0,013 | 14,63 % | 85,36 % |

**Stabilité temporelle (règles fixées a priori, évaluées par sous-période) :** R5 obtient F1 = 0,984 sur les steps 1–400
(VP 4 442, FP 107, FN 35) et F1 = 0,998 sur les steps 401–743 (VP 3 724, FP 0, FN 12) ; R3 : F1 = 0,990 puis 0,986.

![Capture 12 — Évaluation des règles d'alerte (Task 9)](output/screenshots/nb_task9_regles.png){width=15}

**Extension MLlib — arbre de décision** (profondeur 6), sur TRANSFER et CASH_OUT seulement, séparation **temporelle** sans
fuite : apprentissage sur les steps ≤ 400, test sur les steps > 400.

| Lignes apprentissage | Lignes test | VP | FP | FN | VN | Précision | Rappel | F1 | PR-AUC | Accuracy |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 529 536 | 240 873 | 3 722 | 6 | 14 | 237 131 | 99,84 % | 99,63 % | 0,997 | 0,9999 | 99,99 % |

Variables les plus importantes : `newbalanceOrig` (0,33), `errorBalanceOrig` (0,27), type (0,16), `oldbalanceOrg` (0,13),
`amount` (0,06). Ce score quasi parfait confirme que les fraudes PaySim sont trivialement séparables par les soldes ;
il ne présage en rien des performances sur des données réelles.

**Réponses aux questions métier**

- **Quel type d'opération présente le taux le plus élevé de transactions frauduleuses ?** TRANSFER : 0,769 %
  (4 097 / 532 909), quatre fois plus que CASH_OUT (0,184 %) ; les trois autres types ont un taux nul.
- **Le type ayant le plus de fraudes est-il aussi celui qui représente le montant total le plus élevé ?** Non. En nombre,
  CASH_OUT a (de très peu) le plus de fraudes : 4 116 contre 4 097. Le montant total le plus élevé est celui de TRANSFER
  (485,3 milliards, 42,4 % du total), qui porte aussi le plus gros montant fraudé (6,07 contre 5,99 milliards).
- **Quelles incohérences de soldes sont observées ?** 79,8 % des lignes ne respectent pas `old − amount = new` côté
  émetteur et 65,8 % côté destinataire ; 64,1 % ont un montant supérieur au solde émetteur ; 32,8 % ont un émetteur à 0 avant
  et après malgré un montant positif (dont 19 des 20 plus gros transferts, jusqu'à 92 M) ; tous les comptes marchands ont un
  solde 0/0 ; CASH_IN suit une convention de signe inverse ; 16 fraudes ont un montant nul. Paradoxalement, les fraudes sont
  *plus* cohérentes côté émetteur (99,4 %) que les transactions normales.
- **Comment le déséquilibre des classes peut-il tromper une analyse fondée sur l'accuracy ?** Avec 0,129 % de fraudes,
  prédire « normal » partout donne 99,87 % d'accuracy et 0 fraude détectée ; la règle système a 99,87 % d'accuracy pour
  0,19 % de rappel. Il faut lire précision, rappel, F1, PR-AUC et la matrice de confusion (VP/FP/FN).
- **Quelles limites impose le caractère synthétique du dataset ?** Les fraudes suivent un scénario programmé (vider le
  compte, transférer puis retirer le même montant, plafond de 10 M, rythme constant) : les règles et le modèle « apprennent le
  simulateur ». Les soldes incohérents, l'absence de dates réelles, de géographie, d'appareil ou de profil client, et
  l'étiquette parfaite (pas de fraude non découverte) empêchent toute généralisation à la fraude réelle.

## 12. Limites et menaces à la validité

- **Qualité et couverture des données :** données entièrement simulées (calibrées, selon la description du dataset, sur des journaux d'un service de mobile money réel) ;
  31 jours seulement ; pas de dates ni de fuseau horaire, donc « nuit » et « jour » sont des heures simulées.
- **Valeurs manquantes et biais possibles :** aucune valeur manquante formelle, mais des soldes à 0 jouent le rôle de
  valeurs manquantes (comptes marchands, émetteurs à 0/0) ; nous les avons gardés, ce qui influence les indicateurs de solde.
  L'étiquette `isFraud` est supposée exacte.
- **Choix des périodes et des seuils :** tranches de montant (10 k, 100 k, 1 M), seuil de 200 000, coupure au step 400,
  minimum de 1 000 (Task 3/5) ou 500 (Task 9) observations : choisis par nous, d'autres choix changent les chiffres.
  Les règles ont été construites en regardant toute la période : l'évaluation par sous-période limite mais n'élimine pas ce biais.
- **Limites des indicateurs :** un taux élevé sur une période peu active vient d'un petit dénominateur, pas d'une hausse de
  la fraude ; le lift est instable pour les petits groupes ; l'accuracy est trompeuse (Task 8).
- **Limites de l'environnement d'exécution :** mode local sur un seul PC (4 cœurs, 15,4 Go) ; 3 exécutions par
  configuration, sensibles au cache disque de Windows et au réchauffement de la JVM ; sans `winutils.exe`/`hadoop.dll`,
  Spark ne pouvait ni écrire de fichiers ni lister un dossier : le Parquet a été écrit avec pyarrow et lu par Spark via la
  liste explicite des fichiers ; `JAVA_HOME` système invalide, corrigé dans le notebook.
- **Ce que les données ne permettent pas de conclure :** aucune causalité ; aucune règle universelle de fraude réelle ;
  aucune conclusion sur des personnes (identifiants fictifs) ; aucune estimation de coût réel des faux positifs.

<div class="pagebreak"></div>

## 13. Contributions individuelles

<!--widths:5.2,1.6,10.2-->
| Membre | Tâches | Contribution précise |
|---|---|---|
| A — Meziane Akram | 1–3 | Chargement avec schéma explicite, contrôles de qualité et de cohérence des soldes, filtres et cas extrêmes, agrégations par type, jour, heure et semaine |
| B — Amara Sami Anis | 4–5 | Agrégats par compte émetteur et destinataire, jointures contrôlées (entrée/sortie/non-appariées), trois requêtes Spark SQL et comparaison avec l'API DataFrame |
| C — Rezouali Raouf | 6–7 | Figures 1 à 4, analyse temporelle par step et heure, fonctions de fenêtre (classement, lag, cumuls, taux mobile, séquences par destinataire) |
| D — Hamani Mohammed Dhiaeddine | 8 | Conversion Parquet, mesures local[1]/local[*], CSV/Parquet, partitionnement, cache, stratégies de jointure, plans `explain`, captures Spark UI, effet du déséquilibre |
| E — Adjal Ziad | 9 | Profil des fraudes, combinaisons et lift, séquences TRANSFER → CASH_OUT, règles d'alerte avec VP/FP/FN, stabilité temporelle, extension MLlib |

## 14. Conclusion générale

Les transactions étiquetées frauduleuses de PaySim se distinguent par **leur type, leur montant et surtout leurs soldes** :
elles n'existent que dans TRANSFER et CASH_OUT, vident exactement le compte émetteur, ont un montant médian 5,9 fois plus
élevé que les transactions normales (plafonné à 10 M) et, pour les transferts, arrivent sur des comptes dont le solde reste à zéro.

Les trois résultats les plus importants :

1. **TRANSFER a le taux de fraude le plus élevé (0,769 %)**, mais CASH_OUT compte autant de fraudes ; les autres types n'en ont aucune.
2. **La signature « montant = solde émetteur » couvre 97,6 % des fraudes** ; combinée à « TRANSFER vers destinataire à solde
   0/0 », elle donne une règle avec 98,7 % de précision et 99,4 % de rappel, contre 0,19 % de rappel pour la règle système.
3. **La fraude est constante dans le temps alors que l'activité normale varie** : les pics de proportion de fraudes (nuit,
   steps > 400) sont des effets de dénominateur, et une analyse fondée sur l'accuracy (99,87 % sans rien détecter) est trompeuse.

**Piste d'amélioration :** valider ces règles et le modèle sur un jeu de données réel ou un second simulateur (par exemple
une autre graine PaySim ou AMLSim), en ajoutant des variables comportementales réalistes (historique client, appareil,
géographie) et une évaluation coût/bénéfice des faux positifs ; sur le plan technique, exécuter le pipeline sur un cluster
(ou au moins avec les binaires Hadoop Windows) pour tester le passage à l'échelle et l'écriture Parquet native par Spark.
