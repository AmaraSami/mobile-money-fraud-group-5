# Guide GitHub pour chaque membre — Groupe 05

Dépôt : `https://github.com/AmaraSami/mobile-money-fraud-group-5` (privé). Le chef de projet (Amara Sami Anis) vous
ajoute comme collaborateur : acceptez l'invitation reçue par e-mail ou sur https://github.com/notifications.

Chaque membre écrit **sa propre note** dans `docs/` avec **ses propres mots**, sur **sa propre branche**, avec **son
propre compte GitHub**. Personne ne fait de commit à la place d'un autre.

| Membre | Branche | Fichier à remplir |
|---|---|---|
| Meziane Akram | `task1-3-meziane` | `docs/task1-3_Meziane.md` |
| Amara Sami Anis | `task4-5-amara` | `docs/task4-5_Amara.md` |
| Rezouali Raouf | `task6-7-rezouali` | `docs/task6-7_Rezouali.md` |
| Hamani Mohammed Dhiaeddine | `task8-hamani` | `docs/task8_Hamani.md` |
| Adjal Ziad | `task9-adjal` | `docs/task9_Adjal.md` |

## Étapes (exemple pour Meziane ; remplacez la branche et le fichier par les vôtres)

1. **Configurer Git une seule fois** avec votre nom et l'e-mail de votre compte GitHub :
   ```
   git config --global user.name "Meziane Akram"
   git config --global user.email "votre-email@exemple.com"
   ```
2. **Cloner le dépôt** :
   ```
   git clone https://github.com/AmaraSami/mobile-money-fraud-group-5.git
   cd mobile-money-fraud-group-5
   ```
3. **Créer votre branche** :
   ```
   git checkout -b task1-3-meziane
   ```
4. **Écrire votre note** dans `docs/task1-3_Meziane.md` sous les quatre titres déjà présents : ce que fait votre
   tâche, le code principal et son fonctionnement, les résultats et leur interprétation, les limites.
5. **Commiter** :
   ```
   git add docs/task1-3_Meziane.md
   git commit -m "Note Task 1-3 (Meziane)"
   ```
6. **Pousser la branche** :
   ```
   git push -u origin task1-3-meziane
   ```
7. **Ouvrir une Pull Request** : sur la page du dépôt, cliquez sur « Compare & pull request », base `main`,
   titre « Note Task 1-3 — Meziane », puis « Create pull request ».
8. **Revue par un autre membre** : dans la PR, à droite, « Reviewers » → choisissez un autre membre
   (jamais vous-même). Le relecteur ouvre l'onglet « Files changed », laisse ses commentaires puis
   « Review changes » → « Approve ».
9. **Fusion** : après l'approbation, **le relecteur** (pas l'auteur) clique sur « Merge pull request ».
10. **Mettre à jour votre copie** ensuite :
    ```
    git checkout main
    git pull
    ```

Ordre de relecture proposé : Meziane → relu par Rezouali ; Amara → relu par Meziane ; Rezouali → relu par Hamani ;
Hamani → relu par Adjal ; Adjal → relu par Amara.

Ne jamais ajouter le dossier `data/` ni des fichiers Parquet : ils sont ignorés par `.gitignore`.
