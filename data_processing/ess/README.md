# Documentation

## data_processing_ess_consolidation

| Information | Valeur |
| -------- | -------- |
| Fichier source     | `dag.py`     |
| Description | Ce traitement concatène en un seul CSV les fichiers Excel régionaux de la liste des entreprises de l'ESS publiés par ESS France |
| Fréquence de mise à jour | Vérification hebdomadaire le dimanche, publication uniquement en cas de nouvelles données |
| Données sources | [Liste des entreprises de l'ESS sur le site d'ESS France](https://www.ess-france.org/fr/la-liste-des-entreprises-de-less) |
| Données de sorties | CSV sur data.gouv.fr (IDs dans `config.json`) |
| Notification | bot-datagouv-dataeng via `meta_dag` |

## Sources et publication

ESS France publie la liste sous forme de plusieurs classeurs Excel regroupés par régions.
Le traitement récupère tous les liens `.xlsx` de la page source puis construit un fichier agrégé.
Le CSV est uploadé sur la ressource existante du jeu de données dédié.
Le nom du fichier et le titre de la ressource mentionnent l'année et le mois présents dans le chemin des fichiers sources, e.g. : `/system/files/2026-06/Liste1CvlNorHdfPdl_0.xlsx` donne `entreprises_ess_2026-06.csv`.
Le DAG s'arrête sans rien publier si cette période n'est pas plus récente que celle du titre de la ressource publiée afin de ne pas modifier la date de mise à jour du jeu de données sans nouvelles données.
Le paramètre `force_rebuild`, à cocher au lancement manuel du DAG, ignore ce contrôle pour reconstruire et republier le fichier.

## Transformations

Les lignes des classeurs sont concaténées sans dédoublonnage, avec la logique suivante :

- seule la première feuille de chaque classeur est lue (son nom varie selon les fichiers : `Sheet1`, `Liste`)
- les colonnes doivent être les mêmes dans tous les classeurs, dans n'importe quel ordre, sans colonne en trop, manquante ou en double, sinon le traitement échoue
- les colonnes reprennent les noms et l'ordre du [CSV publié auparavant par ESS France](https://www.data.gouv.fr/datasets/liste-des-entreprises-de-less).
- toutes les valeurs sont lues comme du texte et reprises telles quelles, sans aucun nettoyage
