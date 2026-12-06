# Gel du dépôt et livraison v1.0.0 (BG-66)

- **Ticket Jira** : BG-66
- **Quand** : après la fusion de la dernière pull request et un `pytest` vert en CI. Le tag est créé **par un membre de l'équipe, après accord des trois**, jamais automatiquement.

## 1. Avant de geler

| Vérification | Comment | Fait |
|---|---|---|
| Toutes les PR prévues sont fusionnées, aucune ne reste ouverte | onglet Pull requests de GitHub | ☐ |
| La CI est verte sur `main` | onglet Actions : dernier run de `main` | ☐ |
| Les tests passent en local | `python -m pytest -q` | ☐ |
| Aucune donnée ni secret dans Git | `git ls-files data/` ne renvoie rien ; chercher `PSEUDO_SEL=` suivi d'une valeur | ☐ |
| Le cluster redémarre depuis zéro et la chaîne tourne | `docker compose down -v`, puis `up -d`, `smoke_test.sh`, bronze, silver, gold | ☐ |
| Un tiers a relancé la plateforme en moins de 10 minutes avec `docs/demarrage.md` | chronométrer, noter le nom et le temps | ☐ |
| Les « à mesurer » du rapport technique sont remplacés par des mesures (ou retirés) | `docs/rapport-technique.md`, `docs/gold-explain.md` | ☐ |
| Les statuts Jira sont à jour (Terminé pour ce qui est fusionné) | tableau Kanban | ☐ |
| Chaque membre a des commits à son nom (historique lisible) | `git shortlog -sne` | ☐ |

## 2. Créer le tag

À faire depuis un clone propre, sur `main` à jour :

```powershell
git switch main
git pull
git tag -a v1.0.0 -m "Livraison finale du projet Big Data GlobalTech"
git push origin v1.0.0
```

Puis, sur GitHub, créer une « Release » à partir du tag `v1.0.0` et y joindre le rapport technique en PDF.

## 3. Après le tag

Plus aucun commit sur `main`. Une correction découverte ensuite passe par une branche et une PR, mentionnée à l'enseignant, et donne un tag `v1.0.1`.
