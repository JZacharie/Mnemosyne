# POC — « The Bitter Lesson for Agent Memory » vs pipeline Mnemosyne (issue #73)

Source : <https://hatchery.build/blog/the-bitter-lesson-for-agent-memory> (2 déc. 2026).

## Thèses clés de l'article
1. Un agent qui interroge lui-même son journal d'événements (SQL + recherche) égale ou bat les systèmes mémoire spécialisés (Mem0, Supermemory, Mastra) et progresse avec l'intelligence du modèle.
2. La compression à l'écriture (faits extraits, graphes, résumés) perd de l'information utile : il vaut mieux **différer la compression au moment de la requête**.
3. La « consolidation » (dreaming) n'apporte pas de gain sur les modèles forts par rapport aux logs bruts.
4. Design proposé : journal d'événements immuable + hiérarchie de vues dérivées.

## Comparaison avec l'architecture Mnemosyne actuelle
| Aspect | Article | Mnemosyne (Qdrant + Wiki Git) | Écart / piste |
|---|---|---|---|
| Source de vérité | Journal immuable | Wiki Git (immuable via historique) + chunks Qdrant | Aligné : Git = journal ; Qdrant = vue dérivée |
| Encodage | Minimal, brut | Chunking + embeddings à l'indexation | Garder les documents sources complets récupérables (`source_first_rag.py` va déjà dans ce sens) |
| Retrieval | Recherche agentique itérative | Un seul appel `/api/search` top-k | **Piste 1** : permettre au client agent d'itérer (reformulation, `limit` croissant) |
| Consolidation | Inutile sur modèles forts | `memory.md` compactés à la main + decisions | **Piste 2** : conserver `archive.md` brut, ne pas sur-résumer |
| Décisions/gouvernance | Hors-sujet | `/api/v1/decisions` structuré | À conserver (valeur d'audit, pas de la mémoire de rappel) |

## Mini-benchmark
`scripts/memory_benchmark.py` (10 requêtes représentatives des agents Section 9) mesure par requête : recall@k (sous-chaînes attendues), latence, tokens estimés (~4 car./token).

```
MNEMOSYNE_URL=http://<svc> python3 scripts/memory_benchmark.py --k 5
python3 -m unittest discover -s tests_py -v   # tests hors-ligne
```
Le protocole comparatif : exécuter avec `--k 5` (baseline single-shot) puis `--k 20` (proxy d'un rappel plus large exploité par l'agent) et comparer recall/tokens.

## Recommandations
1. **Ne pas ajouter de couche de consolidation/extraction LLM** à l'indexation ; privilégier chunks fidèles + liens vers la source.
2. **Scoring/chunking** : exposer le score et la provenance (fichier, commit) pour permettre à l'agent de ré-interroger ; tester des chunks plus grands avec chevauchement.
3. **Recherche agentique** : documenter côté agents (`AGENTS.md`) une boucle « search → affiner → search » (2–3 itérations) avant de conclure.
4. Mesurer en production les chiffres du benchmark avant tout changement du pipeline (non exécuté en QA : aucun changement de code serveur, donc pas de déploiement `amaraki-qa`).

## Limites
Benchmark non exécuté contre l'instance réelle dans ce run (outil + protocole livrés). Les conclusions chiffrées restent à produire.
