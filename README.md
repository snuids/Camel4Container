# Camel4Container

Un conteneur qui exécute Apache Camel 4 : le jar embarque le chargeur et les dépendances, et il lit
un **`camel-context.xml` fourni de l'extérieur** (monté par le compose). Les routes ne sont donc pas
dans l'image : c'est le fichier monté qui décrit le travail du worker.

```sh
docker run --rm -v /data/nyx/camels/camelworker1/camel-context.xml:/app/camel-context.xml \
  snuids/camel4:v1.4
```

## Version

**Une seule version, partout : `v1.4`.**

| où | comment |
|---|---|
| tag de l'image | `snuids/camel4:v1.4`, pris dans la **première ligne** du message de commit |
| label OCI | `org.opencontainers.image.version`, posé à la construction |
| variable d'environnement | `CAMEL_WORKER_VERSION`, même valeur, surchargeable par le compose |
| lifesign | la route `ModuleInfo` publie `CAMEL_WORKER_VERSION` dans `NYX_MODULE_INFO` |

La règle existe à cause d'un vieux défaut : la version du lifesign était écrite **en dur** dans le
fichier de routes (`"version": "v1.0.1"`), donc elle ne bougeait pas quand l'image changeait — le
module annonçait v1.0.1 aussi bien en v0.15 qu'en v0.19. Si tu changes la version, change-la à la
construction (le tag) et laisse le compose suivre :

```yaml
  camelworker1:
    image: snuids/camel4:v1.4
    environment:
      - workflow=CamelWorker1
      - CAMEL_WORKER_VERSION=v1.4   # même valeur que le tag
```

## Dépendances

| quoi | version | pourquoi |
|---|---|---|
| Apache Camel | `4.22.3` (LTS) | support jusqu'en août 2027, Java 17/21/25 |
| Jackson | `2.22.4` | celle qu'embarque Camel 4.22.3 (`jackson-bom` importé) |
| Log4j 2 | `2.25.4` | version de `camel-parent` 4.22.3, pour ne pas mélanger `api` et `impl` |

Le `camel-bom` ne gère que les artefacts Camel : Jackson et Log4j sont déclarés séparément, avec la
version que la LTS embarque.

## Construire

```sh
docker build --build-arg VERSION=v1.4 --build-arg REVISION=$(git rev-parse --short HEAD) \
  -t snuids/camel4:v1.4 .
```

La CI (`.github/workflows/build-container.yml`) fait exactement cela : elle prend le premier mot de
la première ligne du message de commit, refuse de construire si ce n'est pas une version, construit
avec les deux arguments et pousse l'image.

Le jar est toujours `target/app.jar` (nom fixe, `<finalName>app</finalName>`) : le `Dockerfile` ne
dépend pas du numéro de version.

## Ce que fait le chargeur

`com.config.CamelContextLoader` démarre le contexte Spring/Camel, puis boucle toutes les 5 secondes :
il publie l'état des routes sur `jms:topic:ROUTE_STATUS` (avec les en-têtes `workflow` et `serverId`).
La publication demande un bean `ActiveMQComponent` dans le `camel-context.xml` monté ; sans ce bean
le contexte démarre quand même et le statut n'est simplement pas publié.

Si le `camel-context.xml` monté est modifié (ou remplacé — beaucoup d'éditeurs écrivent puis
renomment, d'où la surveillance de `ENTRY_MODIFY`, `ENTRY_CREATE` et `ENTRY_DELETE`), il ferme le
contexte pour arrêter les routes proprement et sort en `1`, pour que le conteneur redémarre avec les
nouvelles routes. Un arrêt du conteneur (`docker stop`) passe par un shutdown hook qui ferme le
contexte ; un démarrage raté sort aussi en `1` pour qu'un `restart: on-failure` le relance.
