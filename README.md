# Camel4Container

Un conteneur qui exécute Apache Camel 4 : le jar embarque le chargeur et les dépendances, et il lit
un **`camel-context.xml` fourni de l'extérieur** (monté par le compose). Les routes ne sont donc pas
dans l'image : c'est le fichier monté qui décrit le travail du worker.

```sh
docker run --rm -v /data/nyx/camels/camelworker1/camel-context.xml:/app/camel-context.xml \
  snuids/camel4:v1.13
```

## Version

**Une seule version, partout : `v1.13`, portée par l'artefact — aucune variable d'environnement.**

| où | comment |
|---|---|
| `pom.xml` | `<version>1.12</version>` : la source de vérité de la version du worker |
| manifest du jar | `Implementation-Version`, écrit au build par `maven-jar-plugin` depuis le pom |
| propriété système | le chargeur pose `nyx.worker.version=v1.13` au démarrage, avant de charger les routes |
| lifesign | la route `ModuleInfo` publie `${properties:nyx.worker.version}` dans `NYX_MODULE_INFO` |
| tag de l'image | `snuids/camel4:v1.13`, pris dans la **première ligne** du message de commit |
| label OCI | `org.opencontainers.image.version`, posé à la construction |

La version du lifesign était écrite **en dur** dans le fichier de routes (`"version": "v1.0.1"`),
puis passée par une variable d'environnement `CAMEL_WORKER_VERSION` que le compose surchargeait :
elle restait à v1.6 quand l'image passait en v1.11. Une version ne peut pas être une variable
d'environnement : elle est figée dans le jar quand il est construit, et le chargeur la publie.

La CI refuse de construire si le `<version>` du `pom.xml` diffère du tag (premier mot du message de
commit) : les deux doivent être bumpés ensemble. Les fichiers de routes lisent la valeur avec
`${properties:nyx.worker.version}`, le compose n'a plus rien à déclarer :

```yaml
  camelworker1:
    image: snuids/camel4:v1.13
    environment:
      - workflow=CamelWorker1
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
docker build --build-arg VERSION=v1.13 --build-arg REVISION=$(git rev-parse --short HEAD) \
  -t snuids/camel4:v1.13 .
```

La CI (`.github/workflows/build-container.yml`) fait exactement cela : elle prend le premier mot de
la première ligne du message de commit, refuse de construire si ce n'est pas une version, construit
avec les deux arguments et pousse l'image.

Le jar est toujours `target/app.jar` (nom fixe, `<finalName>app</finalName>`) : le `Dockerfile` ne
dépend pas du numéro de version.

## Contrôle des routes (queue `ROUTE_CONTROL`)

Chaque worker consomme la queue `ROUTE_CONTROL` avec un **sélecteur JMS** `workflow='<workflow>'` :
sur une queue, deux consommateurs se partagent les messages, donc sans sélecteur une consigne
destinée à camel1 pourrait être lue par camel2 puis jetée. Corps attendu (JSON) :

```json
{"routeId": "PLCLOG1", "action": "stop"}
```

`action` ∈ `stop`, `start`, `suspend`, `resume`. L'action passe par le `RouteController` du
contexte, pas par le composant `controlbus` (qui n'est plus dans `camel-core`).

Garde-fous :

- une consigne dont l'entête `timestamp` a plus de **60 s** est ignorée — un arrêt émis pendant
  que le worker était arrêté ne doit pas s'exécuter des heures plus tard, à son redémarrage ;
- la route `RouteControl` ne peut pas se piloter elle-même (l'arrêter supprimerait le seul moyen
  de redémarrer autre chose) ;
- `routeId` inconnu ou `action` inconnue : consigne jetée avec une ligne de journal, jamais de
  boucle de redelivery ;
- le statut des routes est republié aussitôt, sans attendre le tour de 5 s.

**L'état n'est pas persistant** : au redémarrage du conteneur, toutes les routes repartent
`Started`. Un `stop` est donc une action d'exploitation, pas une configuration.

Côté interface, l'écran Monitor publie sur cette file par `POST /api/v1/sendmessage`
(`destination: /queue/ROUTE_CONTROL`, en-tête `workflow`, corps ci-dessus). Le rest n'autorise
cette destination qu'aux comptes **administrateurs**, comme toute destination hors de sa liste
blanche.



## Valider des routes avant de les poser (`--check`)

```sh
docker run --rm --entrypoint java -v /data/nyx/camels/camelworker2:/w:ro \
  snuids/camel4:v1.13 -jar /app/app.jar --check /w/camel-context.xml /w/routes
```

Sortie **0** : le worker démarrerait. Sortie **1** : refusé, avec la raison sur une ligne. Rien ne
démarre, aucun consommateur n'est créé — vérifier ne doit pas voler de messages au worker qui
tourne. Le contexte est chargé depuis une **copie temporaire** du XML où `autoStartup="false"` a été
ajouté : les `<bean>` existent (le composant `jms`, en particulier), mais aucune connexion au broker
n'est ouverte.

Vérifié : le XML s'ouvre et Spring l'accepte ; chaque `uri="..."` du XML est résolue (composant
inconnu, paramètre invalide, cron illisible) ; chaque `*.camel.yaml` du répertoire est désérialisé
**et ses routes créées**, ce qui résout tous ses endpoints.

Non vérifié : les expressions internes à une route déclarée en XML (une route XML n'est créée qu'au
démarrage). Côté YAML — le cas de Kaoto — tout ce qui casse au chargement est vu.

Exemple de sortie, sur le fichier qui a mis `camelworker2` en boucle :

```
CHECK OK ./camel-context.xml : 0 URI resolues, 0 refusee(s)
CHECK KO   camelworker2.camel.yaml : Failed to create route: Route Quartz at: >>> Choice[[When[simple{1==1
CHECK KO ./routes : 0 fichier(s) accepte(s), 1 refuse(s)
CHECK KO : 1 refus — ce worker ne demarrerait pas.
```

## Un bug dans une expression de route (`route-errors.log`)

Un bug js ou java **dans une route ne fait pas sortir le processus** : chaque échange échoue, Camel
écrit un `Failed delivery` complet (pile + table d'historique), et la route continue de battre. Sur
une route à 1 s, le message utile est noyé, et rien ne résume l'état.

Le chargeur écoute donc les échecs d'échange et écrit **une ligne par route fautive**, une seule
fois, avec la classe de l'erreur, son message et la cause racine :

```
ERROR - PREMIERE ERREUR DE ROUTE : route=routeJsKo etape=timer://t1?period=2000 — ExpressionEvaluationException : Error evaluating expression: SyntaxError: Unnamed:5:9 Expected an operand but found eof
ERROR - PREMIERE ERREUR DE ROUTE : route=routeJavaNpe etape=timer://t5?period=2000 — ExpressionEvaluationException : java.lang.NullPointerException: Cannot invoke "String.length()" because "<local6>" is null
```

La même ligne est ajoutée en mode ajout dans `logs/route-errors.log` (le volume des logs, lisible
depuis l'hôte comme `last-exit.log`), donc l'historique survit aux redémarrages. Une erreur répétée
ne parle plus qu'une fois ; tous les **100** échecs elle rappelle son compte (`ERREUR PERSISTANTE …
(300 echecs)`), pour qu'un bug durable reste visible sans noyer le log.

Ce que `--check` attrape ou non, mesuré :

| bug dans le code | `--check` | au démarrage | à l'exécution |
|---|---|---|---|
| java qui ne compile pas | **`CHECK KO`**, la route est citée | `ARRET … jOOR compilation error`, sortie 1 | — |
| js, erreur de syntaxe | `CHECK OK` — aveugle | la route démarre | `PREMIERE ERREUR DE ROUTE …` + `Failed delivery` par échange |
| js ou java, erreur à l'exécution (variable inconnue, `null.length()`) | `CHECK OK` | la route démarre | idem |

D'où la règle : `--check` avant de poser un fichier (il voit tout ce qui casse au chargement, dont
le java compilé à la création de la route) ; pour une erreur d'exécution, c'est
`logs/route-errors.log` et la colonne `ExchangesFailed` de `ROUTE_STATUS` qui parlent.

## Pourquoi le conteneur s'est arrêté

Chaque sortie laisse **une ligne** qui dit quoi, dans quelle phase, pour quel workflow et quelle
version — sur la sortie standard **et** dans `logs/main.log`, puisque c'est là qu'on regarde :

```
ERROR - ARRET (phase=chargement des routes YAML de /app/./routes, workflow=CamelWorker2, version=v1.11) :
        routes YAML refusees par Camel — fichier invalide dans /app/./routes
ERROR -   cause : java.lang.IllegalStateException — fichier file:///app/routes/camelworker2.camel.yaml :
        Failed to create route: Route Quartz at: >>> Choice[[When[simple{1==1
```

Trois formes, selon ce qui s'est passé :

| ligne | quand |
|---|---|
| `ARRET (phase=…, workflow=…, version=…)` | démarrage raté : XML refusé par Spring, routes YAML refusées, contexte qui ne démarre pas |
| `RECHARGEMENT (phase=veille, …) : fichier de routes modifie : <fichier> (ENTRY_MODIFY)` | un fichier de routes a changé : sortie volontaire, le conteneur redémarre et relit |
| `ARRET DEMANDE PAR LE SYSTEME (phase=…, …) : signal recu (docker stop, SIGTERM/SIGINT)` | `docker stop`, redémarrage de l'hôte : ce n'est pas une panne |

La cause est sur la ligne suivante (`cause : <classe> — <message>`), et elle nomme le fichier, la
route et l'élément fautif. La pile complète n'est écrite que si la variable `CAMEL_EXIT_STACK=1`
est posée — ailleurs elle noierait la ligne utile.

**La raison est aussi la dernière ligne du log.** Camel écrit son propre arrêt (quartz, routes,
« Camel context stopped. ») après le début du shutdown : sans ça, `docker logs --tail 3` montrait la
fermeture et pas la cause. La toute dernière ligne est donc :

```
ERROR - DERNIER MOT : ARRET (phase=chargement des routes YAML de /app/./routes, workflow=CamelWorker2, version=v1.11) : routes YAML refusees par Camel — fichier invalide dans /app/./routes
```

Et la raison du dernier **échec** est écrite dans `logs/last-exit.log`, à côté de `main.log` : le
volume `…/logs/camels/<worker>` la garde d'un redémarrage à l'autre, donc elle se lit depuis l'hôte
sans `docker logs`. Un arrêt propre (`SIGTERM`) ne l'écrase pas — c'est la dernière panne qu'on
cherche après une boucle.

## Routes YAML (`*.camel.yaml`, Kaoto)

Les routes peuvent aussi être écrites en YAML — le format que Kaoto édite — et sont chargées dans
le **même** `CamelContext` que le XML Spring : une route YAML voit donc les `<bean>` déclarés dans
le XML (le composant `jms`, en particulier), puisqu'elle les résout par leur nom.

- répertoire : `ROUTES_DIR`, sinon `routes/` à côté du fichier XML, sinon `/app/routes`. Absent ou
  vide, seules les routes XML sont chargées — comportement d'avant ;
- `camel-yaml-dsl` est la dépendance qui apporte le loader ; `camel-yaml-io` seul ne fait que
  sérialiser, et l'image échouerait sur `NoClassDefFoundError` ;
- un fichier YAML modifié relance le conteneur comme le fait le XML : Camel n'a pas de rechargement
  de routes ici, et le compose est en `restart: always` ;
- une erreur de chargement arrête le démarrage : un worker qui démarre sans ses routes YAML répond
  `OK` à `docker ps` et ne consomme rien.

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
