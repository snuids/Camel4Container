package com.config;

import java.nio.file.DirectoryStream;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardWatchEventKinds;
import java.nio.file.WatchEvent;
import java.nio.file.WatchKey;
import java.nio.file.WatchService;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import javax.management.MBeanAttributeInfo;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.management.MBeanInfo;
import javax.management.MBeanServer;
import javax.management.ObjectName;

import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.RoutesBuilder;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.activemq.ActiveMQComponent;
import org.apache.camel.dsl.yaml.YamlRoutesBuilderLoader;
import org.apache.camel.spi.CamelEvent;
import org.apache.camel.spi.Resource;
import org.apache.camel.spi.RouteController;
import org.apache.camel.support.EventNotifierSupport;
import org.apache.camel.support.ResourceHelper;
import org.springframework.context.support.ClassPathXmlApplicationContext;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import com.fasterxml.jackson.databind.ObjectMapper;


public class CamelContextLoader {

    private static final Logger LOG = LogManager.getLogger(CamelContextLoader.class);

    // Un seul ProducerTemplate pour toute la duree de vie du processus : en creer un a chaque tour
    // (toutes les 5 s) ouvrait un producer sur le broker sans jamais le liberer.
    private static volatile ProducerTemplate producerTemplate;

    // Ce que le processus faisait au moment de mourir. C'est la question qu'on se pose en lisant
    // `docker logs` apres coup, et rien ne la repondait : on ne voyait qu'une pile d'exception.
    private static volatile String phase = "initialisation";

    // Renseigne par stop()/reload() : le shutdown hook s'en sert pour ne pas annoncer un arret
    // systeme quand la sortie vient de nous.
    private static volatile String stopReason = null;

    // Pose par le shutdown hook : la boucle s'arrete de parler, sinon ses « Sleeping... » passent
    // apres la raison et redeviennent la derniere ligne du log.
    private static volatile boolean shuttingDown = false;

    // Repertoire de routes force en ligne de commande (2e argument de --check).
    private static Path routesDirOverride = null;

    private static String env(String name) {
        String value = System.getenv(name);
        return (value == null || value.trim().isEmpty()) ? "?" : value.trim();
    }

    /**
     * Version du worker : Implementation-Version du manifest, ecrite par le build depuis le
     * pom.xml (`${project.version}`) et prefixee par « v » comme le tag de l'image. Une version
     * ne peut pas etre une variable d'environnement : elle est figee dans l'artefact quand il est
     * construit, donc elle ne peut plus annoncer autre chose que l'image qui tourne.
     */
    private static String workerVersion() {
        String value = CamelContextLoader.class.getPackage().getImplementationVersion();
        if (value == null || value.trim().isEmpty()) {
            return "inconnue";
        }
        value = value.trim();
        return value.startsWith("v") ? value : "v" + value;
    }

    /**
     * Sortie en erreur, en une ligne : quoi, dans quelle phase, pour quel workflow et quelle
     * version. La pile complete n'est ecrite que si CAMEL_EXIT_STACK=1, sinon elle noie la ligne.
     */
    private static void stop(String why, Throwable cause) {
        stopReason = "ARRET (phase=" + phase + ", workflow=" + env("workflow")
                + ", version=" + workerVersion() + ") : " + why;
        LOG.error(stopReason);
        if (cause != null) {
            LOG.error("  cause : " + cause.getClass().getName() + " — " + raison(cause));
            if ("1".equals(System.getenv("CAMEL_EXIT_STACK"))) {
                LOG.error("  pile complete :", cause);
            }
        }
        writeLastExit(stopReason, cause);
        System.exit(1);
    }

    /** Sortie volontaire pour recharger les routes : ce n'est pas une panne, ca se lit comme tel. */
    private static void reload(String why) {
        stopReason = "RECHARGEMENT (phase=" + phase + ", workflow=" + env("workflow")
                + ", version=" + workerVersion() + ") : " + why
                + " — le conteneur redemarre et relit les routes.";
        LOG.info(stopReason);
        writeLastExit(stopReason, null);
        System.exit(1);
    }

    public static void main(String[] args) throws Exception {
        // Les routes lisent la version avec ${properties:nyx.worker.version} (fonction properties de
        // Simple : composant properties, puis les proprietes systeme) : la propriete est posee ici,
        // avant le chargement du XML Spring et des routes YAML.
        System.setProperty("nyx.worker.version", workerVersion());

        // `--check` : dire si un fichier de routes demarrerait, sans demarrer le worker. Aucun
        // consommateur n'est cree, le broker n'est pas contacte : c'est la verification a passer
        // avant de poser un fichier en production, celle qui evite la boucle de redemarrages.
        if (args.length > 0 && "--check".equals(args[0])) {
            if (args.length > 2) {
                routesDirOverride = Paths.get(args[2]);
            }
            checkRouteFiles(args.length > 1 ? args[1] : null);
            return;
        }
        if (args.length < 1) {
            stop("argument manquant : chemin du camel-context.xml attendu (ou --check <chemin>)", null);
        }


        // Ne pas imprimer tout l'environnement : un deploiement qui passe des identifiants par variables
        // (base de donnees, messagerie) les ecrivait dans le journal, donc dans la collecte de logs.
        // Seules les variables que ce runner utilise reellement sont affichees.
        for (String name : new String[]{"workflow", "serverId"}) {
            if (System.getenv(name) != null) {
                System.out.println(name + ": " + System.getenv(name));
            }
        }
        System.out.println("Version: " + workerVersion() + " (Implementation-Version du manifest)");
        LOG.info("DEMARRAGE (workflow={}, version={}, xml={})",
                env("workflow"), workerVersion(), args[0]);

        String path = "file:" + args[0];
        Path filePath = Paths.get(args[0]);

        // Load the Spring context from the external XML file
        phase = "chargement du XML Spring " + args[0];
        final ClassPathXmlApplicationContext applicationContext;
        try {
            applicationContext = new ClassPathXmlApplicationContext(path);
        } catch (Exception e) {
            stop("XML Spring refuse par Spring (" + args[0] + ")", e);
            return;
        }

        // Get the Camel context from the Spring context
        phase = "lecture du bean CamelContext";
        CamelContext camelContext;
        try {
            camelContext = applicationContext.getBean(CamelContext.class);
        } catch (Exception e) {
            stop("aucun CamelContext dans " + args[0], e);
            return;
        }

        // Le bean jms est optionnel : ce chargeur ne doit pas exiger ActiveMQ pour demarrer un
        // contexte qui ne parle qu'a des fichiers, un timer ou du FTP. L'ancien getBean(...) levait
        // NoSuchBeanDefinitionException sur tout contexte monte sans ActiveMQComponent.
        ActiveMQComponent amq = null;
        Map<String, ActiveMQComponent> amqComponents
                = applicationContext.getBeansOfType(ActiveMQComponent.class);
        if (amqComponents.size() == 1) {
            amq = amqComponents.values().iterator().next();
        } else if (amqComponents.size() > 1) {
            // Plusieurs composants JMS : impossible de choisir lequel publie le statut, on le dit
            // et on continue sans statut plutot que d'echouer au demarrage.
            System.out.println("WARN: " + amqComponents.size()
                    + " beans ActiveMQComponent trouves ; statut des routes non publie (un seul attendu).");
        } else {
            System.out.println("Pas de bean ActiveMQComponent dans le contexte : "
                    + "le statut des routes ne sera pas publie.");
        }

        // Arret propre. `new ClassPathXmlApplicationContext(...)` n'enregistre aucun shutdown hook :
        // sur `docker stop` la JVM mourait sans fermer le contexte, donc sans arreter les routes ni
        // liberer les consommateurs JMS. Le `close()` du finally ne s'executait jamais a cause de
        // la boucle infinie.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            shuttingDown = true;
            if (stopReason == null) {
                LOG.info("ARRET DEMANDE PAR LE SYSTEME (phase=" + phase + ", workflow="
                        + env("workflow") + ", version=" + workerVersion()
                        + ") : signal recu (docker stop, SIGTERM/SIGINT) — fermeture du contexte.");
            } else {
                LOG.info("fermeture du contexte apres : " + stopReason);
            }
            System.out.println("Stopping Camel context...");
            stopProducerTemplate();
            try {
                applicationContext.close();
            } catch (Exception e) {
                LOG.error("fermeture du contexte en echec", e);
            }
            System.out.println("Camel context stopped.");
            // La derniere ligne d'un cycle rate doit etre la raison, pas « context stopped » :
            // c'est ce que `docker logs --tail 3` montre, et Camel ecrit son propre arret
            // (quartz, routes) entre la raison et la sortie.
            LOG.error("DERNIER MOT : " + (stopReason != null ? stopReason
                    : "ARRET DEMANDE PAR LE SYSTEME (signal) — pas une panne."));
        }, "camel-shutdown"));

        // Routes ecrites en YAML (`.camel.yaml`), celles que Kaoto sait editer, chargees dans le
        // MEME CamelContext que le XML Spring : une route YAML voit donc le composant jms declare
        // en <bean> dans le XML. Le repertoire est `ROUTES_DIR`, sinon `routes/` a cote du fichier
        // XML, sinon /app/routes. Absent, on ne charge que le XML (comportement d'avant).
        Path routesDir = routesDirectory(filePath);

        phase = "chargement des routes YAML de " + routesDir;
        try {
            loadYamlRoutes(camelContext, routesDir);
        } catch (Exception e) {
            stop("routes YAML refusees par Camel — fichier invalide dans " + routesDir
                    + " (voir la cause : elle nomme la route et l'element)", e);
            return;
        }

        try {
            // Start the Camel context
            phase = "demarrage du contexte Camel";
            // Un bug dans une expression (js ou java) ne tue pas le processus : Camel ecrit un
            // `Failed delivery` par echange, avec la pile complete et la table d'historique. Sur
            // une route qui bat toutes les secondes le message se noie, et rien ne resume l'etat.
            // Ce notifier tire une ligne de la premiere erreur de chaque route.
            camelContext.getManagementStrategy().addEventNotifier(new RouteErrorNotifier());
            camelContext.start();
            if (amq != null) {
                producerTemplate = camelContext.createProducerTemplate();
                registerRouteControl(camelContext);
            }
            // Monitor the file for changes
            Path directory = filePath.toAbsolutePath().getParent();
            if (directory == null) {
                throw new IllegalArgumentException("Cannot watch " + filePath + ": no parent directory");
            }
            WatchService watchService = FileSystems.getDefault().newWatchService();
            // ENTRY_CREATE et ENTRY_DELETE en plus de ENTRY_MODIFY : un editeur qui ecrit puis
            // renomme (sed -i, vim, remplacement de ConfigMap) ne produit aucun ENTRY_MODIFY sur
            // l'ancien inode, donc les nouvelles routes n'etaient jamais prises en compte.
            directory.register(watchService,
                    StandardWatchEventKinds.ENTRY_MODIFY,
                    StandardWatchEventKinds.ENTRY_CREATE,
                    StandardWatchEventKinds.ENTRY_DELETE);
            // Un fichier YAML modifie doit relancer le conteneur comme le fait deja le XML :
            // Camel n'a pas de rechargement de routes ici, et le compose est en `restart: always`.
            if (Files.isDirectory(routesDir)) {
                routesDir.register(watchService,
                        StandardWatchEventKinds.ENTRY_MODIFY,
                        StandardWatchEventKinds.ENTRY_CREATE,
                        StandardWatchEventKinds.ENTRY_DELETE);
                System.out.println("Watching YAML routes in " + routesDir);
            }

            phase = "veille";
            LOG.info("DEMARRAGE OK (workflow={}, version={}, routes={}, routes YAML={}, statut={})",
                    env("workflow"), workerVersion(),
                    camelContext.getRoutes().size(),
                    Files.isDirectory(routesDir) ? routesDir.toString() : "aucun",
                    producerTemplate == null ? "non publie" : "publie sur ROUTE_STATUS");
            System.out.println("Camel context started...");
            MBeanServer mBeanServer = camelContext.getManagementStrategy().getManagementAgent().getMBeanServer();
            String fileName = filePath.getFileName().toString();
            while (!shuttingDown) {

                if ((mBeanServer != null) && (producerTemplate != null)) {
                    computeRouteStatus(mBeanServer);
                }

                WatchKey key = watchService.poll(5, TimeUnit.SECONDS);
                if (key != null) {
                    for (WatchEvent<?> event : key.pollEvents()) {
                        if (event.kind() == StandardWatchEventKinds.OVERFLOW) {
                            continue;
                        }
                        String changed = event.context().toString();
                        boolean isYaml = (changed.endsWith(".yaml") || changed.endsWith(".yml"))
                                && routesDir != null
                                && ((Path) key.watchable()).equals(routesDir.toAbsolutePath());
                        if (changed.equals(fileName) || isYaml) {
                            // Ferme le contexte avant de sortir pour que Camel arrete ses routes
                            // proprement ; le conteneur redemarre ensuite avec le nouveau fichier.
                            phase = "veille";
                            stopProducerTemplate();
                            applicationContext.close();
                            reload("fichier de routes modifie : " + changed + " (" + event.kind() + ")");
                            return;
                        }
                    }
                    key.reset();
                }

                if (!shuttingDown) {
                    System.out.println("Sleeping...");
                }
            }
        } catch (Exception e) {
            // Sortie en erreur : sans code de retour non nul, un `restart: on-failure` ne relance
            // pas le conteneur et un demarrage rate passerait pour un arret normal.
            stop("echec inattendu pendant « " + phase + " »", e);
        }
    }

    // ---------------------------------------------------------------------
    // Controle des routes : queue ROUTE_CONTROL
    // ---------------------------------------------------------------------

    // Une seule queue, un selecteur JMS par workflow. Sur une queue, deux consommateurs se
    // partagent les messages : sans selecteur, une consigne destinee a camel1 pourrait etre
    // consommee par camel2 puis jetee.
    private static final String CONTROL_QUEUE = "ROUTE_CONTROL";
    private static final String CONTROL_ROUTE_ID = "RouteControl";
    // Une consigne plus vieille que 60 s est ignoree : un arret envoye pendant que le worker
    // etait arrete ne doit pas s'executer des heures plus tard, a son redemarrage.
    private static final long CONTROL_MAX_AGE_MS = 60_000L;

    private static void registerRouteControl(CamelContext camelContext) {
        String workflow = System.getenv("workflow");
        if (workflow == null || workflow.trim().isEmpty()) {
            System.out.println("workflow non defini : controle des routes desactive.");
            return;
        }
        String endpoint = "jms:queue:" + CONTROL_QUEUE + "?selector=workflow='" + workflow.trim() + "'";
        try {
            camelContext.addRoutes(new RouteBuilder() {
                @Override
                public void configure() {
                    from(endpoint)
                            .routeId(CONTROL_ROUTE_ID)
                            .process(exchange -> handleControl(camelContext, exchange));
                }
            });
            System.out.println("Controle des routes actif : " + CONTROL_QUEUE
                    + " (workflow=" + workflow.trim() + ")");
        } catch (Exception e) {
            e.printStackTrace();
            System.out.println("WARN: route de controle non enregistree, les arrets par la file"
                    + " ne fonctionneront pas.");
        }
    }

    private static void handleControl(CamelContext camelContext, Exchange exchange) {
        String body = exchange.getIn().getBody(String.class);
        Long stamped = exchange.getIn().getHeader("JMSTimestamp", Long.class);
        if (stamped == null) {
            stamped = exchange.getIn().getHeader("timestamp", Long.class);
        }
        try {
            long age = stamped == null ? 0L : System.currentTimeMillis() - stamped;
            if (age > CONTROL_MAX_AGE_MS) {
                System.out.println("Consigne ignoree : emise il y a " + (age / 1000)
                        + " s (limite " + (CONTROL_MAX_AGE_MS / 1000) + " s).");
                return;
            }

            ObjectMapper objectMapper = new ObjectMapper();
            Map<?, ?> order = objectMapper.readValue(body, Map.class);
            Object routeIdValue = order.get("routeId");
            Object actionValue = order.get("action");
            String routeId = routeIdValue == null ? "" : routeIdValue.toString().trim();
            String action = actionValue == null ? "" : actionValue.toString().trim().toLowerCase();

            if (routeId.isEmpty()) {
                System.out.println("Consigne ignoree : routeId absent.");
                return;
            }
            // Le runner refuse de piloter sa propre route de controle : l'arreter supprimerait le
            // seul moyen de redemarrer autre chose ensuite.
            if (CONTROL_ROUTE_ID.equals(routeId)) {
                System.out.println("Consigne refusee : " + CONTROL_ROUTE_ID + " ne se pilote pas.");
                return;
            }
            if (camelContext.getRoute(routeId) == null) {
                System.out.println("Consigne ignoree : route inconnue '" + routeId + "'.");
                return;
            }

            RouteController controller = camelContext.getRouteController();
            switch (action) {
                case "start":
                    controller.startRoute(routeId);
                    break;
                case "stop":
                    controller.stopRoute(routeId, 30, TimeUnit.SECONDS, false);
                    break;
                case "suspend":
                    controller.suspendRoute(routeId);
                    break;
                case "resume":
                    controller.resumeRoute(routeId);
                    break;
                default:
                    System.out.println("Consigne ignoree : action inconnue '" + action
                            + "' (attendu start, stop, suspend, resume).");
                    return;
            }
            System.out.println("Route " + routeId + " : " + action + " (demande via "
                    + CONTROL_QUEUE + ")");

            // Republie le statut tout de suite : l'interface voit le changement sans attendre le
            // tour suivant de la boucle (5 s).
            MBeanServer mBeanServer = camelContext.getManagementStrategy()
                    .getManagementAgent().getMBeanServer();
            if ((mBeanServer != null) && (producerTemplate != null)) {
                computeRouteStatus(mBeanServer);
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    /** `ROUTES_DIR`, sinon `routes/` a cote du fichier XML, sinon /app/routes. */
    private static Path routesDirectory(Path xmlFile) {
        String configured = System.getenv("ROUTES_DIR");
        if (configured != null && !configured.isBlank()) {
            return Paths.get(configured).toAbsolutePath();
        }
        Path sibling = xmlFile.toAbsolutePath().getParent();
        if (sibling != null && Files.isDirectory(sibling.resolve("routes"))) {
            return sibling.resolve("routes");
        }
        return Paths.get("/app/routes").toAbsolutePath();
    }

    /**
     * Charge les `*.camel.yaml` du repertoire dans le contexte deja construit par le XML Spring.
     * Renvoie le nombre de fichiers lus. Une erreur ici doit arreter le demarrage : un worker qui
     * demarre sans ses routes YAML renvoie OK a `docker ps` et ne consomme rien.
     */
    private static int loadYamlRoutes(CamelContext camelContext, Path routesDir) throws Exception {
        if (routesDir == null || !Files.isDirectory(routesDir)) {
            System.out.println("Pas de repertoire de routes YAML (" + routesDir + ") : seules les routes XML sont chargees.");
            return 0;
        }

        List<Resource> resources = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(routesDir, "*.{yaml,yml}")) {
            for (Path file : stream) {
                resources.add(ResourceHelper.resolveResource(camelContext, file.toUri().toString()));
            }
        }
        if (resources.isEmpty()) {
            System.out.println("Repertoire " + routesDir + " vide : seules les routes XML sont chargees.");
            return 0;
        }

        // camel-yaml-dsl doit etre dans l'image : sans lui, cette classe n'existe pas et le
        // demarrage echoue sur NoClassDefFoundError plutot que de perdre les routes en silence.
        YamlRoutesBuilderLoader loader = new YamlRoutesBuilderLoader();
        loader.setCamelContext(camelContext);
        loader.start();
        try {
            for (Resource resource : resources) {
                try {
                    RoutesBuilder builder = loader.loadRoutesBuilder(resource);
                    camelContext.addRoutes(builder);
                    System.out.println("YAML route chargee : " + resource.getLocation());
                } catch (Exception e) {
                    // Le message de Camel nomme la route et l'element fautif, pas le fichier :
                    // avec plusieurs fichiers dans routes/, c'est celui-la qu'on cherche.
                    throw new IllegalStateException("fichier " + resource.getLocation() + " : "
                            + e.getMessage(), e);
                }
            }
        } finally {
            loader.stop();
        }
        System.out.println(resources.size() + " fichier(s) YAML charge(s) depuis " + routesDir);
        return resources.size();
    }

    // ---------------------------------------------------------------------
    // --check : valider des fichiers de routes sans demarrer le worker
    // ---------------------------------------------------------------------

    /**
     * Charge le XML et les YAML dans un contexte jetable, sans demarrer aucune route : la creation
     * d'une route resout ses endpoints, ce qui attrape exactement ce que Kaoto produit de fautif
     * (quartz sans groupe/trigger, cron invalide, expression Simple illisible) sans creer un seul
     * consommateur. Sortie 0 si tout est acceptable, 1 sinon.
     */
    private static void checkRouteFiles(String xmlArg) throws Exception {
        if (xmlArg == null) {
            System.out.println("Usage: java -jar app.jar --check <camel-context.xml> [repertoire de routes]");
            System.exit(1);
        }
        Path xmlPath = Paths.get(xmlArg);
        Path routesDir = routesDirOverride != null ? routesDirOverride : routesDirectory(xmlPath);

        int refused = 0;
        CamelContext probe;
        ClassPathXmlApplicationContext holder = null;
        try {
            // Le contexte doit porter les <bean> du XML (le composant jms, en particulier) mais
            // ne doit PAS demarrer : sans cela les consommateurs se connecteraient au broker et
            // voleraient des messages au worker en production.
            holder = springContextForCheck(xmlPath);
            probe = holder.getBean(CamelContext.class);
        } catch (Exception e) {
            System.out.println("CHECK KO   " + xmlPath + " : XML refuse par Spring — " + oneLine(e));
            System.exit(1);
            return;
        }
        try {
            refused += checkXml(probe, xmlPath);
            refused += checkYaml(probe, routesDir);
        } finally {
            holder.close();
        }

        if (refused == 0) {
            System.out.println("CHECK OK : rien de refuse, ce worker demarrerait.");
            System.exit(0);
        }
        System.out.println("CHECK KO : " + refused + " refus — ce worker ne demarrerait pas.");
        System.exit(1);
    }

    // ---------------------------------------------------------------------
    // Bugs dans une expression de route : une ligne, une fois, dans un fichier
    // ---------------------------------------------------------------------

    /**
     * Un bug dans le code js ou java d'une route ne fait pas sortir le processus : chaque echange
     * echoue, Camel ecrit un `Failed delivery` complet (pile + table d'historique) et la route
     * continue de battre. Sur une route a 1 s, le vrai message est noye et le compteur d'echecs
     * n'apparait que dans ROUTE_STATUS.
     *
     * Ce notifier dit la premiere erreur de chaque route en une ligne, la garde dans
     * `logs/route-errors.log` (lisible depuis l'hote, comme last-exit.log), puis se tait — en
     * rappelant son compte tous les 100 echecs pour qu'un bug durable reste visible sans noyer
     * le log. La cle de deduplication est (route, resume de l'erreur) : deux routes fautives
     * differentes parlent separement, une meme erreur repetee ne parle qu'une fois.
     */
    static final class RouteErrorNotifier extends EventNotifierSupport {

        private final Map<String, AtomicLong> compteurs = new ConcurrentHashMap<>();
        private final Set<String> dejaVues = ConcurrentHashMap.newKeySet();

        @Override
        public void notify(CamelEvent event) {
            if (!(event instanceof CamelEvent.ExchangeFailedEvent)) {
                return;
            }
            Exchange exchange = ((CamelEvent.ExchangeFailedEvent) event).getExchange();
            Throwable error = exchange.getException();
            if (error == null) {
                error = exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Throwable.class);
            }
            if (error == null) {
                return;   // echec sans exception (rollback, rejet) : rien a raconter
            }
            // Une publication de statut qui echoue part du chargeur, pas d'une route : sans ce
            // libelle, la ligne dit `route=?` et ne mene nulle part.
            String routeId = exchange.getFromRouteId() == null
                    ? "(hors route, envoi direct du chargeur)" : exchange.getFromRouteId();
            String etape = exchange.getProperty(Exchange.FAILURE_ENDPOINT, String.class);
            if (etape == null && exchange.getFromEndpoint() != null) {
                etape = exchange.getFromEndpoint().getEndpointUri();
            }
            String resume = resumeErreur(error);
            String cle = routeId + " | " + resume;
            long compte = compteurs.computeIfAbsent(cle, k -> new AtomicLong()).incrementAndGet();
            if (dejaVues.add(cle)) {
                annonce("PREMIERE ERREUR DE ROUTE : route=" + routeId
                        + " etape=" + etape + " — " + resume);
            } else if (rappelAttendu(compte)) {
                annonce("ERREUR PERSISTANTE : route=" + routeId + " — " + resume
                        + " (" + compte + " echecs)");
            }
        }

        @Override
        public boolean isEnabled(CamelEvent event) {
            return event instanceof CamelEvent.ExchangeFailedEvent;
        }

        /**
         * Une boucle serree peut produire des milliers d'echecs par seconde (broker injoignable) :
         * un rappel tous les 100 noierait le fichier. On rappelle a 10, 100, puis tous les 1000.
         */
        private static boolean rappelAttendu(long compte) {
            return compte == 10 || compte == 100 || (compte % 1000 == 0);
        }

        private void annonce(String ligne) {
            LOG.error(ligne);
            appendRouteError(ligne);
        }
    }

    /** Classe de l'erreur, son message utile, et la cause racine si elle dit autre chose. */
    static String resumeErreur(Throwable error) {
        String message = oneLine(error);
        StringBuilder texte = new StringBuilder(error.getClass().getSimpleName());
        if (message != null && !message.isEmpty()) {
            texte.append(" : ").append(message);
        }
        Throwable racine = error;
        while (racine.getCause() != null && racine.getCause() != racine) {
            racine = racine.getCause();
        }
        if (racine != error) {
            String cause = oneLine(racine);
            if (cause != null && !cause.isEmpty() && !cause.equals(message)) {
                texte.append(" (cause : ").append(racine.getClass().getSimpleName())
                        .append(" : ").append(cause).append(')');
            }
        }
        return texte.toString();
    }

    /** Meme repertoire que last-exit.log, en ajout : le fichier raconte les bugs dans le temps. */
    private static void appendRouteError(String ligne) {
        String texte = java.time.LocalDateTime.now() + "  " + ligne + System.lineSeparator();
        for (String dir : new String[]{"logs", "/app/logs"}) {
            try {
                Path target = Paths.get(dir);
                if (!Files.isDirectory(target)) {
                    Files.createDirectories(target);
                }
                Files.write(target.resolve("route-errors.log"),
                        texte.getBytes(java.nio.charset.StandardCharsets.UTF_8),
                        java.nio.file.StandardOpenOption.CREATE,
                        java.nio.file.StandardOpenOption.APPEND);
                return;
            } catch (Exception e) {
                // best effort : un disque plein ne doit pas arreter la route qui echoue
            }
        }
    }

    /**
     * Garde la raison du dernier arret dans `logs/last-exit.log`, a cote de `main.log` : le fichier
     * survit aux redemarrages et se lit sans `docker logs`, depuis l'hote, dans le volume monte.
     */
    private static void writeLastExit(String reason, Throwable cause) {
        StringBuilder text = new StringBuilder();
        text.append(java.time.LocalDateTime.now()).append("  ").append(reason).append('\n');
        if (cause != null) {
            text.append("  cause : ").append(cause.getClass().getName())
                    .append(" — ").append(raison(cause)).append('\n');
        }
        for (String dir : new String[]{"logs", "/app/logs"}) {
            try {
                Path target = Paths.get(dir);
                if (!Files.isDirectory(target)) {
                    Files.createDirectories(target);
                }
                Files.write(target.resolve("last-exit.log"),
                        text.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
                return;
            } catch (Exception e) {
                // best effort : un disque plein ne doit pas empecher la sortie en erreur
            }
        }
    }

    /**
     * Contexte Spring charge depuis une copie du XML ou `autoStartup="false"` a ete ajoute : les
     * beans existent (donc les composants Camel du XML), mais aucune route n'est demarree et aucune
     * connexion n'est ouverte. Verifier ne doit pas voler de messages au worker en production.
     *
     * Limite assumee : sans demarrage, les routes declarees en XML ne sont pas creees, donc une
     * expression fautive dans une route XML ne sera vue qu'au demarrage. Les URI, elles, sont
     * resolues ici.
     */
    private static ClassPathXmlApplicationContext springContextForCheck(Path xmlPath) throws Exception {
        String xml = new String(Files.readAllBytes(xmlPath), java.nio.charset.StandardCharsets.UTF_8);
        String patched = xml.replaceFirst("<camelContext([^>]*)>", "<camelContext$1 autoStartup=\"false\">");
        if (patched.equals(xml)) {
            throw new IllegalStateException("pas d'element <camelContext> dans " + xmlPath);
        }
        Path copy = Files.createTempFile("camel-check-", ".xml");
        copy.toFile().deleteOnExit();
        Files.write(copy, patched.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return new ClassPathXmlApplicationContext("file:" + copy.toAbsolutePath());
    }

    /** Les URI du XML Spring : chaque endpoint est resolu, donc chaque parametre est valide. */
    private static int checkXml(CamelContext probe, Path xmlPath) {
        int uris = 0;
        int refused = 0;
        try {
            Document document = DocumentBuilderFactory.newInstance().newDocumentBuilder()
                    .parse(xmlPath.toFile());
            NodeList elements = document.getElementsByTagName("*");
            for (int i = 0; i < elements.getLength(); i++) {
                Element element = (Element) elements.item(i);
                if (!element.hasAttribute("uri")) {
                    continue;
                }
                String uri = element.getAttribute("uri").trim();
                if (uri.isEmpty() || uri.contains("${")) {
                    continue;   // parametre a l'execution : non verifiable ici
                }
                uris++;
                try {
                    probe.getEndpoint(uri);
                } catch (Exception e) {
                    refused++;
                    System.out.println("CHECK KO   " + uri + " : " + oneLine(e));
                }
            }
            System.out.println("CHECK " + (refused == 0 ? "OK " : "KO ") + xmlPath + " : "
                    + uris + " URI resolues, " + refused + " refusee(s)");
            return refused;
        } catch (Exception e) {
            System.out.println("CHECK KO   " + xmlPath + " : XML illisible — " + oneLine(e));
            return 1;
        }
    }

    /** Les fichiers YAML : deserialisation + creation des routes (les endpoints y sont resolus). */
    private static int checkYaml(CamelContext probe, Path routesDir) {
        if (routesDir == null || !Files.isDirectory(routesDir)) {
            System.out.println("CHECK OK   pas de repertoire de routes YAML (" + routesDir + ")");
            return 0;
        }
        int accepted = 0;
        int refused = 0;
        YamlRoutesBuilderLoader loader = new YamlRoutesBuilderLoader();
        loader.setCamelContext(probe);
        try {
            loader.start();
            try (DirectoryStream<Path> stream = Files.newDirectoryStream(routesDir, "*.{yaml,yml}")) {
                for (Path file : stream) {
                    Resource resource = ResourceHelper.resolveResource(probe, file.toUri().toString());
                    try {
                        RoutesBuilder builder = loader.loadRoutesBuilder(resource);
                        probe.addRoutes(builder);
                        accepted++;
                        System.out.println("CHECK OK   " + file.getFileName());
                    } catch (Exception e) {
                        refused++;
                        System.out.println("CHECK KO   " + file.getFileName() + " : " + oneLine(e));
                    }
                }
            }
        } catch (Exception e) {
            System.out.println("CHECK KO   " + routesDir + " : " + oneLine(e));
            return refused + 1;
        } finally {
            try {
                loader.stop();
            } catch (Exception ignored) {
                // rien a faire : le contexte jetable est jete juste apres
            }
        }
        System.out.println("CHECK " + (refused == 0 ? "OK " : "KO ") + routesDir + " : "
                + accepted + " fichier(s) accepte(s), " + refused + " refuse(s)");
        return refused;
    }

    /**
     * La raison d'une erreur, tenant sur une ligne **utile** : snakeyaml ecrit
     * `fichier X : \nsequence entries are not allowed here\n in file …, line 153, column 39`, donc
     * la premiere ligne non vide n'est qu'un prefixe qui finit par « : » et ne dit rien. On coud
     * les deux premieres lignes non vides (« fichier X : — sequence entries are not allowed
     * here ») et on borne la longueur : joor, lui, recopie tout le script fautif.
     */
    private static String raison(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            String message = current.getMessage();
            if (message == null) {
                continue;
            }
            StringBuilder texte = new StringBuilder();
            int lignes = 0;
            for (String line : message.split("\\R")) {
                if (line.trim().isEmpty()) {
                    continue;
                }
                if (lignes > 0) {
                    texte.append(lignes == 1 ? " " : " | ");
                }
                texte.append(line.trim());
                if (++lignes == 2) {
                    break;
                }
            }
            if (texte.length() > 0) {
                return texte.length() > 400 ? texte.substring(0, 400) + "…" : texte.toString();
            }
        }
        return error.getClass().getName();
    }

    /**
     * Une ligne lisible : le message le plus parlant de la chaine, sans les sauts de ligne.
     *
     * La premiere ligne **non vide** et non pas simplement la premiere : snakeyaml prefixe ses
     * erreurs d'un saut de ligne, donc la ligne 0 est vide et `cause :` sortait sans rien dire —
     * exactement le silence qu'on cherche a supprimer. Si aucun message n'existe, la classe.
     */
    private static String oneLine(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            String message = current.getMessage();
            if (message != null) {
                for (String line : message.split("\\R")) {
                    if (!line.trim().isEmpty()) {
                        return line.trim();
                    }
                }
            }
        }
        return error.getClass().getName();
    }

    private static void stopProducerTemplate() {
        ProducerTemplate template = producerTemplate;
        producerTemplate = null;
        if (template != null) {
            try {
                template.stop();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }
    }

    public static List<Map<String, Object>> computeRouteStatus(MBeanServer mBeanServer) {
        List<Map<String, Object>> routesList = new ArrayList<>();

        try {
            Set<ObjectName> routes = mBeanServer.queryNames(new ObjectName("org.apache.camel:context=*,type=routes,*"), null);

            for (ObjectName route : routes) {
                Map<String, Object> routeAttributes = new HashMap<>();
                routeAttributes.put("name", route.getKeyProperty("name"));

                // Get MBean info to retrieve all attributes
                MBeanInfo mBeanInfo = mBeanServer.getMBeanInfo(route);
                MBeanAttributeInfo[] attributes = mBeanInfo.getAttributes();

                for (MBeanAttributeInfo attributeInfo : attributes) {
                    try {
                        if (attributeInfo.getName().equals("RouteProperties")) {
                            continue;
                        }
                        Object attributeValue = mBeanServer.getAttribute(route, attributeInfo.getName());
                        // Seules les valeurs absentes sont ecartees : filtrer aussi les "false"
                        // sortait `Started=false` du payload, donc une route arretee devenait
                        // invisible au lieu d'etre signalee comme arretee.
                        if (attributeValue != null && !attributeValue.toString().isEmpty()) {
                            routeAttributes.put(attributeInfo.getName(), attributeValue);
                        }

                    } catch (Exception e) {
                        routeAttributes.put(attributeInfo.getName(), "Failed to get attribute: " + e.getMessage());
                    }
                }



                routesList.add(routeAttributes);
            }
            ObjectMapper objectMapper = new ObjectMapper();
            String jsonString = objectMapper.writeValueAsString(routesList);
            //        System.out.println("Routes JSON: " + jsonString);
            ProducerTemplate template = producerTemplate;
            if (template == null) {
                return routesList;
            }
            Map<String,Object> headers = new HashMap<>();

            if (System.getenv().containsKey("workflow")) {
                headers.put("workflow", System.getenv().get("workflow"));
            }
            else{
                headers.put("workflow", "workflow not found.");
            }
            if (System.getenv().containsKey("serverId")) {
                headers.put("serverId", System.getenv().get("serverId"));
            }
            else{
                headers.put("serverId", "serverId not found.");
            }
            template.sendBodyAndHeaders("jms:topic:ROUTE_STATUS", jsonString, headers);

        } catch (Exception e) {
            e.printStackTrace();
        }

        return routesList;
    }
}
