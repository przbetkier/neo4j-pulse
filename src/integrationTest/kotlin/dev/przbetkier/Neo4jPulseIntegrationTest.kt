package dev.przbetkier

import io.ktor.server.engine.EmbeddedServer
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.TestInstance
import org.neo4j.driver.AuthTokens
import org.neo4j.driver.Driver
import org.neo4j.driver.GraphDatabase
import org.neo4j.driver.SessionConfig
import org.testcontainers.neo4j.Neo4jContainer
import org.testcontainers.utility.DockerImageName
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * Verifies the contract the exporter relies on: what a real Neo4j + APOC returns, end to end through `/metrics`.
 * The Neo4j image and its plugins come from the `neo4j.image` and `neo4j.plugins` system properties, set by the
 * Gradle tasks. The defaults allow running the class directly from an IDE.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class Neo4jPulseIntegrationTest {

    private val neo4j = Neo4jContainer(DockerImageName.parse(System.getProperty("neo4j.image", "neo4j:5.26-community")))
        .withAdminPassword(PASSWORD)
        .withEnv("NEO4J_PLUGINS", System.getProperty("neo4j.plugins", """["apoc", "apoc-extended"]"""))
        .withStartupTimeout(Duration.ofMinutes(2))

    private val httpClient = HttpClient.newHttpClient()

    private lateinit var driver: Driver
    private lateinit var collector: Neo4jMetricsCollector
    private lateinit var server: EmbeddedServer<*, *>
    private lateinit var baseUrl: String

    @BeforeAll
    fun start() {
        neo4j.start()
        driver = GraphDatabase.driver(neo4j.boltUrl, AuthTokens.basic("neo4j", PASSWORD))
        collector = Neo4jMetricsCollector(Neo4jConfig(neo4j.boltUrl, "neo4j", PASSWORD))
        server = embeddedServer(Netty, port = 0) { configureRoutes(collector) }.start(wait = false)
        baseUrl = "http://localhost:${runBlocking { server.engine.resolvedConnectors().first().port }}"
    }

    @AfterAll
    fun stop() {
        if (::server.isInitialized) server.stop(0, 0)
        if (::collector.isInitialized) collector.close()
        if (::driver.isInitialized) driver.close()
        neo4j.stop()
    }

    @BeforeEach
    fun cleanDatabase() {
        execute("MATCH (n) DETACH DELETE n")
    }

    @Test
    fun `every collector succeeds and exposes its key metrics`() {
        val metrics = scrape()

        assertEquals(1.0, metrics.value("neo4j_up", "database" to "neo4j"))
        listOf("jvm", "store", "transactions", "queries", "meta_stats").forEach { name ->
            assertEquals(
                1.0,
                metrics.value("neo4j_collector_scrape_success", "collector" to name, "database" to "neo4j"),
                "Collector '$name' failed"
            )
        }

        listOf(
            "jvm_threads_current",
            "jvm_memory_bytes_used",
            "jvm_memory_pool_bytes_used",
            "jvm_gc_collection_count_total",
            "jvm_gc_collection_seconds_total",
            "jvm_os_available_processors",
            "neo4j_store_total_size_bytes",
            "neo4j_store_node_store_size_bytes",
            "neo4j_store_relationship_store_size_bytes",
            "neo4j_store_property_store_size_bytes",
            "neo4j_store_string_store_size_bytes",
            "neo4j_store_array_store_size_bytes",
            "neo4j_store_log_size_bytes",
            "neo4j_transactions_active",
            "neo4j_transactions_peak_active",
            "neo4j_transactions_opened_total",
            "neo4j_transactions_committed_total",
            "neo4j_transactions_rolled_back_total",
            "neo4j_transactions_last_id"
        ).forEach { name ->
            assertTrue(metrics.any { it.name == name }, "Missing metric $name")
        }
    }

    @Test
    fun `node and relationship counts match the data in the database`() {
        execute(
            """
            CREATE (a:Person), (b:Person), (c:Person), (m:Movie), (n:Movie),
                   (a)-[:ACTED_IN]->(m), (b)-[:ACTED_IN]->(m), (c)-[:ACTED_IN]->(n), (a)-[:DIRECTED]->(n)
            """
        )

        val metrics = scrape()

        assertEquals(5.0, metrics.value("neo4j_nodes_total", "database" to "neo4j"))
        assertEquals(4.0, metrics.value("neo4j_relationships_total", "database" to "neo4j"))
        assertEquals(3.0, metrics.value("neo4j_nodes_by_label", "database" to "neo4j", "label" to "Person"))
        assertEquals(2.0, metrics.value("neo4j_nodes_by_label", "database" to "neo4j", "label" to "Movie"))
        assertEquals(3.0, metrics.value("neo4j_relationships_by_type", "database" to "neo4j", "type" to "ACTED_IN"))
        assertEquals(1.0, metrics.value("neo4j_relationships_by_type", "database" to "neo4j", "type" to "DIRECTED"))
    }

    @Test
    fun `active queries do not include the exporter's own transactions`() {
        // Collectors run in parallel, so repeat the scrape to give their transactions a chance to overlap
        val counts = (1..10).map { scrape().value("neo4j_active_queries_total", "database" to "neo4j") }

        assertEquals(List(10) { 0.0 }, counts)
    }

    @Test
    fun `active queries only include transactions of the monitored database`() {
        driver.session(SessionConfig.forDatabase("system")).use { systemSession ->
            systemSession.beginTransaction().use { systemTx ->
                systemTx.run("SHOW DATABASES").consume()
                driver.session(SessionConfig.forDatabase("neo4j")).use { session ->
                    session.beginTransaction().use { tx ->
                        tx.run("RETURN 1").consume()

                        val visible = execute("SHOW TRANSACTIONS YIELD database RETURN database")
                        assertTrue("system" in visible, "Precondition: system transaction should be visible, got $visible")

                        val metrics = scrape()
                        assertEquals(1.0, metrics.value("neo4j_active_queries_total", "database" to "neo4j"))
                        val maxElapsed = metrics.value("neo4j_active_queries_max_elapsed_seconds", "database" to "neo4j")
                        assertTrue(assertNotNull(maxElapsed) > 0.0)
                    }
                }
            }
        }
    }

    @Test
    fun `blocked transactions are reported under a stable status label`() {
        execute("CREATE (:Lock {value: 0})")

        driver.session(SessionConfig.forDatabase("neo4j")).use { session ->
            val holder = session.beginTransaction()
            val waiter: CompletableFuture<*>
            try {
                holder.run("MATCH (n:Lock) SET n.value = 1").consume()
                waiter = CompletableFuture.runAsync { execute("MATCH (n:Lock) SET n.value = 2") }
                awaitBlockedTransaction()

                val statuses = scrape()
                    .filter { it.name == "neo4j_active_queries_by_status" }
                    .associate { it.labels["status"] to it.value }

                // The raw status is e.g. "Blocked by: [neo4j-transaction-13]", which would create a new series every time
                assertEquals(mapOf<String?, Double>("running" to 1.0, "blocked" to 1.0), statuses)
            } finally {
                holder.rollback()
            }
            waiter.get(10, TimeUnit.SECONDS)
        }
    }

    @Test
    fun `output is valid Prometheus text format`() {
        val response = get("/metrics")

        assertEquals("text/plain; version=0.0.4; charset=utf-8", response.headers().firstValue("Content-Type").get())
        val invalid = response.body().lines().filterNot { it.isBlank() || it.startsWith("#") || SAMPLE.matches(it) }
        assertEquals(emptyList(), invalid)

        val series = parse(response.body()).map { it.name to it.labels }
        assertEquals(series.toSet().size, series.size, "Duplicate series")
    }

    @Test
    fun `readiness probe reports a reachable database`() {
        assertEquals(200, get("/health/ready").statusCode())
    }

    private fun awaitBlockedTransaction() {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) {
            if (execute("SHOW TRANSACTIONS YIELD status RETURN status").any { it.startsWith("Blocked") }) return
            Thread.sleep(50)
        }
        error("No transaction got blocked within 10 seconds")
    }

    /** Runs a statement in the monitored database and returns the first column of each row. */
    private fun execute(cypher: String): List<String> =
        driver.session(SessionConfig.forDatabase("neo4j")).use { session ->
            session.run(cypher).list { it.get(0).asString() }
        }

    private fun get(path: String): HttpResponse<String> =
        httpClient.send(
            HttpRequest.newBuilder(URI.create(baseUrl + path)).build(),
            HttpResponse.BodyHandlers.ofString()
        )

    private fun scrape(): List<Sample> {
        val response = get("/metrics")
        assertEquals(200, response.statusCode())
        assertFalse(response.body().isBlank())
        return parse(response.body())
    }

    private fun parse(body: String): List<Sample> = body.lines().mapNotNull { line ->
        SAMPLE.matchEntire(line)?.let { match ->
            val (name, labels, value) = match.destructured
            Sample(name, LABEL.findAll(labels).associate { it.groupValues[1] to it.groupValues[2] }, value.toDouble())
        }
    }

    private fun List<Sample>.value(name: String, vararg labels: Pair<String, String>): Double? =
        singleOrNull { it.name == name && it.labels == mapOf(*labels) }?.value

    private data class Sample(val name: String, val labels: Map<String, String>, val value: Double)

    private companion object {
        const val PASSWORD = "integration-test-password"
        private const val LABEL_PATTERN = """[a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\]|\\[\\"n])*""""
        val LABEL = Regex("""([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\[\\"n])*)"""")
        val SAMPLE = Regex("""([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{((?:$LABEL_PATTERN,?)*)\})? (-?[0-9.]+(?:E-?[0-9]+)?)""")
    }
}
