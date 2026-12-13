package dev.przbetkier

import io.ktor.http.ContentType
import io.ktor.http.ContentType.Text
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.Application
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.response.respondText
import io.ktor.server.routing.RoutingContext
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import org.slf4j.LoggerFactory
import org.yaml.snakeyaml.Yaml
import java.io.File

private val logger = LoggerFactory.getLogger(Neo4jConfig::class.java)
private val PROMETHEUS_CONTENT_TYPE = ContentType.parse("text/plain; version=0.0.4; charset=utf-8")

data class Neo4jConfig(
    val uri: String,
    val username: String,
    val password: String,
    val database: String = "neo4j"
)

fun loadConfig(): Neo4jConfig {
    // First try to load from environment variables
    val envUri = System.getenv("NEO4J_URI")
    val envUsername = System.getenv("NEO4J_USERNAME")
    val envPassword = System.getenv("NEO4J_PASSWORD")
    val envDatabase = System.getenv("NEO4J_DATABASE")

    if (!envUri.isNullOrBlank() && !envUsername.isNullOrBlank() && !envPassword.isNullOrBlank()) {
        logger.info("Using configuration from environment variables")
        return Neo4jConfig(
            uri = envUri,
            username = envUsername,
            password = envPassword,
            database = envDatabase ?: "neo4j"
        )
    }

    val configFile = File("config.yml")
    if (!configFile.exists()) {
        // Create default config file
        val defaultConfig = """
            neo4j:
              uri: bolt://localhost:7687
              username: neo4j
              password: password
              database: neo4j
        """.trimIndent()

        configFile.writeText(defaultConfig)
        logger.warn("Created default config.yml file. Please update it with your Neo4j connection details.")
    }

    val yaml = Yaml()
    val config = yaml.load<Map<String, Map<String, String>>>(configFile.readText())
    val neo4jConfig = config["neo4j"]

    return Neo4jConfig(
        uri = neo4jConfig?.get("uri") ?: "bolt://localhost:7687",
        username = neo4jConfig?.get("username") ?: "neo4j",
        password = neo4jConfig?.get("password") ?: "password",
        database = neo4jConfig?.get("database") ?: "neo4j"
    )
}

internal fun Application.configureRoutes(collector: Neo4jMetricsCollector) {
    val routeLogger = LoggerFactory.getLogger(Neo4jPulseRunner::class.java)

    suspend fun RoutingContext.respondHealthCheck() {
        val health = collector.checkHealth()
        if (health.healthy) {
            call.respondText("OK", Text.Plain, HttpStatusCode.OK)
        } else {
            call.respondText("UNHEALTHY: ${health.message}", Text.Plain, HttpStatusCode.ServiceUnavailable)
        }
    }

    suspend fun RoutingContext.respondMetrics() {
        try {
            val metrics = collector.collectMetrics()
            call.respondText(metrics, PROMETHEUS_CONTENT_TYPE)
        } catch (e: Exception) {
            routeLogger.error("Unexpected error collecting metrics: ${e.message}", e)
            call.respondText(
                "Error collecting metrics: ${e.message}",
                Text.Plain,
                HttpStatusCode.InternalServerError
            )
        }
    }

    routing {
        get("/") {
            respondMetrics()
        }

        get("/metrics") {
            respondMetrics()
        }

        get("/info") {
            call.respondText(
                """
                    Neo4j Community Edition Metrics Exporter

                    Available endpoints:
                    - GET /metrics - Prometheus format metrics (also available at GET /)
                    - GET /health - Readiness health check (verifies Neo4j connectivity)
                    - GET /health/live - Liveness probe
                    - GET /health/ready - Readiness probe (verifies Neo4j connectivity)

                    Configuration: config.yml or environment variables
                    Port: 4242
                """.trimIndent(),
                Text.Plain
            )
        }

        get("/health") {
            respondHealthCheck()
        }

        get("/health/live") {
            call.respondText("OK", Text.Plain, HttpStatusCode.OK)
        }

        get("/health/ready") {
            respondHealthCheck()
        }
    }
}

open class Neo4jPulseRunner {

    companion object {
        private val logger = LoggerFactory.getLogger(Neo4jPulseRunner::class.java)

        @JvmStatic
        fun main(args: Array<String>) {
            logger.info("\u001B[34m Neo4j Pulse - Metric Exporter for Neo4j \u001B[0m")

            val config = loadConfig()
            val collector = Neo4jMetricsCollector(config)

            val server = embeddedServer(Netty, port = 4242) {
                configureRoutes(collector)
            }

            Runtime.getRuntime().addShutdownHook(Thread {
                logger.info("Shutting down...")
                server.stop(1000, 2000)
                collector.close()
            })

            logger.info("Server starting on port 4242")
            logger.info("Metrics endpoint: http://localhost:4242/metrics (alias: /)")
            logger.info("Info endpoint: http://localhost:4242/info")
            logger.info("Health check: http://localhost:4242/health")
            logger.info("Liveness probe: http://localhost:4242/health/live")
            logger.info("Readiness probe: http://localhost:4242/health/ready")

            server.start(wait = true)
        }
    }
}
