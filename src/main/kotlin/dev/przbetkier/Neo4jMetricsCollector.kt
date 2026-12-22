package dev.przbetkier

import dev.przbetkier.collectors.ExporterTransactions
import dev.przbetkier.collectors.JvmMetricsCollector
import dev.przbetkier.collectors.MetaStatsMetricsCollector
import dev.przbetkier.collectors.MetricCollector
import dev.przbetkier.collectors.QueriesMetricsCollector
import dev.przbetkier.collectors.StoreMetricsCollector
import dev.przbetkier.collectors.TransactionMetricsCollector
import dev.przbetkier.prometheus.MetricSample
import dev.przbetkier.prometheus.MetricType
import dev.przbetkier.prometheus.PrometheusFormatter
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.neo4j.driver.AuthTokens
import org.neo4j.driver.Config
import org.neo4j.driver.Driver
import org.neo4j.driver.GraphDatabase
import org.neo4j.driver.SessionConfig
import org.neo4j.driver.TransactionConfig
import org.neo4j.driver.exceptions.ClientException
import org.neo4j.driver.exceptions.ServiceUnavailableException
import org.slf4j.LoggerFactory
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.format.DateTimeFormatter
import java.util.concurrent.TimeUnit

data class HealthStatus(
    val healthy: Boolean,
    val message: String,
    val durationSeconds: Double
)

class Neo4jMetricsCollector(
    private val driver: Driver,
    private val database: String = "neo4j",
    private val collectors: List<MetricCollector> = defaultCollectors(),
    private val queryTimeout: Duration = DEFAULT_QUERY_TIMEOUT,
    private val healthCheckTimeout: Duration = DEFAULT_HEALTH_CHECK_TIMEOUT,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO
) {

    constructor(config: Neo4jConfig) : this(
        driver = createDriver(config),
        database = config.database
    )

    private val logger = LoggerFactory.getLogger(Neo4jMetricsCollector::class.java)

    // Neo4j can expose a transaction before its metadata is set. Give SHOW TRANSACTIONS
    // an exclusive snapshot while allowing all other collectors to run in parallel.
    private val collectorLock = CoroutineReadWriteLock()

    private class CoroutineReadWriteLock {
        private val turnstile = Mutex()
        private val roomEmpty = Mutex()
        private val counterMutex = Mutex()
        private var activeReaders = 0

        suspend fun <T> withReadLock(block: suspend () -> T): T {
            turnstile.withLock {}
            counterMutex.withLock {
                if (activeReaders == 0) {
                    roomEmpty.lock()
                }
                activeReaders++
            }
            return try {
                block()
            } finally {
                withContext(NonCancellable) {
                    counterMutex.withLock {
                        activeReaders--
                        if (activeReaders == 0) {
                            roomEmpty.unlock()
                        }
                    }
                }
            }
        }

        suspend fun <T> withWriteLock(block: suspend () -> T): T =
            turnstile.withLock {
                roomEmpty.withLock {
                    block()
                }
            }
    }

    private data class CollectorResult(
        val name: String,
        val metrics: List<MetricSample>,
        val success: Boolean,
        val durationSeconds: Double,
        val connectionError: Boolean = false
    )

    suspend fun checkHealth(): HealthStatus {
        val startNanos = System.nanoTime()
        return try {
            withTimeout(healthCheckTimeout.toMillis()) {
                try {
                    runInterruptible(ioDispatcher) {
                        driver.verifyConnectivity()
                    }
                } catch (e: Exception) {
                    ensureActive()
                    throw e
                }
            }
            HealthStatus(
                healthy = true,
                message = "OK",
                durationSeconds = elapsedSeconds(startNanos)
            )
        } catch (e: TimeoutCancellationException) {
            logger.warn("Neo4j health check timed out after {} ms", healthCheckTimeout.toMillis())
            HealthStatus(
                healthy = false,
                message = "Neo4j connectivity check timed out after ${healthCheckTimeout.toMillis()} ms",
                durationSeconds = elapsedSeconds(startNanos)
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.warn("Neo4j health check failed: {}", e.message)
            HealthStatus(
                healthy = false,
                message = "Neo4j unreachable: ${e.message}",
                durationSeconds = elapsedSeconds(startNanos)
            )
        }
    }

    suspend fun collectMetrics(): String {
        val scrapeStartNanos = System.nanoTime()
        val health = checkHealth()

        if (!health.healthy) {
            val totalDuration = elapsedSeconds(scrapeStartNanos)
            val exporterMetrics = buildExporterMetrics(
                neo4jUp = false,
                totalDurationSeconds = totalDuration,
                collectorResults = emptyList()
            )
            return buildPrometheusOutput(exporterMetrics)
        }

        val txConfig = TransactionConfig.builder()
            .withTimeout(queryTimeout)
            .withMetadata(ExporterTransactions.metadata)
            .build()

        val (exclusive, shared) = collectors.withIndex().partition { it.value.requiresExclusiveAccess }

        val exclusiveResults = exclusive.map { (index, collector) ->
            index to collectorLock.withWriteLock { collectSingle(collector, txConfig) }
        }

        val sharedResults = if (shared.isEmpty()) {
            emptyList()
        } else {
            collectorLock.withReadLock {
                coroutineScope {
                    shared.map { (index, collector) ->
                        async { index to collectSingle(collector, txConfig) }
                    }.awaitAll()
                }
            }
        }

        val collectorResults = (exclusiveResults + sharedResults)
            .sortedBy { it.first }
            .map { it.second }

        val allFailedWithConnectionError =
            collectorResults.isNotEmpty() && collectorResults.all { !it.success && it.connectionError }
        val neo4jUp = !allFailedWithConnectionError
        val totalDuration = elapsedSeconds(scrapeStartNanos)

        val collectedMetrics = collectorResults.flatMap { it.metrics }
        val exporterMetrics = buildExporterMetrics(
            neo4jUp = neo4jUp,
            totalDurationSeconds = totalDuration,
            collectorResults = collectorResults
        )

        return buildPrometheusOutput(collectedMetrics + exporterMetrics)
    }

    private suspend fun collectSingle(
        collector: MetricCollector,
        txConfig: TransactionConfig
    ): CollectorResult {
        val startNanos = System.nanoTime()
        return try {
            val collected = withTimeout(queryTimeout.toMillis()) {
                try {
                    runInterruptible(ioDispatcher) {
                        driver.session(SessionConfig.forDatabase(database)).use { session ->
                            collector.collect(session, txConfig)
                        }
                    }
                } catch (e: Exception) {
                    ensureActive()
                    throw e
                }
            }
            val labeled = if (collector.databaseScoped) {
                collected.map { it.withLabel("database", database) }
            } else {
                collected
            }
            CollectorResult(
                name = collector.name,
                metrics = labeled,
                success = true,
                durationSeconds = elapsedSeconds(startNanos)
            )
        } catch (e: TimeoutCancellationException) {
            logger.warn("Collector '{}' timed out after {} ms", collector.name, queryTimeout.toMillis())
            CollectorResult(
                name = collector.name,
                metrics = emptyList(),
                success = false,
                durationSeconds = elapsedSeconds(startNanos)
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: ClientException) {
            if (e.code() == PROCEDURE_NOT_FOUND_CODE) {
                logger.warn(
                    "Collector '{}' failed: procedure not found (APOC may not be available): {}",
                    collector.name,
                    e.message
                )
            } else {
                logger.error(
                    "Collector '{}' failed with Neo4j client error ({}): {}",
                    collector.name,
                    e.code(),
                    e.message
                )
            }
            CollectorResult(
                name = collector.name,
                metrics = emptyList(),
                success = false,
                durationSeconds = elapsedSeconds(startNanos)
            )
        } catch (e: ServiceUnavailableException) {
            logger.error("Collector '{}' failed due to Neo4j connection error: {}", collector.name, e.message)
            CollectorResult(
                name = collector.name,
                metrics = emptyList(),
                success = false,
                durationSeconds = elapsedSeconds(startNanos),
                connectionError = true
            )
        } catch (e: Exception) {
            logger.error("Collector '{}' failed: {}", collector.name, e.message, e)
            CollectorResult(
                name = collector.name,
                metrics = emptyList(),
                success = false,
                durationSeconds = elapsedSeconds(startNanos)
            )
        }
    }

    private fun buildExporterMetrics(
        neo4jUp: Boolean,
        totalDurationSeconds: Double,
        collectorResults: List<CollectorResult>
    ): List<MetricSample> {
        val metrics = mutableListOf<MetricSample>()
        val dbLabels = mapOf("database" to database)

        metrics.add(
            MetricSample(
                name = "neo4j_up",
                type = MetricType.GAUGE,
                help = "Whether the Neo4j instance is reachable (1 = up, 0 = down)",
                value = if (neo4jUp) 1 else 0,
                labels = dbLabels
            )
        )

        metrics.add(
            MetricSample(
                name = "neo4j_scrape_duration_seconds",
                type = MetricType.GAUGE,
                help = "Total duration of the Neo4j metrics scrape in seconds",
                value = totalDurationSeconds,
                labels = dbLabels
            )
        )

        collectorResults.forEach { result ->
            val collectorLabels = mapOf("collector" to result.name, "database" to database)
            metrics.add(
                MetricSample(
                    name = "neo4j_collector_scrape_success",
                    type = MetricType.GAUGE,
                    help = "Whether a specific metric collector succeeded (1 = success, 0 = failure)",
                    value = if (result.success) 1 else 0,
                    labels = collectorLabels
                )
            )
            metrics.add(
                MetricSample(
                    name = "neo4j_collector_scrape_duration_seconds",
                    type = MetricType.GAUGE,
                    help = "Duration of a specific metric collector scrape in seconds",
                    value = result.durationSeconds,
                    labels = collectorLabels
                )
            )
        }

        return metrics
    }

    private fun buildPrometheusOutput(metrics: List<MetricSample>): String {
        val timestamp = TIMESTAMP_FORMATTER.format(Instant.now())
        val header = listOf(
            "# JVM & Neo4j Metrics Export",
            "# Generated at: $timestamp",
            "# Source: JVM JMX + Neo4j APOC/DBMS via Cypher queries",
            ""
        )
        return PrometheusFormatter.format(metrics, header)
    }

    private fun elapsedSeconds(startNanos: Long): Double =
        (System.nanoTime() - startNanos) / 1_000_000_000.0

    fun close() {
        driver.close()
    }

    companion object {
        private const val PROCEDURE_NOT_FOUND_CODE = "Neo.ClientError.Procedure.ProcedureNotFound"

        val DEFAULT_CONNECTION_TIMEOUT: Duration = Duration.ofSeconds(5)
        val DEFAULT_CONNECTION_ACQUISITION_TIMEOUT: Duration = Duration.ofSeconds(5)
        val DEFAULT_QUERY_TIMEOUT: Duration = Duration.ofSeconds(5)
        val DEFAULT_HEALTH_CHECK_TIMEOUT: Duration = Duration.ofSeconds(3)

        private val TIMESTAMP_FORMATTER: DateTimeFormatter =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault())

        private fun defaultCollectors(): List<MetricCollector> = listOf(
            JvmMetricsCollector(),
            StoreMetricsCollector(),
            TransactionMetricsCollector(),
            QueriesMetricsCollector(),
            MetaStatsMetricsCollector()
        )

        private fun createDriver(config: Neo4jConfig): Driver {
            val driverConfig = Config.builder()
                .withConnectionTimeout(DEFAULT_CONNECTION_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                .withConnectionAcquisitionTimeout(
                    DEFAULT_CONNECTION_ACQUISITION_TIMEOUT.toMillis(),
                    TimeUnit.MILLISECONDS
                )
                .withMaxTransactionRetryTime(DEFAULT_QUERY_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                .build()

            return GraphDatabase.driver(
                config.uri,
                AuthTokens.basic(config.username, config.password),
                driverConfig
            )
        }
    }
}
