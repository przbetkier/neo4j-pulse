package dev.przbetkier

import dev.przbetkier.collectors.ExporterTransactions
import dev.przbetkier.collectors.MetricCollector
import dev.przbetkier.prometheus.MetricSample
import dev.przbetkier.prometheus.MetricType
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.neo4j.driver.Driver
import org.neo4j.driver.Session
import org.neo4j.driver.TransactionConfig
import org.neo4j.driver.exceptions.ClientException
import org.neo4j.driver.exceptions.ServiceUnavailableException
import java.lang.reflect.Proxy
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class Neo4jMetricsCollectorTest {

    @Test
    fun `checkHealth returns healthy when driver connectivity succeeds`() = runBlocking {
        val callerThread = Thread.currentThread().name
        val workerThread = AtomicReference<String>()
        val driver = fakeDriver(
            onVerifyConnectivity = {
                workerThread.set(Thread.currentThread().name)
            }
        )

        val collector = Neo4jMetricsCollector(
            driver = driver,
            collectors = emptyList(),
            ioDispatcher = Dispatchers.IO
        )

        val status = collector.checkHealth()

        assertTrue(status.healthy)
        assertEquals("OK", status.message)
        assertTrue(status.durationSeconds >= 0.0)
        assertTrue(workerThread.get() != callerThread, "Expected verifyConnectivity to run on Dispatchers.IO")
    }

    @Test
    fun `checkHealth returns unhealthy when driver is unreachable`() = runBlocking {
        val driver = fakeDriver(
            onVerifyConnectivity = {
                throw ServiceUnavailableException("Connection refused")
            }
        )

        val collector = Neo4jMetricsCollector(
            driver = driver,
            collectors = emptyList()
        )

        val status = collector.checkHealth()

        assertFalse(status.healthy)
        assertContains(status.message, "Connection refused")
    }

    @Test
    fun `checkHealth times out and interrupts slow connectivity check`() = runBlocking {
        val driver = fakeDriver(
            onVerifyConnectivity = {
                Thread.sleep(2_000)
            }
        )

        val collector = Neo4jMetricsCollector(
            driver = driver,
            collectors = emptyList(),
            healthCheckTimeout = Duration.ofMillis(120)
        )

        val startNanos = System.nanoTime()
        val status = collector.checkHealth()
        val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)

        assertFalse(status.healthy)
        assertContains(status.message, "timed out")
        assertTrue(elapsedMillis < 1_000, "Expected health check to time out quickly, took ${elapsedMillis}ms")
    }

    @Test
    fun `collectMetrics reports neo4j_up 0 and skips collectors when database is unreachable`() = runBlocking {
        val collectorCalled = AtomicBoolean(false)
        val driver = fakeDriver(
            onVerifyConnectivity = {
                throw ServiceUnavailableException("Neo4j down")
            }
        )
        val metricCollector = object : MetricCollector {
            override val name: String = "jvm"
            override val databaseScoped: Boolean = false
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                collectorCalled.set(true)
                return listOf(MetricSample("jvm_threads_current", MetricType.GAUGE, "Threads", 5))
            }
        }

        val collector = Neo4jMetricsCollector(
            driver = driver,
            database = "analytics",
            collectors = listOf(metricCollector)
        )

        val output = collector.collectMetrics()

        assertFalse(collectorCalled.get(), "Collectors should not run when Neo4j is unreachable")
        assertContains(output, """neo4j_up{database="analytics"} 0""")
        assertContains(output, """neo4j_scrape_duration_seconds{database="analytics"} """)
        assertFalse(output.contains("neo4j_collector_scrape_success"))
    }

    @Test
    fun `collectMetrics isolates collector failures, attaches database label, and emits self-metrics`() = runBlocking {
        val driver = fakeDriver()
        val jvmCollector = object : MetricCollector {
            override val name: String = "jvm"
            override val databaseScoped: Boolean = false
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> = listOf(
                MetricSample("jvm_threads_current", MetricType.GAUGE, "Active threads", 42)
            )
        }
        val dbCollector = object : MetricCollector {
            override val name: String = "meta_stats"
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> = listOf(
                MetricSample("neo4j_nodes_total", MetricType.GAUGE, "Total nodes", 1234)
            )
        }
        val missingApocCollector = object : MetricCollector {
            override val name: String = "store"
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                throw ClientException(
                    "Neo.ClientError.Procedure.ProcedureNotFound",
                    "There is no procedure with the name `apoc.monitor.store`"
                )
            }
        }
        val failingCollector = object : MetricCollector {
            override val name: String = "queries"
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                throw IllegalStateException("Unexpected error")
            }
        }

        val collector = Neo4jMetricsCollector(
            driver = driver,
            database = "neo4j",
            collectors = listOf(jvmCollector, dbCollector, missingApocCollector, failingCollector)
        )

        val output = collector.collectMetrics()

        assertContains(output, "jvm_threads_current 42")
        assertContains(output, """neo4j_nodes_total{database="neo4j"} 1234""")
        assertContains(output, """neo4j_up{database="neo4j"} 1""")
        assertContains(output, """neo4j_scrape_duration_seconds{database="neo4j"} """)
        assertContains(output, """neo4j_collector_scrape_success{collector="jvm",database="neo4j"} 1""")
        assertContains(output, """neo4j_collector_scrape_success{collector="meta_stats",database="neo4j"} 1""")
        assertContains(output, """neo4j_collector_scrape_success{collector="store",database="neo4j"} 0""")
        assertContains(output, """neo4j_collector_scrape_success{collector="queries",database="neo4j"} 0""")
        assertContains(output, """neo4j_collector_scrape_duration_seconds{collector="jvm",database="neo4j"} """)
        assertContains(output, """neo4j_collector_scrape_duration_seconds{collector="store",database="neo4j"} """)
        assertEquals(
            1,
            output.lines().count { it.startsWith("# TYPE neo4j_collector_scrape_success") },
            "Prometheus # TYPE should appear only once per metric family"
        )
    }

    @Test
    fun `collectMetrics times out slow collector without failing healthy ones`() = runBlocking {
        val driver = fakeDriver()
        val fastCollector = object : MetricCollector {
            override val name: String = "fast"
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> =
                listOf(MetricSample("neo4j_fast_metric", MetricType.GAUGE, "Fast metric", 1))
        }
        val slowCollector = object : MetricCollector {
            override val name: String = "slow"
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                Thread.sleep(2_000)
                return listOf(MetricSample("neo4j_slow_metric", MetricType.GAUGE, "Slow metric", 1))
            }
        }

        val collector = Neo4jMetricsCollector(
            driver = driver,
            collectors = listOf(fastCollector, slowCollector),
            queryTimeout = Duration.ofMillis(150)
        )

        val startNanos = System.nanoTime()
        val output = collector.collectMetrics()
        val elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos)

        assertContains(output, """neo4j_fast_metric{database="neo4j"} 1""")
        assertFalse(output.contains("neo4j_slow_metric"))
        assertContains(output, """neo4j_up{database="neo4j"} 1""")
        assertContains(output, """neo4j_collector_scrape_success{collector="fast",database="neo4j"} 1""")
        assertContains(output, """neo4j_collector_scrape_success{collector="slow",database="neo4j"} 0""")
        assertTrue(elapsedMillis < 1_000, "Expected slow collector timeout to finish quickly, took ${elapsedMillis}ms")
    }

    @Test
    fun `collectMetrics runs collectors concurrently and passes transaction timeout and metadata`() = runBlocking {
        val driver = fakeDriver()
        val bothStarted = CountDownLatch(2)
        val expectedTimeout = Duration.ofSeconds(3)

        fun concurrentCollector(collectorName: String) = object : MetricCollector {
            override val name: String = collectorName
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                assertEquals(expectedTimeout, txConfig.timeout())
                assertEquals(ExporterTransactions.metadata, txConfig.metadata().mapValues { it.value.asObject() })
                bothStarted.countDown()
                val reached = bothStarted.await(1, TimeUnit.SECONDS)
                assertTrue(reached, "Expected collectors to execute in parallel on Dispatchers.IO")
                return listOf(MetricSample("neo4j_test_$collectorName", MetricType.GAUGE, "Test metric", 1))
            }
        }

        val collector = Neo4jMetricsCollector(
            driver = driver,
            collectors = listOf(concurrentCollector("first"), concurrentCollector("second")),
            queryTimeout = expectedTimeout
        )

        val output = collector.collectMetrics()

        assertContains(output, """neo4j_test_first{database="neo4j"} 1""")
        assertContains(output, """neo4j_test_second{database="neo4j"} 1""")
        assertContains(output, """neo4j_collector_scrape_success{collector="first",database="neo4j"} 1""")
        assertContains(output, """neo4j_collector_scrape_success{collector="second",database="neo4j"} 1""")
    }

    @Test
    fun `an exclusive collector never overlaps another collector`() = runBlocking {
        val first = AtomicBoolean(true)
        val secondStarted = CountDownLatch(1)

        fun collector(exclusive: Boolean) = object : MetricCollector {
            override val name = if (exclusive) "queries" else "store"
            override val requiresExclusiveAccess = exclusive

            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                if (first.getAndSet(false)) {
                    assertFalse(secondStarted.await(150, TimeUnit.MILLISECONDS), "Collectors overlapped")
                } else {
                    secondStarted.countDown()
                }
                return emptyList()
            }
        }

        val exporter = Neo4jMetricsCollector(fakeDriver(), collectors = listOf(collector(false), collector(true)))
        val output = exporter.collectMetrics()

        assertEquals(0L, secondStarted.count)
        assertContains(output, """neo4j_collector_scrape_success{collector="queries",database="neo4j"} 1""")
        assertContains(output, """neo4j_collector_scrape_success{collector="store",database="neo4j"} 1""")
    }

    @Test
    fun `exclusive collector does not overlap collectors from a concurrent scrape`() = runBlocking {
        val activeTotal = AtomicInteger(0)
        val activeExclusive = AtomicInteger(0)
        val overlapDetected = AtomicBoolean(false)

        fun trackingCollector(collectorName: String, exclusive: Boolean) = object : MetricCollector {
            override val name = collectorName
            override val requiresExclusiveAccess = exclusive

            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                val total = activeTotal.incrementAndGet()
                val excl = if (exclusive) activeExclusive.incrementAndGet() else activeExclusive.get()
                try {
                    if (exclusive && (total != 1 || excl != 1)) {
                        overlapDetected.set(true)
                    }
                    if (!exclusive && excl != 0) {
                        overlapDetected.set(true)
                    }
                    Thread.sleep(40)
                    if (exclusive && (activeTotal.get() != 1 || activeExclusive.get() != 1)) {
                        overlapDetected.set(true)
                    }
                    if (!exclusive && activeExclusive.get() != 0) {
                        overlapDetected.set(true)
                    }
                    return emptyList()
                } finally {
                    if (exclusive) activeExclusive.decrementAndGet()
                    activeTotal.decrementAndGet()
                }
            }
        }

        val exporter = Neo4jMetricsCollector(
            fakeDriver(),
            collectors = listOf(trackingCollector("store", false), trackingCollector("queries", true))
        )

        repeat(3) {
            val outputs = List(2) { async { exporter.collectMetrics() } }.awaitAll()
            outputs.forEach { output ->
                assertContains(output, """neo4j_collector_scrape_success{collector="queries",database="neo4j"} 1""")
                assertContains(output, """neo4j_collector_scrape_success{collector="store",database="neo4j"} 1""")
            }
        }

        assertFalse(overlapDetected.get(), "Exclusive collector overlapped with another collector during concurrent scrapes")
    }

    @Test
    fun `slow shared collector does not cause exclusive collector or healthy collectors to time out`() = runBlocking {
        val slowCollector = object : MetricCollector {
            override val name = "slow"
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                Thread.sleep(2_000)
                return emptyList()
            }
        }
        val fastCollector = object : MetricCollector {
            override val name = "fast"
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> = emptyList()
        }
        val exclusiveCollector = object : MetricCollector {
            override val name = "queries"
            override val requiresExclusiveAccess = true
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> = emptyList()
        }

        val exporter = Neo4jMetricsCollector(
            fakeDriver(),
            collectors = listOf(slowCollector, fastCollector, exclusiveCollector),
            queryTimeout = Duration.ofMillis(150)
        )

        val output = exporter.collectMetrics()

        assertContains(output, """neo4j_collector_scrape_success{collector="queries",database="neo4j"} 1""")
        assertContains(output, """neo4j_collector_scrape_success{collector="fast",database="neo4j"} 1""")
        assertContains(output, """neo4j_collector_scrape_success{collector="slow",database="neo4j"} 0""")

        val queriesDurationLine = output.lines().single {
            it.startsWith("""neo4j_collector_scrape_duration_seconds{collector="queries",database="neo4j"} """)
        }
        val queriesDuration = queriesDurationLine.substringAfterLast(' ').toDouble()
        assertTrue(queriesDuration < 0.1, "Expected queries duration < 0.1s, got ${queriesDuration}s")
    }

    @Test
    fun `slow exclusive collector does not cause shared collectors to time out`() = runBlocking {
        val slowExclusiveCollector = object : MetricCollector {
            override val name = "queries"
            override val requiresExclusiveAccess = true
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                Thread.sleep(2_000)
                return emptyList()
            }
        }
        val fastSharedCollector = object : MetricCollector {
            override val name = "store"
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> = emptyList()
        }

        val exporter = Neo4jMetricsCollector(
            fakeDriver(),
            collectors = listOf(slowExclusiveCollector, fastSharedCollector),
            queryTimeout = Duration.ofMillis(150)
        )

        val output = exporter.collectMetrics()

        assertContains(output, """neo4j_collector_scrape_success{collector="queries",database="neo4j"} 0""")
        assertContains(output, """neo4j_collector_scrape_success{collector="store",database="neo4j"} 1""")
    }

    @Test
    fun `collectMetrics reports neo4j_up 0 if all collectors fail with connection error`() = runBlocking {
        val driver = fakeDriver()
        val droppingCollector = object : MetricCollector {
            override val name: String = "jvm"
            override val databaseScoped: Boolean = false
            override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
                throw ServiceUnavailableException("Connection dropped mid-scrape")
            }
        }

        val collector = Neo4jMetricsCollector(
            driver = driver,
            collectors = listOf(droppingCollector)
        )

        val output = collector.collectMetrics()

        assertContains(output, """neo4j_up{database="neo4j"} 0""")
        assertContains(output, """neo4j_collector_scrape_success{collector="jvm",database="neo4j"} 0""")
    }

    private fun fakeDriver(onVerifyConnectivity: () -> Unit = {}): Driver {
        val fakeSession = Proxy.newProxyInstance(
            Session::class.java.classLoader,
            arrayOf(Session::class.java)
        ) { _, method, _ ->
            when (method.name) {
                "close" -> null
                "isOpen" -> true
                else -> throw UnsupportedOperationException("Unexpected Session method: ${method.name}")
            }
        } as Session

        return Proxy.newProxyInstance(
            Driver::class.java.classLoader,
            arrayOf(Driver::class.java)
        ) { _, method, _ ->
            when (method.name) {
                "verifyConnectivity" -> {
                    onVerifyConnectivity()
                    null
                }

                "session" -> fakeSession
                "close" -> null
                else -> throw UnsupportedOperationException("Unexpected Driver method: ${method.name}")
            }
        } as Driver
    }
}
