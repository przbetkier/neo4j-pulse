package dev.przbetkier.collectors

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import dev.przbetkier.prometheus.MetricType
import dev.przbetkier.prometheus.PrometheusFormatter
import org.neo4j.driver.Record
import org.neo4j.driver.Value
import org.neo4j.driver.Values
import java.lang.reflect.Proxy
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class CollectorsTest {

    private val objectMapper = ObjectMapper().registerKotlinModule()

    @Test
    fun `JvmMetricsCollector emits labeled GC, Memory, MemoryPool, OS and snake_case generic metrics`() {
        val collector = JvmMetricsCollector()

        val gcYoungAttrs = objectMapper.valueToTree<com.fasterxml.jackson.databind.JsonNode>(
            mapOf(
                "CollectionCount" to mapOf("value" to 15L, "description" to "Total collections\nper GC"),
                "CollectionTime" to mapOf("value" to 1250L, "description" to "GC time")
            )
        )
        val gcOldAttrs = objectMapper.valueToTree<com.fasterxml.jackson.databind.JsonNode>(
            mapOf(
                "CollectionCount" to mapOf("value" to 2L, "description" to "Total collections"),
                "CollectionTime" to mapOf("value" to 500L, "description" to "GC time")
            )
        )
        val memoryAttrs = objectMapper.valueToTree<com.fasterxml.jackson.databind.JsonNode>(
            mapOf(
                "HeapMemoryUsage" to mapOf(
                    "value" to mapOf(
                        "properties" to mapOf("used" to 100L, "committed" to 200L, "max" to 500L, "init" to 64L)
                    )
                ),
                "NonHeapMemoryUsage" to mapOf(
                    "value" to mapOf(
                        "properties" to mapOf("used" to 50L, "committed" to 80L, "max" to -1L, "init" to 16L)
                    )
                )
            )
        )
        val poolAttrs = objectMapper.valueToTree<com.fasterxml.jackson.databind.JsonNode>(
            mapOf(
                "Usage" to mapOf(
                    "value" to mapOf(
                        "properties" to mapOf("used" to 40L, "committed" to 60L, "max" to 128L)
                    )
                )
            )
        )
        val osAttrs = objectMapper.valueToTree<com.fasterxml.jackson.databind.JsonNode>(
            mapOf(
                "ProcessCpuLoad" to mapOf("value" to 0.25, "description" to "Process CPU"),
                "SystemCpuLoad" to mapOf("value" to -1.0, "description" to "Unavailable CPU"),
                "CpuLoad" to mapOf("value" to 0.5, "description" to "System CPU"),
                "TotalPhysicalMemorySize" to mapOf("value" to 16_000L, "description" to "Physical memory"),
                "TotalMemorySize" to mapOf("value" to 16_000L, "description" to "Physical memory alias"),
                "NullAttribute" to mapOf("value" to null, "description" to "Null value")
            )
        )
        val bufferPoolAttrs = objectMapper.valueToTree<com.fasterxml.jackson.databind.JsonNode>(
            mapOf(
                "MemoryUsed" to mapOf("value" to 4096L, "description" to "Direct buffer memory used")
            )
        )

        val allSamples = buildList {
            addAll(collector.convertJvmMetricsToPrometheus("java.lang:type=GarbageCollector,name=G1 Young Generation", gcYoungAttrs))
            addAll(collector.convertJvmMetricsToPrometheus("java.lang:name=G1 Old Generation,type=GarbageCollector", gcOldAttrs))
            addAll(collector.convertJvmMetricsToPrometheus("java.lang:type=Memory", memoryAttrs))
            addAll(collector.convertJvmMetricsToPrometheus("java.lang:type=MemoryPool,name=G1 Eden Space", poolAttrs))
            addAll(collector.convertJvmMetricsToPrometheus("java.lang:type=OperatingSystem", osAttrs))
            addAll(collector.convertJvmMetricsToPrometheus("java.lang:type=BufferPool,name=direct", bufferPoolAttrs))
        }

        val output = PrometheusFormatter.format(allSamples)

        // GC metrics grouped into single family with gc label and seconds conversion
        assertEquals(1, output.lines().count { it.startsWith("# TYPE jvm_gc_collection_count_total counter") })
        assertContains(output, """# HELP jvm_gc_collection_count_total Total collections\nper GC""")
        assertContains(output, """jvm_gc_collection_count_total{gc="G1 Young Generation"} 15""")
        assertContains(output, """jvm_gc_collection_count_total{gc="G1 Old Generation"} 2""")
        assertContains(output, """jvm_gc_collection_seconds_total{gc="G1 Young Generation"} 1.25""")
        assertContains(output, """jvm_gc_collection_seconds_total{gc="G1 Old Generation"} 0.5""")

        // Memory metrics with area label, skipping max = -1
        assertContains(output, """jvm_memory_bytes_used{area="heap"} 100""")
        assertContains(output, """jvm_memory_bytes_max{area="heap"} 500""")
        assertContains(output, """jvm_memory_bytes_used{area="nonheap"} 50""")
        assertFalse(output.contains("""jvm_memory_bytes_max{area="nonheap"}"""))

        // MemoryPool usage with pool label
        assertContains(output, """jvm_memory_pool_bytes_used{pool="G1 Eden Space"} 40""")
        assertContains(output, """jvm_memory_pool_bytes_max{pool="G1 Eden Space"} 128""")

        // OS metrics: skips negative CPU load, deduplicates aliases
        assertContains(output, "jvm_os_process_cpu_load 0.25")
        assertContains(output, "jvm_os_system_cpu_load 0.5")
        assertEquals(1, output.lines().count { it.startsWith("jvm_os_physical_memory_bytes ") })

        // Generic camelCase -> snake_case fix + name label
        assertContains(output, """jvm_buffer_pool_memory_used{name="direct"} 4096""")
    }

    @Test
    fun `TransactionMetricsCollector maps all apoc monitor tx columns`() {
        val collector = TransactionMetricsCollector()
        val record = fakeRecord(
            mapOf(
                "rolledBackTx" to Values.value(3L),
                "currentOpenedTx" to Values.value(5L),
                "peakTx" to Values.value(12L),
                "totalOpenedTx" to Values.value(100L),
                "totalTx" to Values.value(97L),
                "lastTxId" to Values.value(999L)
            )
        )

        val samples = collector.convertTxMetricsToPrometheus(record).associateBy { it.name }

        assertEquals(3L, samples["neo4j_transactions_rolled_back_total"]?.value)
        assertEquals(MetricType.COUNTER, samples["neo4j_transactions_rolled_back_total"]?.type)
        assertEquals(5L, samples["neo4j_transactions_active"]?.value)
        assertEquals(12L, samples["neo4j_transactions_peak_active"]?.value)
        assertEquals(100L, samples["neo4j_transactions_opened_total"]?.value)
        assertEquals(MetricType.COUNTER, samples["neo4j_transactions_opened_total"]?.type)
        assertEquals(97L, samples["neo4j_transactions_committed_total"]?.value)
        assertEquals(MetricType.COUNTER, samples["neo4j_transactions_committed_total"]?.type)
        assertEquals(999L, samples["neo4j_transactions_last_id"]?.value)
    }

    @Test
    fun `MetaStatsMetricsCollector maps Neo4j 5 propertyKeyCount and per-label and per-relType counts`() {
        val collector = MetaStatsMetricsCollector()
        val record = fakeRecord(
            mapOf(
                "nodeCount" to Values.value(1500L),
                "relCount" to Values.value(3200L),
                "labelCount" to Values.value(2L),
                "relTypeCount" to Values.value(1L),
                "propertyKeyCount" to Values.value(14L),
                "labels" to Values.value(mapOf("Person" to 1000L, "Movie" to 500L)),
                "relTypesCount" to Values.value(mapOf("ACTED_IN" to 3200L))
            )
        )

        val output = PrometheusFormatter.format(collector.convertMetaStatsToPrometheus(record))

        assertContains(output, "neo4j_nodes_total 1500")
        assertContains(output, "neo4j_relationships_total 3200")
        assertContains(output, "neo4j_labels_total 2")
        assertContains(output, "neo4j_relationship_types_total 1")
        assertContains(output, "neo4j_property_keys_total 14")
        assertContains(output, """neo4j_nodes_by_label{label="Person"} 1000""")
        assertContains(output, """neo4j_nodes_by_label{label="Movie"} 500""")
        assertContains(output, """neo4j_relationships_by_type{type="ACTED_IN"} 3200""")
    }

    @Test
    fun `QueriesMetricsCollector emits total, status breakdown, and max elapsed seconds`() {
        val collector = QueriesMetricsCollector()
        val records = listOf(
            fakeRecord(
                mapOf(
                    "status" to Values.value("Running"),
                    "elapsedTime" to Values.isoDuration(0, 0, 1, 500_000_000)
                )
            ),
            fakeRecord(
                mapOf(
                    "status" to Values.value("Blocked by: [neo4j-transaction-13]"),
                    "elapsedTime" to Values.isoDuration(0, 0, 4, 250_000_000)
                )
            ),
            fakeRecord(
                mapOf(
                    "status" to Values.value("Running"),
                    "elapsedTime" to Values.isoDuration(0, 0, 0, 100_000_000)
                )
            )
        )

        val output = PrometheusFormatter.format(collector.convertQueriesMetricsToPrometheus(records))

        assertContains(output, "neo4j_active_queries_total 3")
        assertContains(output, """neo4j_active_queries_by_status{status="running"} 2""")
        assertContains(output, """neo4j_active_queries_by_status{status="blocked"} 1""")
        assertContains(output, "neo4j_active_queries_max_elapsed_seconds 4.25")
    }

    @Test
    fun `QueriesMetricsCollector ignores other databases and the exporter's own transactions`() {
        fun transaction(database: Value, metaData: Value) = fakeRecord(
            mapOf("database" to database, "metaData" to metaData)
        )
        val clientTransaction = transaction(Values.value("neo4j"), Values.value(mapOf("app" to "cypher-shell")))
        val untaggedTransaction = transaction(Values.value("neo4j"), Values.value(emptyMap<String, Any>()))
        val nullMetadataTransaction = transaction(Values.value("neo4j"), Values.NULL)
        val records = listOf(
            clientTransaction,
            untaggedTransaction,
            nullMetadataTransaction,
            transaction(Values.value("neo4j"), Values.value(ExporterTransactions.metadata)),
            transaction(Values.value("system"), Values.value(emptyMap<String, Any>())),
            transaction(Values.NULL, Values.value(emptyMap<String, Any>()))
        )

        val selected = QueriesMetricsCollector().selectMonitoredTransactions(records, "neo4j")

        assertEquals(3, selected.size)
        assertTrue(selected[0] === clientTransaction)
        assertTrue(selected[1] === untaggedTransaction)
        assertTrue(selected[2] === nullMetadataTransaction)
    }

    @Test
    fun `StoreMetricsCollector maps store sizes and skips null values`() {
        val collector = StoreMetricsCollector()
        val record = fakeRecord(
            mapOf(
                "nodeStoreSize" to Values.value(1024L),
                "relStoreSize" to Values.value(2048L),
                "totalStoreSize" to Values.value(4096L),
                "logSize" to Values.NULL
            )
        )

        val output = PrometheusFormatter.format(collector.convertStoreMetricsToPrometheus(record))

        assertContains(output, "neo4j_store_node_store_size_bytes 1024")
        assertContains(output, "neo4j_store_relationship_store_size_bytes 2048")
        assertContains(output, "neo4j_store_total_size_bytes 4096")
        assertFalse(output.contains("neo4j_store_log_size_bytes"))
    }

    private fun fakeRecord(values: Map<String, Value>): Record {
        return Proxy.newProxyInstance(
            Record::class.java.classLoader,
            arrayOf(Record::class.java)
        ) { _, method, args ->
            when (method.name) {
                "keys" -> values.keys.toList()
                "containsKey" -> values.containsKey(args[0] as String)
                "get" -> values[args[0] as String] ?: Values.NULL
                else -> throw UnsupportedOperationException("Unexpected Record method: ${method.name}")
            }
        } as Record
    }
}
