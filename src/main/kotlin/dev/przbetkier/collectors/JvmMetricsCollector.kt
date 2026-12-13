package dev.przbetkier.collectors

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import dev.przbetkier.prometheus.MetricSample
import dev.przbetkier.prometheus.MetricType
import dev.przbetkier.prometheus.PrometheusFormatter
import org.neo4j.driver.Session
import org.neo4j.driver.TransactionConfig
import org.slf4j.LoggerFactory
import javax.management.ObjectName

class JvmMetricsCollector : MetricCollector {

    override val name: String = "jvm"
    override val databaseScoped: Boolean = false

    private val logger = LoggerFactory.getLogger(JvmMetricsCollector::class.java)
    private val objectMapper = ObjectMapper().registerKotlinModule()

    private data class ParsedMBean(
        val type: String,
        val name: String?
    )

    override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
        val metrics = mutableListOf<MetricSample>()
        val jvmResult = session.run(
            "CALL dbms.queryJmx(\"java.lang:*\") YIELD name, attributes RETURN name, attributes",
            txConfig
        )
        while (jvmResult.hasNext()) {
            val record = jvmResult.next()
            val metricName = record.get("name").asString()
            val attributesMap = record.get("attributes").asMap()

            try {
                val attributes = objectMapper.valueToTree<JsonNode>(attributesMap)
                metrics.addAll(convertJvmMetricsToPrometheus(metricName, attributes))
            } catch (e: Exception) {
                logger.error("Error processing JVM metric $metricName: ${e.message}")
            }
        }
        return metrics.toList()
    }

    internal fun convertJvmMetricsToPrometheus(mbeanName: String, attributes: JsonNode): List<MetricSample> {
        val metrics = mutableListOf<MetricSample>()
        val mbean = parseMBeanName(mbeanName)

        attributes.properties().forEach { (key, value) ->
            val metricValue = value.get("value")
            if (metricValue == null || metricValue.isNull) return@forEach

            val description = value.get("description")?.asText()?.takeIf { it.isNotBlank() } ?: "JVM metric"

            when {
                // Threading metrics
                mbean.type == "Threading" && key == "ThreadCount" -> {
                    metrics.add(MetricSample("jvm_threads_current", MetricType.GAUGE, description, metricValue.asLong()))
                }

                mbean.type == "Threading" && key == "DaemonThreadCount" -> {
                    metrics.add(MetricSample("jvm_threads_daemon", MetricType.GAUGE, description, metricValue.asLong()))
                }

                mbean.type == "Threading" && key == "PeakThreadCount" -> {
                    metrics.add(MetricSample("jvm_threads_peak", MetricType.GAUGE, description, metricValue.asLong()))
                }

                mbean.type == "Threading" && key == "TotalStartedThreadCount" -> {
                    metrics.add(MetricSample("jvm_threads_started_total", MetricType.COUNTER, description, metricValue.asLong()))
                }

                mbean.type == "Threading" && key == "CurrentThreadAllocatedBytes" -> {
                    metrics.add(
                        MetricSample(
                            "jvm_threads_current_allocated_bytes",
                            MetricType.GAUGE,
                            description,
                            metricValue.asLong()
                        )
                    )
                }

                // Memory metrics (Heap / NonHeap)
                mbean.type == "Memory" && (key == "HeapMemoryUsage" || key == "NonHeapMemoryUsage") -> {
                    val area = if (key == "HeapMemoryUsage") "heap" else "nonheap"
                    metrics.addAll(
                        extractCompositeMemoryMetrics(
                            metricPrefix = "jvm_memory_bytes",
                            labels = mapOf("area" to area),
                            metricValue = metricValue
                        )
                    )
                }

                // MemoryPool usage metrics
                mbean.type == "MemoryPool" && key == "Usage" -> {
                    val labels = mbean.name?.let { mapOf("pool" to it) } ?: emptyMap()
                    metrics.addAll(
                        extractCompositeMemoryMetrics(
                            metricPrefix = "jvm_memory_pool_bytes",
                            labels = labels,
                            metricValue = metricValue
                        )
                    )
                }

                // GC metrics
                mbean.type == "GarbageCollector" && key == "CollectionCount" -> {
                    val labels = mbean.name?.let { mapOf("gc" to it) } ?: emptyMap()
                    metrics.add(
                        MetricSample(
                            name = "jvm_gc_collection_count_total",
                            type = MetricType.COUNTER,
                            help = description,
                            value = metricValue.asLong(),
                            labels = labels
                        )
                    )
                }

                mbean.type == "GarbageCollector" && key == "CollectionTime" -> {
                    val labels = mbean.name?.let { mapOf("gc" to it) } ?: emptyMap()
                    metrics.add(
                        MetricSample(
                            name = "jvm_gc_collection_seconds_total",
                            type = MetricType.COUNTER,
                            help = "Approximate accumulated garbage collection elapsed time in seconds",
                            value = metricValue.asLong() / 1000.0,
                            labels = labels
                        )
                    )
                }

                // Runtime metrics
                mbean.type == "Runtime" && key == "Uptime" -> {
                    metrics.add(
                        MetricSample(
                            name = "jvm_runtime_uptime_seconds",
                            type = MetricType.GAUGE,
                            help = "Uptime of the JVM in seconds",
                            value = metricValue.asLong() / 1000.0
                        )
                    )
                }

                mbean.type == "Runtime" && key == "StartTime" -> {
                    metrics.add(
                        MetricSample(
                            name = "jvm_runtime_start_time_seconds",
                            type = MetricType.GAUGE,
                            help = "Start time of the JVM since unix epoch in seconds",
                            value = metricValue.asLong() / 1000.0
                        )
                    )
                }

                // Operating System metrics
                mbean.type == "OperatingSystem" && key == "ProcessCpuLoad" -> {
                    val cpuLoad = metricValue.asDouble()
                    if (cpuLoad >= 0.0) {
                        metrics.add(MetricSample("jvm_os_process_cpu_load", MetricType.GAUGE, description, cpuLoad))
                    }
                }

                mbean.type == "OperatingSystem" && (key == "SystemCpuLoad" || key == "CpuLoad") -> {
                    val cpuLoad = metricValue.asDouble()
                    if (cpuLoad >= 0.0) {
                        metrics.add(MetricSample("jvm_os_system_cpu_load", MetricType.GAUGE, description, cpuLoad))
                    }
                }

                mbean.type == "OperatingSystem" && key == "AvailableProcessors" -> {
                    metrics.add(MetricSample("jvm_os_available_processors", MetricType.GAUGE, description, metricValue.asLong()))
                }

                mbean.type == "OperatingSystem" && (key == "TotalPhysicalMemorySize" || key == "TotalMemorySize") -> {
                    metrics.add(
                        MetricSample("jvm_os_physical_memory_bytes", MetricType.GAUGE, description, metricValue.asLong())
                    )
                }

                mbean.type == "OperatingSystem" && (key == "FreePhysicalMemorySize" || key == "FreeMemorySize") -> {
                    metrics.add(
                        MetricSample("jvm_os_free_physical_memory_bytes", MetricType.GAUGE, description, metricValue.asLong())
                    )
                }

                mbean.type == "OperatingSystem" && key == "CommittedVirtualMemorySize" -> {
                    metrics.add(
                        MetricSample(
                            "jvm_os_committed_virtual_memory_bytes",
                            MetricType.GAUGE,
                            description,
                            metricValue.asLong()
                        )
                    )
                }

                mbean.type == "OperatingSystem" && key == "OpenFileDescriptorCount" -> {
                    metrics.add(
                        MetricSample("jvm_os_open_file_descriptors", MetricType.GAUGE, description, metricValue.asLong())
                    )
                }

                mbean.type == "OperatingSystem" && key == "MaxFileDescriptorCount" -> {
                    metrics.add(
                        MetricSample("jvm_os_max_file_descriptors", MetricType.GAUGE, description, metricValue.asLong())
                    )
                }

                // ClassLoading metrics
                mbean.type == "ClassLoading" && key == "LoadedClassCount" -> {
                    metrics.add(
                        MetricSample("jvm_classes_currently_loaded", MetricType.GAUGE, description, metricValue.asLong())
                    )
                }

                mbean.type == "ClassLoading" && key == "TotalLoadedClassCount" -> {
                    metrics.add(
                        MetricSample("jvm_classes_loaded_total", MetricType.COUNTER, description, metricValue.asLong())
                    )
                }

                mbean.type == "ClassLoading" && key == "UnloadedClassCount" -> {
                    metrics.add(
                        MetricSample("jvm_classes_unloaded_total", MetricType.COUNTER, description, metricValue.asLong())
                    )
                }

                // Generic numeric attributes fallback
                metricValue.isNumber -> {
                    val typeSegment = PrometheusFormatter.camelCaseToSnakeCase(mbean.type)
                    val attrSegment = PrometheusFormatter.camelCaseToSnakeCase(key)
                    val fullName = "jvm_${typeSegment}_$attrSegment"
                    val labels = mbean.name?.let { mapOf("name" to it) } ?: emptyMap()
                    val metricType = inferMetricType(key)
                    val numberValue: Number =
                        if (metricValue.isIntegralNumber) metricValue.asLong() else metricValue.asDouble()

                    metrics.add(
                        MetricSample(
                            name = fullName,
                            type = metricType,
                            help = description,
                            value = numberValue,
                            labels = labels
                        )
                    )
                }
            }
        }

        return metrics
    }

    private fun extractCompositeMemoryMetrics(
        metricPrefix: String,
        labels: Map<String, String>,
        metricValue: JsonNode
    ): List<MetricSample> {
        if (!metricValue.isObject) return emptyList()
        val properties = metricValue.get("properties") ?: metricValue
        if (!properties.isObject) return emptyList()

        val result = mutableListOf<MetricSample>()
        properties.properties().forEach { (subKey, subValue) ->
            if (!subValue.isNumber) return@forEach
            val amount = subValue.asLong()
            when (subKey.lowercase()) {
                "used" -> result.add(
                    MetricSample("${metricPrefix}_used", MetricType.GAUGE, "Memory used in bytes", amount, labels)
                )

                "committed" -> result.add(
                    MetricSample(
                        "${metricPrefix}_committed",
                        MetricType.GAUGE,
                        "Memory committed in bytes",
                        amount,
                        labels
                    )
                )

                "max" -> if (amount > 0) {
                    result.add(
                        MetricSample("${metricPrefix}_max", MetricType.GAUGE, "Maximum memory in bytes", amount, labels)
                    )
                }

                "init" -> if (amount >= 0) {
                    result.add(
                        MetricSample("${metricPrefix}_init", MetricType.GAUGE, "Initial memory in bytes", amount, labels)
                    )
                }
            }
        }
        return result
    }

    private fun parseMBeanName(mbeanName: String): ParsedMBean {
        return try {
            val objectName = ObjectName(mbeanName)
            val type = objectName.getKeyProperty("type") ?: mbeanName.substringAfter(":", mbeanName)
            val name = objectName.getKeyProperty("name")
            ParsedMBean(type = type, name = name)
        } catch (_: Exception) {
            ParsedMBean(type = mbeanName.substringAfter(":", mbeanName), name = null)
        }
    }

    private fun inferMetricType(attributeKey: String): MetricType {
        val isGaugeIndicator = attributeKey.contains("Current") ||
            attributeKey.contains("Peak") ||
            attributeKey.contains("Available") ||
            attributeKey.contains("Free") ||
            attributeKey.contains("Max") ||
            attributeKey.contains("Used") ||
            attributeKey.contains("Start") ||
            attributeKey.contains("Up")
        if (isGaugeIndicator) return MetricType.GAUGE

        val isCounterIndicator = attributeKey.contains("Total") ||
            attributeKey.contains("Count") ||
            attributeKey.contains("Time")
        return if (isCounterIndicator) MetricType.COUNTER else MetricType.GAUGE
    }
}