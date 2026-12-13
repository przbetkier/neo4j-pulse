package dev.przbetkier.collectors

import dev.przbetkier.prometheus.MetricSample
import dev.przbetkier.prometheus.MetricType
import org.neo4j.driver.Record
import org.neo4j.driver.Session
import org.neo4j.driver.TransactionConfig

class StoreMetricsCollector : MetricCollector {

    override val name: String = "store"

    override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
        val storeResult = session.run("CALL apoc.monitor.store()", txConfig)
        if (!storeResult.hasNext()) return emptyList()
        return convertStoreMetricsToPrometheus(storeResult.single())
    }

    internal fun convertStoreMetricsToPrometheus(record: Record): List<MetricSample> {
        val metrics = mutableListOf<MetricSample>()

        record.keys().forEach { key ->
            val value = record.get(key)
            if (value.isNull) return@forEach

            when (key.lowercase()) {
                "nodestoresize" -> metrics.add(
                    MetricSample(
                        "neo4j_store_node_store_size_bytes",
                        MetricType.GAUGE,
                        "Size of the node store file in bytes",
                        value.asLong()
                    )
                )

                "relationshipstoresize", "relstoresize" -> metrics.add(
                    MetricSample(
                        "neo4j_store_relationship_store_size_bytes",
                        MetricType.GAUGE,
                        "Size of the relationship store file in bytes",
                        value.asLong()
                    )
                )

                "propertystoresize", "propstoresize" -> metrics.add(
                    MetricSample(
                        "neo4j_store_property_store_size_bytes",
                        MetricType.GAUGE,
                        "Size of the property store file in bytes",
                        value.asLong()
                    )
                )

                "stringstoresize" -> metrics.add(
                    MetricSample(
                        "neo4j_store_string_store_size_bytes",
                        MetricType.GAUGE,
                        "Size of the string store file in bytes",
                        value.asLong()
                    )
                )

                "arraystoresize" -> metrics.add(
                    MetricSample(
                        "neo4j_store_array_store_size_bytes",
                        MetricType.GAUGE,
                        "Size of the array store file in bytes",
                        value.asLong()
                    )
                )

                "totalstoresize" -> metrics.add(
                    MetricSample(
                        "neo4j_store_total_size_bytes",
                        MetricType.GAUGE,
                        "Total size of all store files in bytes",
                        value.asLong()
                    )
                )

                "logsize" -> metrics.add(
                    MetricSample(
                        "neo4j_store_log_size_bytes",
                        MetricType.GAUGE,
                        "Size of transaction log files in bytes",
                        value.asLong()
                    )
                )
            }
        }

        return metrics
    }
}