package dev.przbetkier.collectors

import dev.przbetkier.prometheus.MetricSample
import dev.przbetkier.prometheus.MetricType
import org.neo4j.driver.Record
import org.neo4j.driver.Session
import org.neo4j.driver.TransactionConfig
import org.neo4j.driver.types.TypeSystem

class MetaStatsMetricsCollector : MetricCollector {

    override val name: String = "meta_stats"

    override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
        val metaResult = session.run("CALL apoc.meta.stats()", txConfig)
        if (!metaResult.hasNext()) return emptyList()
        return convertMetaStatsToPrometheus(metaResult.single())
    }

    internal fun convertMetaStatsToPrometheus(record: Record): List<MetricSample> {
        val metrics = mutableListOf<MetricSample>()

        record.keys().forEach { key ->
            val value = record.get(key)
            if (value.isNull) return@forEach

            when (key.lowercase()) {
                "nodecount" -> metrics.add(
                    MetricSample(
                        "neo4j_nodes_total",
                        MetricType.GAUGE,
                        "Total number of nodes in the database",
                        value.asLong()
                    )
                )

                "relcount" -> metrics.add(
                    MetricSample(
                        "neo4j_relationships_total",
                        MetricType.GAUGE,
                        "Total number of relationships in the database",
                        value.asLong()
                    )
                )

                "labelcount" -> metrics.add(
                    MetricSample(
                        "neo4j_labels_total",
                        MetricType.GAUGE,
                        "Total number of distinct labels",
                        value.asLong()
                    )
                )

                "reltypecount" -> metrics.add(
                    MetricSample(
                        "neo4j_relationship_types_total",
                        MetricType.GAUGE,
                        "Total number of distinct relationship types",
                        value.asLong()
                    )
                )

                "propertykeycount", "propertykeynamecount" -> metrics.add(
                    MetricSample(
                        "neo4j_property_keys_total",
                        MetricType.GAUGE,
                        "Total number of distinct property keys",
                        value.asLong()
                    )
                )

                "labels" -> {
                    if (value.hasType(TypeSystem.getDefault().MAP())) {
                        value.asMap().forEach { (labelName, count) ->
                            val numericCount = (count as? Number)?.toLong() ?: return@forEach
                            metrics.add(
                                MetricSample(
                                    name = "neo4j_nodes_by_label",
                                    type = MetricType.GAUGE,
                                    help = "Number of nodes per label",
                                    value = numericCount,
                                    labels = mapOf("label" to labelName)
                                )
                            )
                        }
                    }
                }

                "reltypescount" -> {
                    if (value.hasType(TypeSystem.getDefault().MAP())) {
                        value.asMap().forEach { (relType, count) ->
                            val numericCount = (count as? Number)?.toLong() ?: return@forEach
                            metrics.add(
                                MetricSample(
                                    name = "neo4j_relationships_by_type",
                                    type = MetricType.GAUGE,
                                    help = "Number of relationships per relationship type",
                                    value = numericCount,
                                    labels = mapOf("type" to relType)
                                )
                            )
                        }
                    }
                }
            }
        }

        return metrics
    }
}