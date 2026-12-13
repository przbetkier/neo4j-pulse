package dev.przbetkier.collectors

import dev.przbetkier.prometheus.MetricSample
import dev.przbetkier.prometheus.MetricType
import org.neo4j.driver.Record
import org.neo4j.driver.Session
import org.neo4j.driver.TransactionConfig

class TransactionMetricsCollector : MetricCollector {

    override val name: String = "transactions"

    override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
        val txResult = session.run("CALL apoc.monitor.tx()", txConfig)
        if (!txResult.hasNext()) return emptyList()
        return convertTxMetricsToPrometheus(txResult.single())
    }

    internal fun convertTxMetricsToPrometheus(record: Record): List<MetricSample> {
        val metrics = mutableListOf<MetricSample>()

        record.keys().forEach { key ->
            val value = record.get(key)
            if (value.isNull) return@forEach

            when (key.lowercase()) {
                "rolledbacktx" -> metrics.add(
                    MetricSample(
                        "neo4j_transactions_rolled_back_total",
                        MetricType.COUNTER,
                        "Total number of rolled back transactions",
                        value.asLong()
                    )
                )

                "currentopenedtx" -> metrics.add(
                    MetricSample(
                        "neo4j_transactions_active",
                        MetricType.GAUGE,
                        "Number of currently active transactions",
                        value.asLong()
                    )
                )

                "peaktx" -> metrics.add(
                    MetricSample(
                        "neo4j_transactions_peak_active",
                        MetricType.GAUGE,
                        "Peak number of concurrent active transactions",
                        value.asLong()
                    )
                )

                "totalopenedtx" -> metrics.add(
                    MetricSample(
                        "neo4j_transactions_opened_total",
                        MetricType.COUNTER,
                        "Total number of opened transactions",
                        value.asLong()
                    )
                )

                "totaltx" -> metrics.add(
                    MetricSample(
                        "neo4j_transactions_committed_total",
                        MetricType.COUNTER,
                        "Total number of committed transactions",
                        value.asLong()
                    )
                )

                "lasttxid" -> metrics.add(
                    MetricSample(
                        "neo4j_transactions_last_id",
                        MetricType.GAUGE,
                        "ID of the last committed transaction",
                        value.asLong()
                    )
                )
            }
        }

        return metrics
    }
}