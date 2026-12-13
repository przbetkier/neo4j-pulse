package dev.przbetkier.collectors

import dev.przbetkier.prometheus.MetricSample
import dev.przbetkier.prometheus.MetricType
import org.neo4j.driver.Record
import org.neo4j.driver.Session
import org.neo4j.driver.TransactionConfig
import java.util.Locale

class QueriesMetricsCollector : MetricCollector {

    override val name: String = "queries"

    override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
        val queriesResult = session.run("SHOW TRANSACTIONS", txConfig)
        return convertQueriesMetricsToPrometheus(queriesResult.list())
    }

    internal fun convertQueriesMetricsToPrometheus(records: List<Record>): List<MetricSample> {
        val metrics = mutableListOf<MetricSample>()

        metrics.add(
            MetricSample(
                name = "neo4j_active_queries_total",
                type = MetricType.GAUGE,
                help = "Number of currently active queries/transactions",
                value = records.size
            )
        )

        val statusCounts = LinkedHashMap<String, Int>()
        var maxElapsedSeconds = 0.0

        records.forEach { record ->
            if (record.containsKey("status")) {
                val statusValue = record.get("status")
                if (!statusValue.isNull) {
                    val status = statusValue.asString().trim().lowercase(Locale.ROOT)
                    if (status.isNotEmpty()) {
                        statusCounts[status] = (statusCounts[status] ?: 0) + 1
                    }
                }
            }

            if (record.containsKey("elapsedTime")) {
                val elapsedValue = record.get("elapsedTime")
                if (!elapsedValue.isNull) {
                    val duration = elapsedValue.asIsoDuration()
                    val elapsedSeconds =
                        duration.days() * 86_400.0 + duration.seconds() + duration.nanoseconds() / 1_000_000_000.0
                    if (elapsedSeconds > maxElapsedSeconds) {
                        maxElapsedSeconds = elapsedSeconds
                    }
                }
            }
        }

        statusCounts.forEach { (status, count) ->
            metrics.add(
                MetricSample(
                    name = "neo4j_active_queries_by_status",
                    type = MetricType.GAUGE,
                    help = "Number of currently active queries/transactions grouped by status",
                    value = count,
                    labels = mapOf("status" to status)
                )
            )
        }

        metrics.add(
            MetricSample(
                name = "neo4j_active_queries_max_elapsed_seconds",
                type = MetricType.GAUGE,
                help = "Elapsed time in seconds of the longest currently active query/transaction",
                value = maxElapsedSeconds
            )
        )

        return metrics
    }
}