package dev.przbetkier.collectors

import dev.przbetkier.prometheus.MetricSample
import dev.przbetkier.prometheus.MetricType
import org.neo4j.driver.Record
import org.neo4j.driver.Session
import org.neo4j.driver.TransactionConfig
import java.util.Locale

class QueriesMetricsCollector : MetricCollector {

    override val name: String = "queries"
    override val requiresExclusiveAccess: Boolean = true

    override fun collect(session: Session, txConfig: TransactionConfig): List<MetricSample> {
        val queriesResult = session.run(
            "SHOW TRANSACTIONS YIELD database, status, elapsedTime, metaData",
            txConfig
        )
        val records = queriesResult.list()
        // Resolved by the server, so it matches the `database` column regardless of configured name casing
        val currentDatabase: String? = queriesResult.consume().database().name()
        return convertQueriesMetricsToPrometheus(selectMonitoredTransactions(records, currentDatabase))
    }

    /**
     * SHOW TRANSACTIONS covers the whole instance, including the transaction running SHOW itself.
     * Keeps only other clients' transactions in the monitored database.
     */
    internal fun selectMonitoredTransactions(records: List<Record>, currentDatabase: String?): List<Record> =
        records.filter { record ->
            (currentDatabase == null || record.get("database").asString(null) == currentDatabase) &&
                !ExporterTransactions.isOwn(record.get("metaData"))
        }

    internal fun convertQueriesMetricsToPrometheus(records: List<Record>): List<MetricSample> {
        val metrics = mutableListOf<MetricSample>()

        metrics.add(
            MetricSample(
                name = "neo4j_active_queries_total",
                type = MetricType.GAUGE,
                help = "Number of open transactions excluding the exporter",
                value = records.size
            )
        )

        val statusCounts = LinkedHashMap<String, Int>()
        var maxElapsedSeconds = 0.0

        records.forEach { record ->
            if (record.containsKey("status")) {
                val statusValue = record.get("status")
                if (!statusValue.isNull) {
                    val status = normalizeStatus(statusValue.asString())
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
                    help = "Number of open transactions by status excluding the exporter",
                    value = count,
                    labels = mapOf("status" to status)
                )
            )
        }

        metrics.add(
            MetricSample(
                name = "neo4j_active_queries_max_elapsed_seconds",
                type = MetricType.GAUGE,
                help = "Age in seconds of the oldest open transaction excluding the exporter",
                value = maxElapsedSeconds
            )
        )

        return metrics
    }

    /**
     * Neo4j appends details to some statuses, e.g. "Blocked by: [neo4j-transaction-13]" or "Terminated with reason: ...".
     * Only the leading word is kept, as transaction IDs in a label would create a new time series for each of them.
     */
    private fun normalizeStatus(status: String): String =
        status.trim().substringBefore(' ').trimEnd(':').lowercase(Locale.ROOT)
}
