package dev.przbetkier.collectors

import dev.przbetkier.prometheus.MetricSample
import org.neo4j.driver.Session
import org.neo4j.driver.TransactionConfig

interface MetricCollector {

    val name: String

    val databaseScoped: Boolean
        get() = true

    fun collect(
        session: Session,
        txConfig: TransactionConfig = TransactionConfig.empty()
    ): List<MetricSample>
}