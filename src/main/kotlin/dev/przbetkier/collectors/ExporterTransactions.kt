package dev.przbetkier.collectors

import org.neo4j.driver.Value
import org.neo4j.driver.types.TypeSystem

/** Marks transactions opened by the exporter, so they can be told apart from the monitored workload. */
internal object ExporterTransactions {

    private const val APP_KEY = "app"
    private const val APP_NAME = "neo4j-pulse"

    val metadata: Map<String, Any> = mapOf(APP_KEY to APP_NAME)

    fun isOwn(transactionMetadata: Value): Boolean =
        transactionMetadata.hasType(TypeSystem.getDefault().MAP()) &&
            transactionMetadata.asMap()[APP_KEY] == APP_NAME
}
