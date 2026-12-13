package dev.przbetkier.prometheus

import java.util.Locale

enum class MetricType(val prometheusName: String) {
    GAUGE("gauge"),
    COUNTER("counter")
}

data class MetricSample(
    val name: String,
    val type: MetricType,
    val help: String,
    val value: Number,
    val labels: Map<String, String> = emptyMap()
) {
    fun withLabel(key: String, value: String): MetricSample =
        if (labels.containsKey(key)) this else copy(labels = labels + (key to value))
}

object PrometheusFormatter {

    private val INVALID_METRIC_NAME_CHARS = Regex("[^a-zA-Z0-9_:]")
    private val INVALID_LABEL_NAME_CHARS = Regex("[^a-zA-Z0-9_]")
    private val CONSECUTIVE_UNDERSCORES = Regex("_+")
    private val ACRONYM_BOUNDARY = Regex("([A-Z]+)([A-Z][a-z])")
    private val CAMEL_BOUNDARY = Regex("([a-z0-9])([A-Z])")
    private val NON_ALPHANUMERIC = Regex("[^a-zA-Z0-9]+")

    fun format(samples: List<MetricSample>, headerComments: List<String> = emptyList()): String {
        val lines = mutableListOf<String>()

        headerComments.forEach { comment ->
            if (comment.isBlank()) {
                lines.add("")
            } else {
                val clean = comment.replace("\r", "").replace("\n", " ")
                lines.add(if (clean.startsWith("#")) clean else "# $clean")
            }
        }

        val families = LinkedHashMap<String, MutableFamily>()

        for (sample in samples) {
            val metricName = sanitizeMetricName(sample.name)
            val normalizedLabels = sample.labels
                .mapKeys { (k, _) -> sanitizeLabelName(k) }
                .toSortedMap()

            val family = families.getOrPut(metricName) {
                MutableFamily(
                    name = metricName,
                    type = sample.type,
                    help = sample.help
                )
            }
            if (family.help.isBlank() && sample.help.isNotBlank()) {
                family.help = sample.help
            }
            // Keep one sample per unique label set within a metric family to avoid duplicate-series errors
            family.samplesByLabels.putIfAbsent(normalizedLabels, sample.value)
        }

        families.values.forEach { family ->
            lines.add("# HELP ${family.name} ${escapeHelp(family.help)}")
            lines.add("# TYPE ${family.name} ${family.type.prometheusName}")
            family.samplesByLabels.forEach { (labels, value) ->
                val formattedLabels = formatLabels(labels)
                lines.add("${family.name}$formattedLabels ${formatValue(value)}")
            }
        }

        return lines.joinToString("\n") + "\n"
    }

    fun camelCaseToSnakeCase(input: String): String =
        input
            .replace(ACRONYM_BOUNDARY, "$1_$2")
            .replace(CAMEL_BOUNDARY, "$1_$2")
            .replace(NON_ALPHANUMERIC, "_")
            .trim('_')
            .lowercase(Locale.ROOT)

    fun sanitizeMetricName(name: String): String {
        val cleaned = name
            .replace(INVALID_METRIC_NAME_CHARS, "_")
            .replace(CONSECUTIVE_UNDERSCORES, "_")
            .trim('_')

        if (cleaned.isEmpty()) return "unnamed_metric"
        return if (cleaned[0].isDigit()) "_$cleaned" else cleaned
    }

    fun sanitizeLabelName(name: String): String {
        val cleaned = name
            .replace(INVALID_LABEL_NAME_CHARS, "_")
            .replace(CONSECUTIVE_UNDERSCORES, "_")
            .trim('_')

        if (cleaned.isEmpty()) return "label"
        return if (cleaned[0].isDigit()) "_$cleaned" else cleaned
    }

    fun escapeHelp(help: String): String =
        help
            .replace("\r", "")
            .replace("\\", "\\\\")
            .replace("\n", "\\n")

    fun escapeLabelValue(value: String): String =
        value
            .replace("\r", "")
            .replace("\\", "\\\\")
            .replace("\"", "\\\"")
            .replace("\n", "\\n")

    private fun formatLabels(labels: Map<String, String>): String {
        if (labels.isEmpty()) return ""
        return labels.entries.joinToString(separator = ",", prefix = "{", postfix = "}") { (k, v) ->
            "$k=\"${escapeLabelValue(v)}\""
        }
    }

    private fun formatValue(value: Number): String = when (value) {
        is Byte, is Short, is Int, is Long -> value.toLong().toString()
        else -> {
            val d = value.toDouble()
            when {
                d.isNaN() -> "NaN"
                d == Double.POSITIVE_INFINITY -> "+Inf"
                d == Double.NEGATIVE_INFINITY -> "-Inf"
                d == 0.0 -> "0"
                else -> d.toString()
            }
        }
    }

    private class MutableFamily(
        val name: String,
        val type: MetricType,
        var help: String,
        val samplesByLabels: LinkedHashMap<Map<String, String>, Number> = LinkedHashMap()
    )
}
