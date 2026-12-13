package dev.przbetkier.prometheus

import java.util.Locale
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals

class PrometheusFormatterTest {

    @Test
    fun `escapes help descriptions and label values according to Prometheus 0_0_4 spec`() {
        val sample = MetricSample(
            name = "jvm_test_metric",
            type = MetricType.GAUGE,
            help = "Line 1\\path\nLine 2\r\nLine 3",
            value = 7,
            labels = mapOf(
                "pool" to "CodeHeap \"non-nmethods\"\nline2\\end"
            )
        )

        val output = PrometheusFormatter.format(listOf(sample))

        assertContains(output, """# HELP jvm_test_metric Line 1\\path\nLine 2\nLine 3""")
        assertContains(output, "# TYPE jvm_test_metric gauge")
        assertContains(output, """jvm_test_metric{pool="CodeHeap \"non-nmethods\"\nline2\\end"} 7""")
    }

    @Test
    fun `groups samples by family, sorts labels, and deduplicates identical series`() {
        val samples = listOf(
            MetricSample(
                name = "jvm_gc_collection_count_total",
                type = MetricType.COUNTER,
                help = "GC collection count",
                value = 10,
                labels = mapOf("z" to "1", "a" to "2")
            ),
            MetricSample(
                name = "jvm_gc_collection_count_total",
                type = MetricType.COUNTER,
                help = "GC collection count",
                value = 99,
                labels = mapOf("a" to "2", "z" to "1")
            ),
            MetricSample(
                name = "jvm_gc_collection_count_total",
                type = MetricType.COUNTER,
                help = "GC collection count",
                value = 3,
                labels = mapOf("a" to "3", "z" to "1")
            )
        )

        val output = PrometheusFormatter.format(samples)
        val lines = output.lines().filter { it.isNotEmpty() }

        assertEquals(1, lines.count { it.startsWith("# HELP jvm_gc_collection_count_total") })
        assertEquals(1, lines.count { it.startsWith("# TYPE jvm_gc_collection_count_total") })
        assertEquals(
            listOf(
                "# HELP jvm_gc_collection_count_total GC collection count",
                "# TYPE jvm_gc_collection_count_total counter",
                """jvm_gc_collection_count_total{a="2",z="1"} 10""",
                """jvm_gc_collection_count_total{a="3",z="1"} 3"""
            ),
            lines
        )
    }

    @Test
    fun `converts camelCase and acronyms to snake_case properly`() {
        assertEquals("thread_count", PrometheusFormatter.camelCaseToSnakeCase("ThreadCount"))
        assertEquals("process_cpu_load", PrometheusFormatter.camelCaseToSnakeCase("ProcessCpuLoad"))
        assertEquals("cpu_load", PrometheusFormatter.camelCaseToSnakeCase("CPULoad"))
        assertEquals("g1_young_gen", PrometheusFormatter.camelCaseToSnakeCase("G1YoungGen"))
        assertEquals("total_loaded_class_count", PrometheusFormatter.camelCaseToSnakeCase("TotalLoadedClassCount"))
    }

    @Test
    fun `formats numbers independently of JVM locale and handles special doubles`() {
        val previousLocale = Locale.getDefault()
        try {
            Locale.setDefault(Locale.forLanguageTag("pl-PL"))
            val samples = listOf(
                MetricSample("m_double", MetricType.GAUGE, "double", 0.125),
                MetricSample("m_neg_zero", MetricType.GAUGE, "neg zero", -0.0),
                MetricSample("m_nan", MetricType.GAUGE, "nan", Double.NaN),
                MetricSample("m_pos_inf", MetricType.GAUGE, "pos inf", Double.POSITIVE_INFINITY),
                MetricSample("m_neg_inf", MetricType.GAUGE, "neg inf", Double.NEGATIVE_INFINITY)
            )

            val output = PrometheusFormatter.format(samples)

            assertContains(output, "m_double 0.125")
            assertContains(output, "m_neg_zero 0")
            assertContains(output, "m_nan NaN")
            assertContains(output, "m_pos_inf +Inf")
            assertContains(output, "m_neg_inf -Inf")
        } finally {
            Locale.setDefault(previousLocale)
        }
    }

    @Test
    fun `sanitizes invalid metric and label names`() {
        assertEquals("_123_metric_name", PrometheusFormatter.sanitizeMetricName("123-metric.name!"))
        assertEquals("label_name", PrometheusFormatter.sanitizeLabelName("__label-name__"))
    }
}
