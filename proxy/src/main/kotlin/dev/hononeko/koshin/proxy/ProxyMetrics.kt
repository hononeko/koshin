package dev.hononeko.koshin.proxy

import io.ktor.http.ContentType
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/** Lightweight Prometheus text exposition (0.0.4) metrics for `:proxy`, served at `GET /metrics`. */
class ProxyMetrics {
    private val webhookCounts = ConcurrentHashMap<Pair<String, String>, AtomicLong>()
    private val burstStarted = AtomicLong(0)
    private val desiredWorkers = AtomicInteger(0)
    private val warmWorkers = AtomicInteger(0)
    private val leader = AtomicInteger(0)

    fun recordWebhook(platform: String, outcome: String) {
        webhookCounts.computeIfAbsent(platform.lowercase() to outcome) { AtomicLong(0) }.incrementAndGet()
    }

    fun recordDispatch(isLeader: Boolean, desired: Int = 0, warm: Int = 0, started: Int = 0) {
        leader.set(if (isLeader) 1 else 0)
        if (isLeader) {
            desiredWorkers.set(desired)
            warmWorkers.set(warm)
            if (started > 0) burstStarted.addAndGet(started.toLong())
        }
    }

    fun render(failOpenCount: Long = 0L): String = buildString {
        appendLine("# HELP koshin_proxy_webhooks_total Webhook requests handled by platform and outcome.")
        appendLine("# TYPE koshin_proxy_webhooks_total counter")
        webhookCounts.entries
            .sortedWith(compareBy({ it.key.first }, { it.key.second }))
            .forEach { (labels, count) ->
                appendLine(
                    """koshin_proxy_webhooks_total{platform="${labels.first}",outcome="${labels.second}"} """ +
                        count.get(),
                )
            }
        appendLine("# HELP koshin_proxy_coalesce_fail_open_total Coalesce lookups that failed open to direct publish.")
        appendLine("# TYPE koshin_proxy_coalesce_fail_open_total counter")
        appendLine("koshin_proxy_coalesce_fail_open_total $failOpenCount")
        appendLine("# HELP koshin_proxy_dispatcher_leader Whether this proxy replica leads worker dispatch (1 or 0).")
        appendLine("# TYPE koshin_proxy_dispatcher_leader gauge")
        appendLine("koshin_proxy_dispatcher_leader ${leader.get()}")
        appendLine("# HELP koshin_proxy_dispatcher_desired_workers Desired total workers from the last reconcile.")
        appendLine("# TYPE koshin_proxy_dispatcher_desired_workers gauge")
        appendLine("koshin_proxy_dispatcher_desired_workers ${desiredWorkers.get()}")
        appendLine("# HELP koshin_proxy_dispatcher_warm_workers Live warm workers seen on the last reconcile.")
        appendLine("# TYPE koshin_proxy_dispatcher_warm_workers gauge")
        appendLine("koshin_proxy_dispatcher_warm_workers ${warmWorkers.get()}")
        appendLine("# HELP koshin_proxy_dispatcher_burst_started_total Burst worker Jobs started by this replica.")
        appendLine("# TYPE koshin_proxy_dispatcher_burst_started_total counter")
        appendLine("koshin_proxy_dispatcher_burst_started_total ${burstStarted.get()}")
    }

    companion object {
        val CONTENT_TYPE: ContentType = ContentType.parse("text/plain; version=0.0.4; charset=utf-8")
    }
}
