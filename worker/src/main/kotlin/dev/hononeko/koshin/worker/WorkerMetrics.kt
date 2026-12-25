package dev.hononeko.koshin.worker

import io.ktor.http.ContentType
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.time.Duration

/** Lightweight Prometheus text exposition (0.0.4) metrics for `:worker`, served at `GET /metrics`. */
class WorkerMetrics {
    private val runsByOutcome = ConcurrentHashMap<String, AtomicLong>()
    private val activeRuns = AtomicInteger(0)
    private val durationMillisSum = AtomicLong(0)
    private val durationCount = AtomicLong(0)
    private val silentWarnings = AtomicLong(0)

    fun runStarted() {
        activeRuns.incrementAndGet()
    }

    fun runFinished(outcome: String, duration: Duration) {
        activeRuns.updateAndGet { current -> (current - 1).coerceAtLeast(0) }
        runsByOutcome.computeIfAbsent(outcome) { AtomicLong(0) }.incrementAndGet()
        durationMillisSum.addAndGet(duration.inWholeMilliseconds.coerceAtLeast(0L))
        durationCount.incrementAndGet()
    }

    fun recordSilentWarning() {
        silentWarnings.incrementAndGet()
    }

    fun render(): String = buildString {
        appendLine("# HELP koshin_worker_active_runs Renovate runs currently executing in this worker.")
        appendLine("# TYPE koshin_worker_active_runs gauge")
        appendLine("koshin_worker_active_runs ${activeRuns.get()}")
        appendLine("# HELP koshin_worker_runs_total Completed Renovate runs by outcome.")
        appendLine("# TYPE koshin_worker_runs_total counter")
        runsByOutcome.entries
            .sortedBy { it.key }
            .forEach { (outcome, count) ->
                appendLine("""koshin_worker_runs_total{outcome="$outcome"} ${count.get()}""")
            }
        appendLine("# HELP koshin_worker_run_duration_seconds_sum Total Renovate execution time in seconds.")
        appendLine("# TYPE koshin_worker_run_duration_seconds_sum counter")
        val secondsSum = durationMillisSum.get() / MILLIS_PER_SECOND
        appendLine("koshin_worker_run_duration_seconds_sum $secondsSum")
        appendLine("# HELP koshin_worker_run_duration_seconds_count Count of timed Renovate executions.")
        appendLine("# TYPE koshin_worker_run_duration_seconds_count counter")
        appendLine("koshin_worker_run_duration_seconds_count ${durationCount.get()}")
        appendLine("# HELP koshin_worker_silent_run_warnings_total Warnings for silent long-running Renovate runs.")
        appendLine("# TYPE koshin_worker_silent_run_warnings_total counter")
        appendLine("koshin_worker_silent_run_warnings_total ${silentWarnings.get()}")
    }

    companion object {
        private const val MILLIS_PER_SECOND = 1000.0
        val CONTENT_TYPE: ContentType = ContentType.parse("text/plain; version=0.0.4; charset=utf-8")
    }
}
