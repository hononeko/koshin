package dev.hononeko.koshin.adapters.nats

import io.nats.client.Connection
import io.nats.client.ConnectionListener
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicReference
import kotlin.random.Random
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Re-runs [bootstrap] after every reconnect. A NATS server on ephemeral storage (the `minimal` profile) comes back
 * without streams or consumers, and nothing else would recreate them. Single-flight: a new reconnect cancels any
 * in-flight bootstrap attempt from an earlier flap.
 */
class NatsReconnectBootstrapper(
    private val scope: CoroutineScope,
    private val retryDelay: Duration = 1.seconds,
    private val maxAttempts: Int = DEFAULT_MAX_ATTEMPTS,
    private val ioDispatcher: CoroutineDispatcher? = null,
    private val bootstrap: (Connection) -> Unit,
) : ConnectionListener {

    private val logger = LoggerFactory.getLogger(NatsReconnectBootstrapper::class.java)
    private val activeJob = AtomicReference<Job?>(null)

    /** `false` while a post-reconnect bootstrap is still pending or failed. */
    @Volatile
    var isBootstrapped: Boolean = true
        private set

    @Deprecated("jnats calls the four-argument overload", ReplaceWith("connectionEvent(conn, type, null, null)"))
    override fun connectionEvent(conn: Connection, type: ConnectionListener.Events) =
        connectionEvent(conn, type, null, null)

    override fun connectionEvent(conn: Connection, type: ConnectionListener.Events, time: Long?, uriDetails: String?) {
        if (type != ConnectionListener.Events.RECONNECTED) return
        isBootstrapped = false
        val job = scope.launch {
            var currentDelay = retryDelay
            val maxDelay = maxOf(retryDelay * MAX_BACKOFF_MULTIPLIER, MAX_RETRY_DELAY)
            // JetStream may still be starting right after the server accepts connections
            for (attempt in 1..maxAttempts) {
                try {
                    if (ioDispatcher != null) {
                        withContext(ioDispatcher) { bootstrap(conn) }
                    } else {
                        bootstrap(conn)
                    }
                    isBootstrapped = true
                    logger.info("Re-ensured JetStream streams and consumers after reconnect")
                    return@launch
                } catch (e: CancellationException) {
                    throw e
                } catch (@Suppress("TooGenericExceptionCaught") e: Exception) {
                    logger.warn("JetStream bootstrap after reconnect failed (attempt {}/{})", attempt, maxAttempts, e)
                    val jittered = currentDelay * (1.0 + Random.nextDouble() * JITTER)
                    delay(jittered)
                    currentDelay = minOf(currentDelay * 2, maxDelay)
                }
            }
            logger.error("Giving up re-ensuring JetStream streams and consumers after reconnect")
        }
        activeJob.getAndSet(job)?.cancel()
    }

    companion object {
        const val DEFAULT_MAX_ATTEMPTS = 30
        private const val MAX_BACKOFF_MULTIPLIER = 16
        private val MAX_RETRY_DELAY = 30.seconds
        private const val JITTER = 0.2
    }
}
