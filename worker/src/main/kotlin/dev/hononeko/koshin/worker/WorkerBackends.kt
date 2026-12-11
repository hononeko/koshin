package dev.hononeko.koshin.worker

import dev.hononeko.koshin.adapters.nats.NatsConfig
import dev.hononeko.koshin.adapters.nats.NatsJetStreamBootstrap
import dev.hononeko.koshin.adapters.nats.NatsJobQueueConsumer
import dev.hononeko.koshin.adapters.nats.NatsJobQueuePublisher
import dev.hononeko.koshin.adapters.nats.NatsObjectStoreRepoCache
import dev.hononeko.koshin.adapters.nats.NatsQueueDepth
import dev.hononeko.koshin.adapters.nats.NatsReconnectBootstrapper
import dev.hononeko.koshin.adapters.nats.NatsRepoCacheConfig
import dev.hononeko.koshin.adapters.nats.isConnected
import dev.hononeko.koshin.adapters.nats.slf4jLogging
import dev.hononeko.koshin.adapters.valkey.PlatformThrottleConfig
import dev.hononeko.koshin.adapters.valkey.ValkeyConfig
import dev.hononeko.koshin.adapters.valkey.ValkeyConnectionHealth
import dev.hononeko.koshin.adapters.valkey.ValkeyPlatformThrottleAdapter
import dev.hononeko.koshin.adapters.valkey.ValkeyRepoCoordinationAdapter
import dev.hononeko.koshin.adapters.valkey.ValkeyWarmWorkerAdapter
import dev.hononeko.koshin.core.ports.JobQueueConsumer
import dev.hononeko.koshin.core.ports.JobQueuePublisher
import dev.hononeko.koshin.core.ports.PlatformThrottlePort
import dev.hononeko.koshin.core.ports.QueueDepthPort
import dev.hononeko.koshin.core.ports.RepoCachePort
import dev.hononeko.koshin.core.ports.RepoCoordinationPort
import dev.hononeko.koshin.core.ports.WarmWorkerPort
import io.lettuce.core.ExperimentalLettuceCoroutinesApi
import io.lettuce.core.RedisClient
import io.nats.client.Connection
import io.nats.client.Nats
import io.nats.client.Options
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.slf4j.LoggerFactory
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

class NatsBackend(
    val consumer: JobQueueConsumer,
    val queueDepth: QueueDepthPort,
    val publisher: JobQueuePublisher,
    private val healthy: () -> Boolean,
    val repoCache: RepoCachePort = NoOpRepoCache,
    private val onClose: () -> Unit = {},
) : AutoCloseable {
    fun isHealthy(): Boolean = healthy()
    override fun close() = onClose()
}

class ValkeyBackend(
    val coordination: RepoCoordinationPort,
    val throttle: PlatformThrottlePort,
    private val healthy: suspend () -> Boolean,
    val warmWorkers: WarmWorkerPort = NoWarmWorkers,
    private val onClose: () -> Unit = {},
) : AutoCloseable {
    suspend fun isHealthy(): Boolean = healthy()
    override fun close() = onClose()
}

/** Connects NATS and Valkey in the background (retrying), so `/healthz` works before either is reachable. */
class WorkerBackends(
    private val connectNats: () -> NatsBackend,
    private val connectValkey: suspend () -> ValkeyBackend,
    private val retryDelay: Duration = 2.seconds,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
) : AutoCloseable {

    data class Ports(
        val consumer: JobQueueConsumer,
        val queueDepth: QueueDepthPort,
        val publisher: JobQueuePublisher,
        val coordination: RepoCoordinationPort,
        val throttle: PlatformThrottlePort,
        val repoCache: RepoCachePort,
        val warmWorkers: WarmWorkerPort = NoWarmWorkers,
    )

    private val logger = LoggerFactory.getLogger(WorkerBackends::class.java)
    private val scope = CoroutineScope(SupervisorJob() + ioDispatcher)
    private val nats = AtomicReference<NatsBackend?>(null)
    private val valkey = AtomicReference<ValkeyBackend?>(null)
    private val ready = CompletableDeferred<Ports>()
    private var initJob: Job? = null

    fun startAsync() {
        initJob = scope.launch {
            val natsBackend = retrying("NATS") { withContext(ioDispatcher) { connectNats() } }
            nats.set(natsBackend)
            val valkeyBackend = retrying("Valkey") { connectValkey() }
            valkey.set(valkeyBackend)
            ready.complete(
                Ports(
                    consumer = natsBackend.consumer,
                    queueDepth = natsBackend.queueDepth,
                    publisher = natsBackend.publisher,
                    coordination = valkeyBackend.coordination,
                    throttle = valkeyBackend.throttle,
                    repoCache = natsBackend.repoCache,
                    warmWorkers = valkeyBackend.warmWorkers,
                ),
            )
            logger.info("Connected to NATS and Valkey")
        }
    }

    suspend fun awaitPorts(): Ports = ready.await()

    suspend fun isReady(): Boolean {
        val natsBackend = nats.get()
        val valkeyBackend = valkey.get()
        return ready.isCompleted &&
            natsBackend != null &&
            valkeyBackend != null &&
            natsBackend.isHealthy() &&
            valkeyBackend.isHealthy()
    }

    private suspend fun <T> retrying(name: String, connect: suspend () -> T): T {
        while (true) {
            try {
                return connect()
            } catch (e: CancellationException) {
                throw e
            } catch (@Suppress("TooGenericExceptionCaught") e: Exception) {
                logger.warn("{} not ready yet, retrying in {}...", name, retryDelay, e)
                delay(retryDelay)
            }
        }
    }

    override fun close() {
        runBlocking { initJob?.cancelAndJoin() }
        ready.cancel()
        val _ = nats.getAndSet(null)?.let { runCatching { it.close() } }
        val _ = valkey.getAndSet(null)?.let { runCatching { it.close() } }
    }

    companion object {
        /**
         * With [repoCache] set, Renovate's repository caches under [cacheDir] are synced with that bucket. The streams
         * are ensured here too; the scope consumers are created by publishers, and their upkeep and the DLQ
         * housekeeping run in the proxy.
         */
        fun connectNats(
            url: String,
            config: NatsConfig,
            repoCache: NatsRepoCacheConfig? = null,
            cacheDir: Path? = null,
            ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
        ): NatsBackend {
            require(repoCache == null || cacheDir != null) { "cacheDir is required with a repo cache bucket" }
            val reconnectScope = CoroutineScope(SupervisorJob() + ioDispatcher)
            val cacheRef = AtomicReference<NatsObjectStoreRepoCache?>(null)
            val bootstrap = { conn: Connection ->
                NatsJetStreamBootstrap(conn, config).bootstrap()
                cacheRef.get()?.ensureBucket()
                Unit
            }
            val options = Options.Builder()
                .server(url)
                .maxReconnects(-1)
                .slf4jLogging(NatsReconnectBootstrapper(reconnectScope, bootstrap = bootstrap))
                .build()
            val connection = Nats.connect(options)
            try {
                repoCache?.let {
                    cacheRef.set(NatsObjectStoreRepoCache(connection, it, checkNotNull(cacheDir), ioDispatcher))
                }
                bootstrap(connection)
                val consumer = NatsJobQueueConsumer(connection, config)
                return NatsBackend(
                    consumer = consumer,
                    queueDepth = NatsQueueDepth(connection.jetStreamManagement(), config, ioDispatcher),
                    publisher = NatsJobQueuePublisher(connection, config, ioDispatcher = ioDispatcher),
                    healthy = connection::isConnected,
                    repoCache = cacheRef.get() ?: NoOpRepoCache,
                ) {
                    reconnectScope.cancel()
                    val _ = runCatching { consumer.close() }
                    connection.close()
                }
            } catch (@Suppress("TooGenericExceptionCaught") e: Exception) {
                reconnectScope.cancel()
                val _ = runCatching { connection.close() }
                throw e
            }
        }

        @OptIn(ExperimentalLettuceCoroutinesApi::class)
        suspend fun connectValkey(
            config: ValkeyConfig,
            throttleConfig: PlatformThrottleConfig = PlatformThrottleConfig(),
            ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
        ): ValkeyBackend {
            val client = RedisClient.create(config.toRedisUri())
            try {
                val connection = withContext(ioDispatcher) { client.connect() }
                val coordination = ValkeyRepoCoordinationAdapter(connection, config)
                coordination.preloadScripts()
                val throttle = ValkeyPlatformThrottleAdapter(connection, config, throttleConfig)
                throttle.preloadScripts()
                val warmWorkers = ValkeyWarmWorkerAdapter(connection, config)
                warmWorkers.preloadScripts()
                val health = ValkeyConnectionHealth(connection, pingTimeout = config.commandTimeout)
                return ValkeyBackend(coordination, throttle, health::ping, warmWorkers) {
                    val _ = runCatching { connection.close() }
                    client.shutdown()
                }
            } catch (@Suppress("TooGenericExceptionCaught") e: Exception) {
                val _ = runCatching { client.shutdown() }
                throw e
            }
        }
    }
}

/** No presence to keep, e.g. in tests. */
object NoWarmWorkers : WarmWorkerPort {
    override suspend fun renew(workerId: String, ttl: Duration) = Unit

    override suspend fun remove(workerId: String) = Unit

    override suspend fun liveCount(): Int = 0
}
