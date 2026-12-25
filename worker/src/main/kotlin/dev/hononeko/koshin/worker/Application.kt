package dev.hononeko.koshin.worker

import dev.hononeko.koshin.adapters.github.GitHubApp
import dev.hononeko.koshin.adapters.github.GitHubAppConfig
import dev.hononeko.koshin.adapters.nats.NatsConfig
import dev.hononeko.koshin.adapters.valkey.ValkeyConfig
import dev.hononeko.koshin.core.ports.CliExecutorPort
import dev.hononeko.koshin.core.usecase.ProcessRenovateJobUseCase
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.kotlinx.json.json
import io.ktor.server.application.Application
import io.ktor.server.application.ApplicationStopped
import io.ktor.server.application.ApplicationStopping
import io.ktor.server.application.install
import io.ktor.server.engine.EmbeddedServer
import io.ktor.server.engine.connector
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.netty.NettyApplicationEngine
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.response.respond
import io.ktor.server.response.respondText
import io.ktor.server.routing.get
import io.ktor.server.routing.routing
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.Serializable
import org.slf4j.LoggerFactory
import org.slf4j.bridge.SLF4JBridgeHandler
import java.nio.file.Files
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.system.exitProcess

private val logger = LoggerFactory.getLogger("dev.hononeko.koshin.worker.Application")

@Serializable
data class HealthResponse(val status: String)

fun Application.workerModule(readinessCheck: suspend () -> Boolean = { true }) =
    workerModule(WorkerMetrics(), readinessCheck)

fun Application.workerModule(metrics: WorkerMetrics, readinessCheck: suspend () -> Boolean = { true }) {
    install(ContentNegotiation) {
        json()
    }

    routing {
        get("/healthz") {
            call.respond(HttpStatusCode.OK, HealthResponse(status = "ok"))
        }

        get("/readyz") {
            if (readinessCheck()) {
                call.respond(HttpStatusCode.OK, HealthResponse(status = "ready"))
            } else {
                call.respond(HttpStatusCode.ServiceUnavailable, HealthResponse(status = "not_ready"))
            }
        }

        get("/metrics") {
            call.respondText(metrics.render(), WorkerMetrics.CONTENT_TYPE)
        }
    }
}

/**
 * On SIGTERM, Ktor's shutdown hook stops the server, raising [ApplicationStopping] (stop the daemon while NATS and
 * Valkey are still connected) and then [ApplicationStopped] (close them).
 */
fun createWorkerServer(
    settings: WorkerSettings,
    readinessCheck: suspend () -> Boolean = { true },
    onStopping: () -> Unit = {},
    onStopped: () -> Unit = {},
    metrics: WorkerMetrics = WorkerMetrics(),
): EmbeddedServer<NettyApplicationEngine, NettyApplicationEngine.Configuration> = embeddedServer(
    factory = Netty,
    configure = {
        enableHttp2 = settings.http2Enabled
        enableH2c = settings.http2Enabled
        connector {
            port = settings.port
        }
    },
    module = {
        monitor.subscribe(ApplicationStopping) { onStopping() }
        monitor.subscribe(ApplicationStopped) { onStopped() }
        workerModule(metrics, readinessCheck)
    },
)

/**
 * Serves the health endpoints and runs the daemon [newDaemon] makes, keeping [presence]'s lease, until SIGTERM or until
 * the daemon finishes on its own (drain-then-exit or max lifetime). Returns true in the second case, for the
 * process to exit 0. Either way the server's stop hooks stop the daemon and then run [onStopped].
 */
@Suppress("LongParameterList") // Internal wiring helper; metrics has a default
internal fun serveWorker(
    settings: WorkerSettings,
    readinessCheck: suspend () -> Boolean,
    presence: WarmPresence?,
    onStopped: () -> Unit,
    metrics: WorkerMetrics = WorkerMetrics(),
    newDaemon: (onFinished: () -> Unit) -> WorkerDaemon,
): Boolean = serveWorkerWithExitCode(settings, readinessCheck, presence, onStopped, metrics, newDaemon) != null

@Suppress("LongParameterList") // Internal wiring helper; metrics has a default
internal fun serveWorkerWithExitCode(
    settings: WorkerSettings,
    readinessCheck: suspend () -> Boolean,
    presence: WarmPresence?,
    onStopped: () -> Unit,
    metrics: WorkerMetrics = WorkerMetrics(),
    newDaemon: (onFinished: () -> Unit) -> WorkerDaemon,
): Int? {
    val finished = AtomicBoolean(false)
    val stopping = AtomicBoolean(false)
    val exitCode = AtomicInteger(0)
    val stopped = CountDownLatch(1)
    lateinit var server: EmbeddedServer<NettyApplicationEngine, NettyApplicationEngine.Configuration>
    lateinit var daemon: WorkerDaemon
    daemon = newDaemon {
        exitCode.set(daemon.exitCode)
        finished.set(true)
        // Off the daemon's coroutine, which stopping the server cancels and joins
        thread(name = "koshin-worker-exit") { server.stop(EXIT_GRACE_MILLIS, EXIT_TIMEOUT_MILLIS) }
    }
    server = createWorkerServer(
        settings = settings,
        readinessCheck = { !stopping.get() && readinessCheck() },
        onStopping = {
            stopping.set(true)
            presence?.stop()
            daemon.stop()
        },
        onStopped = {
            try {
                onStopped()
            } finally {
                stopped.countDown()
            }
        },
        metrics = metrics,
    )
    server.start(wait = false)
    presence?.start()
    daemon.start()
    stopped.await()
    return if (finished.get()) exitCode.get() else null
}

private const val EXIT_GRACE_MILLIS = 500L
private const val EXIT_TIMEOUT_MILLIS = 5_000L

internal fun cliExecutor(settings: WorkerSettings, metrics: WorkerMetrics = WorkerMetrics()): CliExecutorPort =
    RenovateProcessExecutor(
        baseDir = settings.renovateBaseDir,
        binarySource = settings.renovateBinarySource,
        redisUrl = settings.renovateRedisUrl,
        requestLimits = settings.requestLimits,
        rateLimitPattern = Regex(settings.rateLimitLogPattern),
        repoCache = settings.repoCache,
        cacheDir = settings.renovateCacheDir,
        launcher = settings.runnerSocket?.let { RunnerRenovateLauncher(it) } ?: LocalRenovateLauncher(),
        metrics = metrics,
    )

/** The GitHub App for GitHub runs when it's configured, the platform tokens otherwise. */
internal fun workerCredentials(settings: WorkerSettings, gitHubApp: GitHubApp?): WorkerCredentials {
    val credentials = WorkerCredentials(
        StaticCredentialsProvider(settings),
        gitHubApp?.credentialsProvider(settings.jobConfig.cliTimeout),
    )
    if (gitHubApp != null) {
        logger.info("GitHub runs authenticate as the GitHub App")
    }
    settings.platforms.filterNot(credentials::isConfigured).forEach { platform ->
        logger.warn("No token configured for {}; its jobs will fail until one is set", platform)
    }
    return credentials
}

fun main() {
    // Libraries logging through java.util.logging end up in the JSON log too
    SLF4JBridgeHandler.removeHandlersForRootLogger()
    SLF4JBridgeHandler.install()
    checkLogLevels()
    val settings = WorkerSettings.fromEnv()
    val natsConfig = NatsConfig.fromEnv()
    val valkeyConfig = ValkeyConfig.fromEnv()
    logger.info("Starting koshin-worker with {}", settings)

    val gitHubApp = GitHubAppConfig.fromEnv()?.let(::GitHubApp)
    settings.repoCache.requireSingleTenant(multiTenant = gitHubApp != null)
    val backgroundScope = CoroutineScope(SupervisorJob())
    // Resolve allow-list logins asynchronously so GitHub API slowness/outages never block /healthz startup.
    gitHubApp?.let { app -> backgroundScope.launch { app.allowList.resolveLogins() } }
    val credentials = workerCredentials(settings, gitHubApp)

    val workspaceCleaner = WorkspaceCleaner(settings.renovateBaseDir, settings.renovateCacheDir)
    runBlocking { workspaceCleaner.purgeAll() }

    val metrics = WorkerMetrics()
    val cliExecutor = cliExecutor(settings, metrics)
    if (settings.runnerSocket == null) {
        logger.warn("No RUNNER_SOCKET: Renovate must be installed in this container, and can read its secrets")
    }

    val backends = workerBackends(settings, natsConfig, valkeyConfig)
    backends.startAsync()

    val isWorkerReady: suspend () -> Boolean = {
        val runnerHealthy = settings.runnerSocket?.let { Files.exists(it) } ?: true
        runnerHealthy && backends.isReady()
    }

    val exitCode = serveWorkerWithExitCode(
        settings = settings,
        readinessCheck = isWorkerReady,
        presence = warmPresence(settings, backends, isWorkerReady),
        onStopped = {
            backgroundScope.cancel()
            val _ = runCatching { backends.close() }
            val _ = runCatching { gitHubApp?.close() }
        },
        metrics = metrics,
    ) { onFinished ->
        WorkerDaemon(
            platforms = settings.platforms,
            idleTimeout = settings.idleTimeout,
            maxLifetime = settings.maxLifetime,
            onFinished = onFinished,
        ) {
            jobUseCase(settings, backends.awaitPorts(), credentials, cliExecutor, workspaceCleaner)
        }
    }
    if (exitCode != null) {
        logger.info("Worker finished (exitCode={}); exiting", exitCode)
        exitProcess(exitCode)
    }
}

private fun workerBackends(
    settings: WorkerSettings,
    natsConfig: NatsConfig,
    valkeyConfig: ValkeyConfig,
): WorkerBackends = WorkerBackends(
    connectNats = {
        WorkerBackends.connectNats(
            url = settings.natsUrl,
            config = natsConfig,
            repoCache = settings.repoCache.natsConfig(natsConfig),
            cacheDir = settings.renovateCacheDir,
        )
    },
    connectValkey = { WorkerBackends.connectValkey(valkeyConfig, settings.throttle) },
)

/** A daemon-mode worker tells the Job dispatcher it's ready; a burst Job pod drains and exits instead. */
internal fun warmPresence(
    settings: WorkerSettings,
    backends: WorkerBackends,
    isHealthy: suspend () -> Boolean = backends::isReady,
): WarmPresence? = if (settings.idleTimeout.isPositive()) {
    null
} else {
    WarmPresence(settings.jobConfig.heartbeatInterval, settings.jobConfig.lockTtl, isHealthy = isHealthy) {
        backends.awaitPorts().warmWorkers
    }
}

internal fun jobUseCase(
    settings: WorkerSettings,
    ports: WorkerBackends.Ports,
    credentials: WorkerCredentials,
    cliExecutor: CliExecutorPort,
    workspaceCleaner: WorkspaceCleaner,
) = ProcessRenovateJobUseCase(
    queueConsumer = ports.consumer,
    queueDepth = ports.queueDepth,
    queuePublisher = ports.publisher,
    coordinationPort = ports.coordination,
    throttlePort = ports.throttle,
    cachePort = ports.repoCache,
    credentialsPort = credentials,
    cliExecutor = cliExecutor,
    workspaceCleaner = workspaceCleaner,
    config = settings.jobConfig,
    jobContext = MdcJobContext,
)
