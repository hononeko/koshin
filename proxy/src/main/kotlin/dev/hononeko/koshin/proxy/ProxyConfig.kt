package dev.hononeko.koshin.proxy

import dev.hononeko.koshin.core.model.Platform
import dev.hononeko.koshin.core.usecase.IngestConfig
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

data class ProxyConfig(
    val port: Int = DEFAULT_PORT,
    val http2Enabled: Boolean = DEFAULT_HTTP2_ENABLED,
    val platforms: Set<Platform> = DEFAULT_PLATFORMS,
    val natsUrl: String = DEFAULT_NATS_URL,
    val githubWebhookSecret: String? = null,
    val gitlabWebhookSecret: String? = null,
    val internalTriggerToken: String? = null,
    val sweepRepositoriesFile: String? = null,
    val botLogins: Set<String> = DEFAULT_BOT_LOGINS,
    val publishRetryBaseDelay: Duration = DEFAULT_PUBLISH_RETRY_BASE_DELAY,
    val publishRetryBudget: Duration = DEFAULT_PUBLISH_RETRY_BUDGET,
    val maxRequestBodyBytes: Int = DEFAULT_MAX_REQUEST_BODY_BYTES,
    val requestReadTimeoutSeconds: Int = DEFAULT_REQUEST_READ_TIMEOUT_SECONDS,
    val ingest: IngestConfig = IngestConfig(),
    val dispatcher: DispatcherConfig = DispatcherConfig(),
    /** `RENOVATE_PUBLIC_KEY_PATH`: the OpenPGP public key served at `GET /api/v1/encryption-key`. */
    val publicKeyPath: String? = null,
) {
    init {
        require(port in 0..MAX_PORT) { "port must be in 0..$MAX_PORT: $port" }
        require(platforms.isNotEmpty()) { "platforms cannot be empty" }
        require(natsUrl.isNotBlank()) { "natsUrl cannot be blank" }
        require(!publishRetryBaseDelay.isNegative() && publishRetryBaseDelay.isFinite()) {
            "publishRetryBaseDelay must be non-negative and finite: $publishRetryBaseDelay"
        }
        require(!publishRetryBudget.isNegative() && publishRetryBudget.isFinite()) {
            "publishRetryBudget must be non-negative and finite: $publishRetryBudget"
        }
        require(!publishRetryBudget.isPositive() || publishRetryBaseDelay.isPositive()) {
            "publishRetryBaseDelay must be positive when publishRetryBudget > 0"
        }
        require(maxRequestBodyBytes > 0) { "maxRequestBodyBytes must be > 0: $maxRequestBodyBytes" }
        require(requestReadTimeoutSeconds > 0) {
            "requestReadTimeoutSeconds must be > 0: $requestReadTimeoutSeconds"
        }
    }

    fun isPlatformEnabled(platform: Platform): Boolean = platform in platforms

    override fun toString(): String = "ProxyConfig(port=$port, http2Enabled=$http2Enabled, platforms=$platforms, " +
        "natsUrl=${redactUrl(natsUrl)}, githubWebhookSecret=${redacted(githubWebhookSecret)}, " +
        "gitlabWebhookSecret=${redacted(gitlabWebhookSecret)}, " +
        "internalTriggerToken=${redacted(internalTriggerToken)}, sweepRepositoriesFile=$sweepRepositoriesFile, " +
        "botLogins=$botLogins, publishRetryBaseDelay=$publishRetryBaseDelay, " +
        "publishRetryBudget=$publishRetryBudget, maxRequestBodyBytes=$maxRequestBodyBytes, " +
        "requestReadTimeoutSeconds=$requestReadTimeoutSeconds, ingest=$ingest, dispatcher=$dispatcher, " +
        "publicKeyPath=$publicKeyPath)"

    private fun redacted(secret: String?): String = if (secret == null) "null" else "***"

    private fun redactUrl(url: String): String = url.replace(URL_CREDENTIALS, "://***@")

    companion object {
        private val URL_CREDENTIALS = Regex("://[^/@]+@")
        const val DEFAULT_PORT = 8080
        const val MAX_PORT = 65535
        const val DEFAULT_HTTP2_ENABLED = true
        const val DEFAULT_NATS_URL = "nats://koshin-nats:4222"
        const val DEFAULT_MAX_REQUEST_BODY_BYTES = 10 * 1024 * 1024
        const val DEFAULT_REQUEST_READ_TIMEOUT_SECONDS = 15
        val DEFAULT_PLATFORMS: Set<Platform> = setOf(Platform.GITHUB)
        val DEFAULT_BOT_LOGINS: Set<String> = setOf("renovate[bot]", "renovate", "renovate-bot")
        val DEFAULT_PUBLISH_RETRY_BASE_DELAY: Duration = 100.milliseconds
        val DEFAULT_PUBLISH_RETRY_BUDGET: Duration = 5.seconds

        fun fromEnv(env: Map<String, String> = System.getenv()): ProxyConfig {
            val port = env["PORT"]?.let { raw ->
                requireNotNull(raw.trim().toIntOrNull()) { "Invalid integer for PORT: '$raw'" }
            } ?: DEFAULT_PORT

            val http2Enabled = env["HTTP2_ENABLED"]?.let { raw ->
                requireNotNull(raw.trim().lowercase().toBooleanStrictOrNull()) {
                    "Invalid boolean for HTTP2_ENABLED: '$raw'"
                }
            } ?: DEFAULT_HTTP2_ENABLED

            val platforms = parsePlatforms(env["PLATFORMS"])
            val natsUrl = env["NATS_URL"]?.takeIf { it.isNotBlank() } ?: DEFAULT_NATS_URL

            val botLogins = parseBotLogins(env)

            return ProxyConfig(
                port = port,
                http2Enabled = http2Enabled,
                platforms = platforms,
                natsUrl = natsUrl,
                githubWebhookSecret = env["GITHUB_WEBHOOK_SECRET"]?.takeIf { it.isNotBlank() },
                gitlabWebhookSecret = env["GITLAB_WEBHOOK_SECRET"]?.takeIf { it.isNotBlank() },
                internalTriggerToken = env["INTERNAL_TRIGGER_TOKEN"]?.takeIf { it.isNotBlank() },
                sweepRepositoriesFile = env["SWEEP_REPOSITORIES_FILE"]?.takeIf { it.isNotBlank() },
                botLogins = botLogins,
                ingest = ingestFromEnv(env),
                dispatcher = dispatcherFromEnv(env),
                publicKeyPath = env["RENOVATE_PUBLIC_KEY_PATH"]?.trim()?.takeIf { it.isNotEmpty() },
            )
        }

        private fun dispatcherFromEnv(env: Map<String, String>): DispatcherConfig {
            val defaults = DispatcherConfig()
            val runsGlobal = env.int("MAX_CONCURRENT_RUNS_GLOBAL") ?: defaults.maxRunsGlobal
            return DispatcherConfig(
                enabled = env["WORKER_DISPATCHER_ENABLED"]?.takeIf { it.isNotBlank() }?.let { raw ->
                    requireNotNull(raw.trim().lowercase().toBooleanStrictOrNull()) {
                        "Invalid boolean for WORKER_DISPATCHER_ENABLED: '$raw'"
                    }
                } ?: defaults.enabled,
                podTemplateName = env["WORKER_POD_TEMPLATE_NAME"]?.takeIf { it.isNotBlank() }
                    ?: defaults.podTemplateName,
                namespace = env["POD_NAMESPACE"]?.takeIf { it.isNotBlank() },
                // More workers than run slots would only wait for one
                maxWorkers = env.int("WORKER_MAX_REPLICAS") ?: runsGlobal,
                // The per-platform cap of earlier versions is the per-credential one now
                maxRunsPerCredential = (
                    env.int("MAX_CONCURRENT_RUNS_PER_CREDENTIAL") ?: env.int("MAX_CONCURRENT_RUNS_PER_PLATFORM")
                    ) ?: defaults.maxRunsPerCredential,
                maxRunsGlobal = runsGlobal,
                minWarmWorkers = env.int("MIN_WARM_WORKERS") ?: defaults.minWarmWorkers,
                interval = env.long("WORKER_DISPATCH_INTERVAL_SECONDS")?.seconds ?: defaults.interval,
                jobActiveDeadline = env.long("WORKER_JOB_ACTIVE_DEADLINE_SECONDS")?.seconds
                    ?: defaults.jobActiveDeadline,
                jobTtlAfterFinished = env.long("WORKER_JOB_TTL_SECONDS")?.seconds ?: defaults.jobTtlAfterFinished,
            )
        }

        private fun ingestFromEnv(env: Map<String, String>): IngestConfig {
            val defaults = IngestConfig()
            return IngestConfig(
                queuedTtl = env.long("QUEUED_TTL_SECONDS")?.seconds ?: defaults.queuedTtl,
                dirtyTtl = env.long("DIRTY_TTL_SECONDS")?.seconds ?: defaults.dirtyTtl,
                coalesceTimeout = env.long("COALESCE_TIMEOUT_MS")?.milliseconds ?: defaults.coalesceTimeout,
            )
        }

        private fun Map<String, String>.int(key: String): Int? = this[key]?.takeIf { it.isNotBlank() }?.let { raw ->
            requireNotNull(raw.trim().toIntOrNull()) { "Invalid integer for $key: '$raw'" }
        }

        private fun Map<String, String>.long(key: String): Long? = this[key]?.takeIf { it.isNotBlank() }?.let { raw ->
            requireNotNull(raw.trim().toLongOrNull()) { "Invalid integer for $key: '$raw'" }
        }

        private fun parsePlatforms(raw: String?): Set<Platform> {
            if (raw.isNullOrBlank()) {
                return DEFAULT_PLATFORMS
            }
            val parsed = raw.split(',')
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .map { token -> Platform.fromString(token) }
                .toSet()
            require(parsed.isNotEmpty()) { "PLATFORMS must specify at least one platform: '$raw'" }
            return parsed
        }

        private fun parseBotLogins(env: Map<String, String>): Set<String> {
            val configured = buildSet {
                addAll(DEFAULT_BOT_LOGINS)
                env["RENOVATE_BOT_LOGINS"]?.split(',')
                    ?.map { it.trim().lowercase() }
                    ?.filter { it.isNotEmpty() }
                    ?.let { addAll(it) }
                env["GITHUB_BOT_LOGIN"]?.trim()?.lowercase()?.takeIf { it.isNotEmpty() }?.let { add(it) }
                env["GITLAB_BOT_LOGIN"]?.trim()?.lowercase()?.takeIf { it.isNotEmpty() }?.let { add(it) }
            }
            return configured
        }
    }
}
