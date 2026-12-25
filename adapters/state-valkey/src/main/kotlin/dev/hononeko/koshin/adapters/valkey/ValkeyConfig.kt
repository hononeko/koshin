package dev.hononeko.koshin.adapters.valkey

import dev.hononeko.koshin.core.model.CredentialScope
import dev.hononeko.koshin.core.model.RepoRef
import io.lettuce.core.RedisURI
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

data class ValkeyConfig(
    val valkeyUrl: String = DEFAULT_VALKEY_URL,
    val keyPrefix: String = DEFAULT_KEY_PREFIX,
    val lockReplicaAckTimeoutMs: Long = DEFAULT_LOCK_REPLICA_ACK_TIMEOUT_MS,
    val commandTimeout: Duration = DEFAULT_COMMAND_TIMEOUT,
    /** Sentinel's own password: Lettuce applies a `redis-sentinel://` URL's password to the data nodes only. */
    val sentinelPassword: String? = null,
    /** ACL user for Sentinel (the official Valkey chart's is `sentinel`); the default user when null. */
    val sentinelUsername: String? = null,
) {
    init {
        require(valkeyUrl.isNotBlank()) { "valkeyUrl cannot be blank" }
        require(keyPrefix.isNotBlank()) { "keyPrefix cannot be blank" }
        require(!keyPrefix.contains('{') && !keyPrefix.contains('}')) {
            "keyPrefix cannot contain '{' or '}': '$keyPrefix'"
        }
        require(lockReplicaAckTimeoutMs >= 0) { "lockReplicaAckTimeoutMs must be >= 0" }
        require(commandTimeout.isFinite() && commandTimeout.isPositive()) {
            "commandTimeout must be positive and finite: $commandTimeout"
        }
        require(lockReplicaAckTimeoutMs == 0L || lockReplicaAckTimeoutMs < commandTimeout.inWholeMilliseconds) {
            "lockReplicaAckTimeoutMs ($lockReplicaAckTimeoutMs) must be < commandTimeout ($commandTimeout)"
        }
        require(sentinelPassword == null || sentinelPassword.isNotEmpty()) { "sentinelPassword cannot be empty" }
        require(sentinelUsername == null || sentinelUsername.isNotBlank()) { "sentinelUsername cannot be blank" }
        require(sentinelUsername == null || sentinelPassword != null) { "sentinelUsername needs a sentinelPassword" }
        toRedisUri()
    }

    fun toRedisUri(): RedisURI {
        val uri = RedisURI.create(valkeyUrl)
        if (!hasExplicitTimeoutQueryParam(valkeyUrl)) {
            val timeout = commandTimeout.toJavaDuration()
            uri.timeout = timeout
            uri.sentinels.forEach { sentinel -> sentinel.timeout = timeout }
        }
        sentinelPassword?.let { password ->
            uri.sentinels.forEach { sentinel ->
                if (sentinelUsername == null) {
                    sentinel.setAuthentication(password)
                } else {
                    sentinel.setAuthentication(sentinelUsername, password)
                }
            }
        }
        return uri
    }

    override fun toString(): String = "ValkeyConfig(valkeyUrl=${redactUrl(valkeyUrl)}, " +
        "keyPrefix=$keyPrefix, lockReplicaAckTimeoutMs=$lockReplicaAckTimeoutMs, commandTimeout=$commandTimeout, " +
        "sentinelUsername=$sentinelUsername, sentinelPassword=${if (sentinelPassword == null) "null" else "***"})"

    fun lockKeyFor(repo: RepoRef): String = "$keyPrefix:{${repo.platform.name.lowercase()}:${repo.repository}}:lock"

    fun dirtyKeyFor(repo: RepoRef): String = "$keyPrefix:{${repo.platform.name.lowercase()}:${repo.repository}}:dirty"

    fun queuedKeyFor(repo: RepoRef): String = "$keyPrefix:{${repo.platform.name.lowercase()}:${repo.repository}}:queued"

    /** A credential scope's run slots, cooldown or backoff counter: `koshin:{throttle:github:pat}:slots`. */
    fun throttleKeyFor(scope: CredentialScope, name: String): String = "$keyPrefix:{throttle:$scope}:$name"

    /** The run slots of all scopes together (`MAX_CONCURRENT_RUNS_GLOBAL`). */
    fun globalSlotsKey(): String = "$keyPrefix:{throttle:global}:slots"

    /** Leases of live warm workers. */
    fun warmWorkersKey(): String = "$keyPrefix:{workers}:warm"

    /** Lease of the proxy replica dispatching workers. */
    fun dispatcherLeaderKey(): String = "$keyPrefix:{dispatcher}:leader"

    companion object {
        const val DEFAULT_VALKEY_URL = "redis://koshin-valkey:6379"
        private val USER_INFO = Regex("(?<=://)[^@/]+@")
        private val QUERY_SECRET = Regex("(?i)(?<=([?&;](?:password|sentinelPassword)=))[^&;]+")

        private fun redactUrl(url: String): String = url
            .replace(USER_INFO, "***@")
            .replace(QUERY_SECRET, "***")
        const val DEFAULT_KEY_PREFIX = "koshin"
        const val DEFAULT_LOCK_REPLICA_ACK_TIMEOUT_MS = 0L
        const val DEFAULT_COMMAND_TIMEOUT_SECONDS = 5L
        val DEFAULT_COMMAND_TIMEOUT: Duration = DEFAULT_COMMAND_TIMEOUT_SECONDS.seconds

        fun fromEnv(env: Map<String, String> = System.getenv()): ValkeyConfig = ValkeyConfig(
            valkeyUrl = env["VALKEY_URL"] ?: DEFAULT_VALKEY_URL,
            keyPrefix = env["VALKEY_KEY_PREFIX"] ?: DEFAULT_KEY_PREFIX,
            lockReplicaAckTimeoutMs = parseEnvLong(
                env,
                "LOCK_REPLICA_ACK_TIMEOUT_MS",
                DEFAULT_LOCK_REPLICA_ACK_TIMEOUT_MS,
            ),
            commandTimeout = parseEnvLong(
                env,
                "VALKEY_COMMAND_TIMEOUT_SECONDS",
                DEFAULT_COMMAND_TIMEOUT_SECONDS,
            ).seconds,
            sentinelPassword = env["VALKEY_SENTINEL_PASSWORD"]?.takeIf { it.isNotEmpty() },
            sentinelUsername = env["VALKEY_SENTINEL_USERNAME"]?.takeIf { it.isNotBlank() },
        )

        private fun parseEnvLong(env: Map<String, String>, key: String, default: Long): Long = env[key]?.let { raw ->
            requireNotNull(raw.toLongOrNull()) { "Invalid long for $key: '$raw'" }
        } ?: default

        private fun hasExplicitTimeoutQueryParam(url: String): Boolean {
            val query = url.substringAfter('?', "")
            if (query.isEmpty()) return false
            return query.split('&', ';').any { param ->
                param.substringBefore('=').equals("timeout", ignoreCase = true)
            }
        }
    }
}
