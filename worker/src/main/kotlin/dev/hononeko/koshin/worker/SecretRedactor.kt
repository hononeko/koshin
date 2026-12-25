package dev.hononeko.koshin.worker

import net.logstash.logback.mask.ValueMasker
import tools.jackson.core.TokenStreamContext
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Scrubs credentials from what the worker logs. Renovate redacts its own log fields, but not what child tools
 * (`git`, `npm`, `gpg`) print, and koshin's own error messages could carry a token too. Replaces the tokens of the runs
 * in progress ([track], including Base64/URL-encoded forms) and anything shaped like a GitHub or GitLab token.
 */
class SecretRedactor {
    /** Each secret variant with the number of runs using it: concurrent runs of one installation share its token. */
    private val active = ConcurrentHashMap<String, Int>()

    /** Redacts [secret] (and its Base64 basic-auth / URL-encoded forms) until the returned handle is closed. */
    fun track(secret: String): AutoCloseable {
        if (secret.length < MIN_SECRET_LENGTH) return AutoCloseable {}
        val variants = variantsOf(secret)
        variants.forEach { variant -> active.merge(variant, 1, Int::plus) }
        val closed = AtomicBoolean()
        return AutoCloseable {
            if (closed.compareAndSet(false, true)) {
                variants.forEach { variant ->
                    active.computeIfPresent(variant) { _, runs -> (runs - 1).takeIf { it > 0 } }
                }
            }
        }
    }

    fun hasTrackedSecrets(): Boolean = active.isNotEmpty()

    fun containsSecret(text: String): Boolean = active.keys.any { it in text } || PATTERN.containsMatchIn(text)

    fun redact(text: String): String {
        // Longest first, so a secret that contains another is replaced whole
        val exact = active.keys.filter { it in text }.sortedByDescending { it.length }
            .fold(text) { redacted, secret -> redacted.replace(secret, REDACTED) }
        return PATTERN.replace(exact) { match ->
            val prefix = match.groupValues.drop(1).firstOrNull { it.isNotEmpty() }.orEmpty()
            prefix + REDACTED
        }
    }

    private fun variantsOf(secret: String): Set<String> = buildSet {
        add(secret)
        val urlEncoded = URLEncoder.encode(secret, StandardCharsets.UTF_8)
        if (urlEncoded != secret) add(urlEncoded)
        val encoder = Base64.getEncoder()
        add(encoder.encodeToString("x-access-token:$secret".toByteArray(StandardCharsets.UTF_8)))
        add(encoder.encodeToString("oauth2:$secret".toByteArray(StandardCharsets.UTF_8)))
    }

    companion object {
        /** Renovate's own placeholder. */
        const val REDACTED = "**redacted**"

        /** Shorter isn't a real token, and replacing it everywhere would mangle the logs. */
        private const val MIN_SECRET_LENGTH = 8

        /** GitHub/GitLab tokens, Git URL credentials, and Authorization headers. */
        private val PATTERN = Regex(
            listOf(
                """(x-access-token:)[^@\s"']+""",
                """(oauth2:)[^@\s"']+""",
                """(?i)(Authorization:\s*(?:Bearer|Basic)\s+)[A-Za-z0-9._~+/=-]+""",
                "ghs_[A-Za-z0-9_]+",
                "ghp_[A-Za-z0-9_]+",
                "gho_[A-Za-z0-9_]+",
                "ghu_[A-Za-z0-9_]+",
                "ghr_[A-Za-z0-9_]+",
                "github_pat_[A-Za-z0-9_]+",
                "glpat-[A-Za-z0-9_-]+",
                "gldt-[A-Za-z0-9_-]+",
                "glrt-[A-Za-z0-9_-]+",
                "glcbt-[A-Za-z0-9_-]+",
            ).joinToString("|"),
        )

        /** The worker's redactor, which [RenovateProcessExecutor] tracks run tokens with and the logs go through. */
        val shared = SecretRedactor()
    }
}

/** Runs every string value the worker logs through [SecretRedactor.shared] (`logback.xml`). */
class SecretValueMasker : ValueMasker {
    override fun mask(context: TokenStreamContext, value: Any?): Any? =
        (value as? String)?.let { text -> SecretRedactor.shared.redact(text).takeIf { it != text } }
}
