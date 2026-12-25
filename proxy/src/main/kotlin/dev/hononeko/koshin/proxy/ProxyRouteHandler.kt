package dev.hononeko.koshin.proxy

import dev.hononeko.koshin.core.model.Platform
import dev.hononeko.koshin.core.model.RepoRef
import dev.hononeko.koshin.core.model.RepoTarget
import dev.hononeko.koshin.core.model.TriggerReason
import dev.hononeko.koshin.core.ports.EnqueueDecision
import dev.hononeko.koshin.core.ports.RepositoryDiscoveryPort
import dev.hononeko.koshin.core.usecase.IngestWebhookUseCase
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.request.header
import io.ktor.server.response.respond
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.SerializationException
import org.slf4j.LoggerFactory

internal class ProxyRouteHandler(
    private val config: ProxyConfig,
    private val eventFilter: WebhookEventFilter,
    private val ingestUseCase: IngestWebhookUseCase,
    private val discoveryPort: RepositoryDiscoveryPort?,
    private val gitHubApp: ProxyGitHubApp = ProxyGitHubApp(),
    private val metrics: ProxyMetrics = ProxyMetrics(),
) {
    private val logger = LoggerFactory.getLogger(ProxyRouteHandler::class.java)

    suspend fun handleGitHubWebhook(call: ApplicationCall) {
        if (!config.isPlatformEnabled(Platform.GITHUB)) {
            call.respond(HttpStatusCode.Forbidden, ErrorResponse("GitHub platform is not enabled"))
            return
        }

        val signatureHeader = call.request.header("X-Hub-Signature-256")
        val deliveryIdHeader = call.request.header("X-GitHub-Delivery")
        if (config.githubWebhookSecret.isNullOrBlank() ||
            !SignatureVerifier.isValidGitHubSignatureFormat(signatureHeader)
        ) {
            logger.warn(
                "Rejected GitHub webhook (delivery={}) due to missing secret or malformed X-Hub-Signature-256",
                deliveryIdHeader,
            )
            metrics.recordWebhook("github", "rejected")
            call.respond(HttpStatusCode.Forbidden, ErrorResponse("Invalid webhook signature"))
        } else {
            val payloadBytes = call.receiveBoundedBytes(config.maxRequestBodyBytes) ?: return
            if (!SignatureVerifier.verifyGitHubSignature(payloadBytes, signatureHeader, config.githubWebhookSecret)) {
                logger.warn(
                    "Rejected GitHub webhook (delivery={}) due to invalid X-Hub-Signature-256",
                    deliveryIdHeader,
                )
                metrics.recordWebhook("github", "rejected")
                call.respond(HttpStatusCode.Forbidden, ErrorResponse("Invalid webhook signature"))
            } else {
                val eventHeader = call.request.header("X-GitHub-Event")
                val rawPayload = payloadBytes.toString(Charsets.UTF_8)
                processWebhookDecision(
                    call = call,
                    platform = Platform.GITHUB,
                    deliveryId = deliveryIdHeader,
                    decision = eventFilter.evaluateGitHub(eventHeader, rawPayload),
                )
            }
        }
    }

    suspend fun handleGitLabWebhook(call: ApplicationCall) {
        if (!config.isPlatformEnabled(Platform.GITLAB)) {
            call.respond(HttpStatusCode.Forbidden, ErrorResponse("GitLab platform is not enabled"))
            return
        }

        val tokenHeader = call.request.header("X-Gitlab-Token")
        if (!SignatureVerifier.verifyGitLabToken(tokenHeader, config.gitlabWebhookSecret)) {
            logger.warn("Rejected GitLab webhook due to invalid or missing X-Gitlab-Token")
            metrics.recordWebhook("gitlab", "rejected")
            call.respond(HttpStatusCode.Forbidden, ErrorResponse("Invalid webhook token"))
        } else {
            val payloadBytes = call.receiveBoundedBytes(config.maxRequestBodyBytes) ?: return
            val eventHeader = call.request.header("X-Gitlab-Event")
            val deliveryIdHeader = call.request.header("X-Gitlab-Event-UUID")
            val rawPayload = payloadBytes.toString(Charsets.UTF_8)

            processWebhookDecision(
                call = call,
                platform = Platform.GITLAB,
                deliveryId = deliveryIdHeader,
                decision = eventFilter.evaluateGitLab(eventHeader, rawPayload),
            )
        }
    }

    suspend fun handleTriggerRequest(call: ApplicationCall) {
        val authHeader = call.request.header("Authorization")
        if (!SignatureVerifier.verifyBearerToken(authHeader, config.internalTriggerToken)) {
            logger.warn("Rejected /api/v1/trigger request due to invalid or missing Bearer token")
            call.respond(HttpStatusCode.Unauthorized, ErrorResponse("Unauthorized"))
            return
        }

        val bodyBytes = call.receiveBoundedBytes(config.maxRequestBodyBytes) ?: return
        val rawBody = bodyBytes.toString(Charsets.UTF_8)
        val targets = resolveTriggerRepositories(call, rawBody)
        if (targets != null) {
            // Accounts that may not use the GitHub App get no runs, whoever asks
            val resolved = resolveGitHubTargets(call, targets)
            if (resolved != null) {
                enqueueScheduledRepositories(call, resolved)
            }
        }
    }

    @Suppress("TooGenericExceptionCaught")
    private suspend fun resolveGitHubTargets(call: ApplicationCall, targets: List<RepoTarget>): List<RepoTarget>? =
        try {
            gitHubApp.resolveTargets(targets)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Failed to resolve trigger targets", e)
            call.respond(HttpStatusCode.ServiceUnavailable, ErrorResponse("Target resolution failed"))
            null
        }

    private suspend fun processWebhookDecision(
        call: ApplicationCall,
        platform: Platform,
        deliveryId: String?,
        decision: WebhookDecision,
    ) {
        when (decision) {
            is WebhookDecision.Malformed -> {
                metrics.recordWebhook(platform.name, "malformed")
                call.respond(HttpStatusCode.BadRequest, ErrorResponse(decision.reason))
            }

            is WebhookDecision.Ignore -> {
                metrics.recordWebhook(platform.name, "ignored")
                logger.debug("Filtered {} webhook (delivery={}): {}", platform, deliveryId, decision.reason)
                call.respond(
                    HttpStatusCode.Accepted,
                    WebhookResponse(status = "ignored", enqueued = false, reason = decision.reason),
                )
            }

            is WebhookDecision.Enqueue -> {
                if (isAllowed(platform, decision.account)) {
                    val installationId = scoped(decision.installationId)
                    enqueueWebhookEvent(call, platform, decision.repository, deliveryId, installationId)
                } else {
                    respondDisallowed(call, decision.account)
                }
            }

            is WebhookDecision.EnqueueInstalled -> {
                if (!isAllowed(platform, decision.account)) {
                    if (decision.newInstallation && decision.installationId != null && decision.account != null) {
                        applyDisallowedAction(decision.installationId, decision.account)
                    }
                    respondDisallowed(call, decision.account)
                } else if (decision.repositories.isEmpty()) {
                    call.respond(
                        HttpStatusCode.Accepted,
                        WebhookResponse(status = "ignored", enqueued = false, reason = "no repositories to run"),
                    )
                } else {
                    val installationId = scoped(decision.installationId)
                    enqueueInstalledRepositories(call, decision.repositories, deliveryId, installationId)
                }
            }

            is WebhookDecision.InstallationGone -> {
                logger.info("GitHub App installation {} gone ({})", decision.installationId, decision.reason)
                gitHubApp.onInstallationGone(decision.installationId)
                call.respond(
                    HttpStatusCode.Accepted,
                    WebhookResponse(status = "ignored", enqueued = false, reason = decision.reason),
                )
            }
        }
    }

    /** The installation a webhook names, if jobs run as the App's installations; else the token's scope. */
    private fun scoped(installationId: Long?): Long? = installationId?.takeIf { gitHubApp.usesInstallations }

    @Suppress("TooGenericExceptionCaught")
    private suspend fun enqueueWebhookEvent(
        call: ApplicationCall,
        platform: Platform,
        repository: String,
        deliveryId: String?,
        installationId: Long?,
    ) {
        val validatedRepo = try {
            RepoRef(platform, repository.trim())
        } catch (e: IllegalArgumentException) {
            logger.warn("Invalid {} repository format '{}': {}", platform, repository, e.message)
            call.respond(HttpStatusCode.BadRequest, ErrorResponse(e.message ?: "Invalid repository"))
            return
        }

        try {
            val result = ingestUseCase.execute(
                platform = validatedRepo.platform,
                repository = validatedRepo.repository,
                deliveryId = deliveryId,
                triggerReason = TriggerReason.WEBHOOK,
                installationId = installationId,
            )
            val response = recordWebhookOutcome(validatedRepo, result.decision, result.event.deliveryId)
            call.respond(HttpStatusCode.Accepted, response)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            metrics.recordWebhook(platform.name, "error")
            logger.error("Failed to publish {} webhook job for {}", platform, validatedRepo.repository, e)
            call.respond(HttpStatusCode.ServiceUnavailable, ErrorResponse("Queue unavailable"))
        }
    }

    private fun recordWebhookOutcome(repo: RepoRef, decision: EnqueueDecision, deliveryId: String): WebhookResponse =
        when (decision) {
            EnqueueDecision.ENQUEUE -> {
                metrics.recordWebhook(repo.platform.name, "enqueued")
                logger.info("Enqueued {} webhook for {} (delivery={})", repo.platform, repo.repository, deliveryId)
                WebhookResponse(status = "accepted", enqueued = true, deliveryId = deliveryId)
            }

            EnqueueDecision.ALREADY_QUEUED -> {
                metrics.recordWebhook(repo.platform.name, "already_queued")
                logger.info(
                    "Coalesced {} webhook for {} (delivery={}): already queued",
                    repo.platform,
                    repo.repository,
                    deliveryId,
                )
                coalesced(deliveryId, "a job is already queued")
            }

            EnqueueDecision.MARKED_DIRTY -> {
                metrics.recordWebhook(repo.platform.name, "marked_dirty")
                logger.info(
                    "Coalesced {} webhook for {} (delivery={}): marked dirty for follow-up",
                    repo.platform,
                    repo.repository,
                    deliveryId,
                )
                coalesced(deliveryId, "a run is in progress")
            }
        }

    private fun coalesced(deliveryId: String, reason: String) =
        WebhookResponse(status = "coalesced", enqueued = false, deliveryId = deliveryId, reason = reason)

    /**
     * Whether the account a webhook is about may use the GitHub App (`GITHUB_APP_ALLOWED_ACCOUNTS`). Fails
     * closed: with an allow-list, a GitHub webhook that names no account isn't allowed. GitLab's never name one.
     */
    private suspend fun isAllowed(platform: Platform, account: WebhookAccount?): Boolean {
        val policy = gitHubApp.policy
        return platform != Platform.GITHUB || policy == null ||
            (account != null && policy.isAllowed(account.id, account.login))
    }

    private suspend fun respondDisallowed(call: ApplicationCall, account: WebhookAccount?) {
        logger.info("Ignoring a GitHub webhook from {}: the account isn't allowed", account)
        call.respond(
            HttpStatusCode.Accepted,
            WebhookResponse(status = "ignored", enqueued = false, reason = "account $account is not allowed"),
        )
    }

    /** `GITHUB_APP_DISALLOWED_ACTION` on a new installation by an account that isn't allowed; failures are logged. */
    @Suppress("TooGenericExceptionCaught")
    private suspend fun applyDisallowedAction(installationId: Long, account: WebhookAccount) {
        try {
            gitHubApp.onDisallowedInstallation(installationId, account)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.warn("Could not apply the disallowed action to installation {} of {}", installationId, account, e)
        }
    }

    /** One scheduled run per repository the App was just installed on; the delivery ID dedupes a redelivery. */
    @Suppress("TooGenericExceptionCaught")
    private suspend fun enqueueInstalledRepositories(
        call: ApplicationCall,
        repositories: List<String>,
        deliveryId: String?,
        installationId: Long?,
    ) {
        val repos = try {
            repositories.map { RepoRef(Platform.GITHUB, it.trim()) }
        } catch (e: IllegalArgumentException) {
            call.respond(HttpStatusCode.BadRequest, ErrorResponse(e.message ?: "Invalid repository"))
            return
        }
        try {
            val published = repos.count { repo ->
                ingestUseCase.execute(
                    platform = repo.platform,
                    repository = repo.repository,
                    deliveryId = deliveryId,
                    triggerReason = TriggerReason.SCHEDULE,
                    installationId = installationId,
                ).published
            }
            logger.info("GitHub App installed on {} repositories; enqueued initial runs for {}", repos.size, published)
            call.respond(
                HttpStatusCode.Accepted,
                WebhookResponse(status = "accepted", enqueued = published > 0, deliveryId = deliveryId),
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Failed to publish initial runs for a GitHub App installation", e)
            call.respond(HttpStatusCode.ServiceUnavailable, ErrorResponse("Queue unavailable"))
        }
    }

    /** One target per repository, a discovered one (which knows its installation) over a requested one. */
    private suspend fun resolveTriggerRepositories(call: ApplicationCall, rawBody: String): List<RepoTarget>? {
        val parsedRequest = parseAndValidateTriggerRequest(call, rawBody) ?: return null
        val discovered = if (parsedRequest.discover) discoverEnabledRepositories(call) else emptyList()
        return discovered?.let { found ->
            val known = found.associateBy { it.repo }
            val explicit = parsedRequest.explicitRepos.map { repo -> known[repo] ?: RepoTarget(repo) }
            (explicit + found).distinctBy { it.repo }
        }
    }

    private data class ValidatedTriggerInput(val explicitRepos: List<RepoRef>, val discover: Boolean)

    private suspend fun parseAndValidateTriggerRequest(
        call: ApplicationCall,
        rawBody: String,
    ): ValidatedTriggerInput? = try {
        val triggerRequest = ProxyJson.decodeFromString(TriggerRequest.serializer(), rawBody)
        require(triggerRequest.repositories.isNotEmpty() || triggerRequest.discover) {
            "Trigger request must specify non-empty 'repositories' or 'discover: true'"
        }
        val explicitRepos = triggerRequest.repositories.map { item ->
            val platform = Platform.fromString(item.platform)
            require(config.isPlatformEnabled(platform)) {
                "Platform '${platform.name.lowercase()}' is not enabled"
            }
            RepoRef(platform, item.repository.trim())
        }
        ValidatedTriggerInput(explicitRepos, triggerRequest.discover)
    } catch (e: SerializationException) {
        logger.warn("Malformed /api/v1/trigger JSON payload: {}", e.message)
        call.respond(HttpStatusCode.BadRequest, ErrorResponse("Malformed trigger request payload"))
        null
    } catch (e: IllegalArgumentException) {
        logger.warn("Invalid /api/v1/trigger request: {}", e.message)
        call.respond(HttpStatusCode.BadRequest, ErrorResponse(e.message ?: "Invalid trigger request"))
        null
    }

    @Suppress("TooGenericExceptionCaught")
    private suspend fun discoverEnabledRepositories(call: ApplicationCall): List<RepoTarget>? {
        val port = discoveryPort
        if (port == null) {
            logger.warn("Rejected /api/v1/trigger discover=true because repository discovery is not configured")
            call.respond(
                HttpStatusCode.ServiceUnavailable,
                ErrorResponse("Repository discovery is not configured"),
            )
            return null
        }
        return try {
            port.discover().filter { config.isPlatformEnabled(it.repo.platform) }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Repository discovery failed during /api/v1/trigger", e)
            call.respond(
                HttpStatusCode.InternalServerError,
                ErrorResponse("Repository discovery failed"),
            )
            null
        }
    }

    @Suppress("TooGenericExceptionCaught")
    private suspend fun enqueueScheduledRepositories(call: ApplicationCall, targets: List<RepoTarget>) {
        try {
            val published = targets.count { target ->
                ingestUseCase.execute(
                    platform = target.repo.platform,
                    repository = target.repo.repository,
                    deliveryId = null,
                    triggerReason = TriggerReason.SCHEDULE,
                    installationId = scoped(target.installationId),
                ).published
            }
            call.respond(
                HttpStatusCode.Accepted,
                TriggerResponse(status = "accepted", enqueued = published, coalesced = targets.size - published),
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logger.error("Failed to publish scheduled trigger jobs", e)
            call.respond(HttpStatusCode.ServiceUnavailable, ErrorResponse("Queue unavailable"))
        }
    }
}
