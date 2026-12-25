package dev.hononeko.koshin.adapters.nats

import dev.hononeko.koshin.core.model.CredentialScope
import dev.hononeko.koshin.core.model.Platform
import dev.hononeko.koshin.core.model.RenovateJobEvent
import dev.hononeko.koshin.core.ports.JobDelivery
import dev.hononeko.koshin.core.ports.JobQueueConsumer
import io.nats.client.Connection
import io.nats.client.JetStream
import io.nats.client.JetStreamSubscription
import io.nats.client.Message
import io.nats.client.PublishOptions
import io.nats.client.PullSubscribeOptions
import io.nats.client.impl.Headers
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.SerializationException
import kotlinx.serialization.json.Json
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import kotlin.time.Duration
import kotlin.time.toJavaDuration

class NatsJobQueueConsumer(
    private val js: JetStream,
    private val config: NatsConfig = NatsConfig(),
    private val json: Json = Json { ignoreUnknownKeys = true },
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
) : JobQueueConsumer,
    AutoCloseable {
    constructor(
        connection: Connection,
        config: NatsConfig = NatsConfig(),
        json: Json = Json { ignoreUnknownKeys = true },
        ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    ) : this(connection.jetStream(), config, json, ioDispatcher)

    private val logger = LoggerFactory.getLogger(NatsJobQueueConsumer::class.java)
    private val subscriptions = ConcurrentHashMap<CredentialScope, JetStreamSubscription>()

    override suspend fun fetchNext(scope: CredentialScope, timeout: Duration): JobDelivery? {
        if (timeout <= Duration.ZERO) {
            return null
        }

        return withContext(ioDispatcher) {
            val sub = getSubscription(scope)
            val msg = try {
                sub.fetch(1, timeout.toJavaDuration()).firstOrNull()
            } catch (@Suppress("TooGenericExceptionCaught") e: Exception) {
                // e.g. the consumer was deleted: bind again next time
                forget(scope, sub)
                throw e
            } ?: return@withContext null
            parseDeliveryOrHandlePoisonPill(msg, scope.platform)
        }
    }

    private fun forget(scope: CredentialScope, sub: JetStreamSubscription) {
        if (subscriptions.remove(scope, sub)) {
            val _ = runCatching { sub.unsubscribe() }
        }
    }

    private fun parseDeliveryOrHandlePoisonPill(msg: Message, platform: Platform): NatsJobDelivery? {
        val payloadString = msg.data.decodeToString()
        val event = try {
            json.decodeFromString(RenovateJobEvent.serializer(), payloadString)
        } catch (e: SerializationException) {
            logger.error("Poison pill detected on platform {}: {}", platform, payloadString, e)
            handlePoisonPill(msg, platform, e)
            null
        } catch (e: IllegalArgumentException) {
            logger.error("Poison pill detected on platform {}: {}", platform, payloadString, e)
            handlePoisonPill(msg, platform, e)
            null
        } ?: return null

        return NatsJobDelivery(msg, event, ioDispatcher)
    }

    private fun handlePoisonPill(msg: Message, platform: Platform, error: Throwable) {
        val dlqSubject = config.dlqSubjectFor(platform)
        val streamSeq: Long = runCatching { msg.metaData().streamSequence() }.getOrDefault(0L)
        val stream: String = runCatching { msg.metaData().stream }.getOrDefault(config.jobsStreamName)
        val seqId = if (streamSeq > 0) streamSeq.toString() else java.util.UUID.randomUUID().toString()
        val dlqMsgId = "dlq:poison:$stream:$seqId"

        val headers = Headers()
        var originalMsgId: String? = null
        msg.headers?.let { existing ->
            existing.keySet().forEach { key ->
                if (key.equals("Nats-Msg-Id", ignoreCase = true)) {
                    originalMsgId = existing.getFirst(key)
                } else if (!key.startsWith("Nats-", ignoreCase = true)) {
                    existing.get(key)?.forEach { value -> headers.add(key, value) }
                }
            }
        }
        if (originalMsgId != null) {
            headers.put("Koshin-Original-Msg-Id", originalMsgId)
        }
        headers.put("Koshin-Poison-Pill", "true")
        val errorMessage = (error.message ?: error.javaClass.simpleName)
            .replace("\r", " ")
            .replace("\n", " ")
            .take(MAX_ERROR_HEADER_LENGTH)
        headers.put("Koshin-Error", errorMessage)
        if (streamSeq > 0) {
            headers.put("Koshin-Stream-Seq", streamSeq.toString())
        }

        val publishOptions = PublishOptions.builder()
            .messageId(dlqMsgId)
            .build()

        val publishResult = runCatching {
            val ack = js.publish(dlqSubject, headers, msg.data, publishOptions)
            if (ack.isDuplicate) {
                logger.debug("Poison pill DLQ publish duplicate for {}", dlqMsgId)
            }
        }

        if (publishResult.isSuccess) {
            runCatching {
                msg.term()
            }.onFailure { ex ->
                logger.error("Failed to terminate poison pill message {}", streamSeq, ex)
            }
        } else {
            logger.error("Failed to forward poison pill to DLQ subject {}", dlqSubject, publishResult.exceptionOrNull())
            runCatching {
                msg.nak()
            }.onFailure { ex ->
                logger.warn("Failed to NAK poison pill message {} after DLQ publish failure", streamSeq, ex)
            }
        }
    }

    private fun getSubscription(scope: CredentialScope): JetStreamSubscription {
        subscriptions[scope]?.let { existing ->
            if (existing.isActive) return existing
            forget(scope, existing)
        }
        return subscriptions.computeIfAbsent(scope) {
            val durable = config.consumerNameFor(scope)
            val filterSubject = config.jobsSubjectFor(scope)
            val pso = PullSubscribeOptions.builder()
                .stream(config.jobsStreamName)
                .durable(durable)
                .bind(true)
                .build()

            logger.debug(
                "Binding pull subscription to stream {} durable {} on subject {}",
                config.jobsStreamName,
                durable,
                filterSubject,
            )
            js.subscribe(filterSubject, pso)
        }
    }

    /** Drops cached pull subscriptions (e.g. after reconnect or consumer cleanup). */
    fun clearSubscriptions() {
        val iterator = subscriptions.entries.iterator()
        while (iterator.hasNext()) {
            val entry = iterator.next()
            iterator.remove()
            runCatching {
                if (entry.value.isActive) {
                    entry.value.unsubscribe()
                }
            }.onFailure { e ->
                logger.warn("Failed to unsubscribe pull subscription for {}", entry.key, e)
            }
        }
    }

    override fun close() = clearSubscriptions()

    companion object {
        private const val MAX_ERROR_HEADER_LENGTH = 200
    }
}
