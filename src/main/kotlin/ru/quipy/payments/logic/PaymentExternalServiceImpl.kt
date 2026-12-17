package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tags
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.future.await
import kotlinx.coroutines.withTimeoutOrNull
import org.slf4j.LoggerFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    paymentProviderHostPort: String,
    token: String,
    private val meterRegistry: MeterRegistry,
    private val client: HttpClient,
) : PaymentExternalSystemAdapter {

    companion object {
        private const val MAX_PAYMENT_ATTEMPTS = 3

        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val limiter = PaymentAttemptLimiter(properties.rateLimitPerSec, properties.parallelRequests)
    private val protocolLogged = AtomicBoolean()
    private val endpoint = "http://$paymentProviderHostPort/external/process" +
        "?serviceName=${encode(serviceName)}&token=${encode(token)}&accountName=${encode(accountName)}"

    private val accountTags = Tags.of("service", serviceName, "accountName", accountName)
    private val retryCounter = Counter.builder("payment.retries")
        .tags(accountTags)
        .register(meterRegistry)
    private val paymentCallTimers = listOf("success", "failure", "timeout", "error").associateWith { outcome ->
        Timer.builder("payment.provider.call.duration")
            .description("Payment provider HTTP call duration, excluding local queueing and database updates")
            .tags(accountTags).tag("outcome", outcome)
            .publishPercentileHistogram()
            .serviceLevelObjectives(requestAverageProcessingTime)
            .register(meterRegistry)
    }

    init {
        meterRegistry.gauge("payment.provider.inflight", accountTags, limiter) { it.activeCalls.toDouble() }
    }

    private fun encode(value: String) = URLEncoder.encode(value, Charsets.UTF_8)

    override suspend fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        logger.trace("[$accountName] Submitting payment request for payment $paymentId")

        val submissionDeadline = deadline - requestAverageProcessingTime.toMillis()
        for (attempt in 1..MAX_PAYMENT_ATTEMPTS) {
            if (attempt > 1) {
                if (now() >= submissionDeadline) return
                logger.info("[$accountName] Retrying payment $paymentId, attempt $attempt/$MAX_PAYMENT_ATTEMPTS")
            }

            val shouldRetry = performPaymentAttempt(
                paymentId, amount, paymentStartedAt, deadline, submissionDeadline, isRetry = attempt > 1
            )
            if (!shouldRetry) return
        }
    }

    private suspend fun performPaymentAttempt(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        submissionDeadline: Long,
        isRetry: Boolean,
    ): Boolean {
        val transactionId = UUID.randomUUID()
        val request = try {
            HttpRequest.newBuilder(URI.create("$endpoint&transactionId=$transactionId&paymentId=$paymentId&amount=$amount"))
                .POST(HttpRequest.BodyPublishers.noBody())
                .build()
        } catch (e: IllegalArgumentException) {
            rejectPayment(paymentId, transactionId, paymentStartedAt, "Failed to prepare payment request.")
            return false
        }

        var submittedAt = 0L
        var sent = false
        var cancellation: CancellationException? = null
        val result = try {
            limiter.withPermitUntil(submissionDeadline) {
                submittedAt = now()
                executePaymentCall(request, deadline, isRetry) { sent = true }
            }
        } catch (e: CancellationException) {
            if (!sent) {
                rejectPayment(paymentId, transactionId, paymentStartedAt, "Payment cancelled before submission.")
                throw e
            }
            cancellation = e
            AttemptResult(false, "Payment cancelled.")
        }
        if (result == null) {
            rejectPayment(paymentId, transactionId, paymentStartedAt, "Payment submission deadline exceeded.")
            return false
        }
        val processedAt = now()

        logger.trace("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${result.success}, message: ${result.message}")
        try {
            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            paymentESService.update(paymentId) {
                it.logSubmission(sent, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
            }

            // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
            // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
            paymentESService.update(paymentId) {
                it.logProcessing(result.success, processedAt, transactionId, reason = result.message)
            }
        } catch (e: Exception) {
            logger.error("[$accountName] Failed to record payment $paymentId, txId: $transactionId", e)
            cancellation?.let { throw it }
            return false
        }
        cancellation?.let { throw it }
        return result.shouldRetry
    }

    private fun rejectPayment(paymentId: UUID, transactionId: UUID, paymentStartedAt: Long, reason: String) {
        paymentESService.update(paymentId) {
            it.logSubmission(false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }
        paymentESService.update(paymentId) {
            it.logProcessing(false, now(), transactionId, reason = reason)
        }
    }

    private data class AttemptResult(val success: Boolean, val message: String?, val shouldRetry: Boolean = false)

    private suspend fun executePaymentCall(
        request: HttpRequest,
        deadline: Long,
        isRetry: Boolean,
        onSubmitted: () -> Unit,
    ): AttemptResult {
        val sample = Timer.start(meterRegistry)
        var outcome = "error"
        return try {
            val response = withTimeoutOrNull(deadline - now()) {
                val future = client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                onSubmitted()
                if (isRetry) retryCounter.increment()
                future.await()
            }
            if (response != null && protocolLogged.compareAndSet(false, true)) {
                logger.info("[$accountName] Payment HTTP protocol: ${response.version()}")
            }
            if (response == null || response.statusCode() == 408) {
                outcome = "timeout"
                return AttemptResult(false, if (response == null) "Request timeout." else "HTTP 408")
            }
            val body = mapper.readValue(response.body(), ExternalSysResponse::class.java)
            val httpSuccess = response.statusCode() in 200..299
            val success = httpSuccess && body.result
            outcome = if (success) "success" else "failure"
            val shouldRetry = httpSuccess && !body.result && body.message == "Temporary error"
            AttemptResult(success, body.message, shouldRetry)
        } catch (e: CancellationException) {
            throw e
        } catch (e: HttpTimeoutException) {
            outcome = "timeout"
            AttemptResult(false, "Request timeout.")
        } catch (e: Exception) {
            AttemptResult(false, e.javaClass.simpleName)
        } finally {
            sample.stop(paymentCallTimers.getValue(outcome))
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
