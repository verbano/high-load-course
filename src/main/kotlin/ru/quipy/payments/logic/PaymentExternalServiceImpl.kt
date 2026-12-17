package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import okhttp3.Call
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.PacedRateLimiter
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.io.InterruptedIOException
import java.net.SocketTimeoutException
import java.time.Duration
import java.util.*
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
) : PaymentExternalSystemAdapter {

    companion object {
        private const val MAX_PAYMENT_ATTEMPTS = 3
        private const val ATTEMPT_TIMEOUT_MILLIS = 1_500L

        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val emptyBody = RequestBody.create(null, ByteArray(0))
        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests
    private val rateLimiter = PacedRateLimiter(rateLimitPerSec)
    private val paymentSlots = Semaphore(parallelRequests.also {
        require(it > 0) { "Parallel requests must be positive" }
    }, true)

    private val client = OkHttpClient.Builder().build()
    private val retryCounter = Counter.builder("payment.retries")
        .tags("service", serviceName, "accountName", accountName)
        .register(meterRegistry)
    private val paymentCallTimers = listOf("success", "failure", "timeout", "error").associateWith { outcome ->
        Timer.builder("payment.provider.call.duration")
            .description("Payment provider HTTP call duration, excluding local queueing and database updates")
            .tags("service", serviceName, "accountName", accountName, "outcome", outcome)
            .publishPercentileHistogram()
            .serviceLevelObjectives(Duration.ofMillis(ATTEMPT_TIMEOUT_MILLIS + 10))
            .register(meterRegistry)
    }

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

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

    private fun performPaymentAttempt(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        submissionDeadline: Long,
        isRetry: Boolean,
    ): Boolean {
        val transactionId = UUID.randomUUID()
        val call = try {
            val request = Request.Builder()
                .url("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount")
                .post(emptyBody)
                .build()
            client.newCall(request)
        } catch (e: IllegalArgumentException) {
            logger.error("[$accountName] Failed to prepare payment request for txId: $transactionId, payment: $paymentId")
            rejectPayment(paymentId, transactionId, paymentStartedAt, "Failed to prepare payment request.")
            return false
        }

        val acquired = try {
            rateLimiter.acquire(submissionDeadline) { remainingMillis ->
                paymentSlots.tryAcquire(remainingMillis, TimeUnit.MILLISECONDS)
            }
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            rejectPayment(paymentId, transactionId, paymentStartedAt, "Interrupted while waiting for payment permission.")
            return false
        }
        if (!acquired) {
            rejectPayment(paymentId, transactionId, paymentStartedAt, "Not enough time to wait for rate limit or payment slot.")
            return false
        }

        val submittedAt: Long
        val result = try {
            submittedAt = now()
            if (submittedAt >= submissionDeadline) {
                null
            } else {
                executePaymentCall(call, deadline - submittedAt, isRetry)
            }
        } finally {
            paymentSlots.release()
        }
        if (result == null) {
            rejectPayment(paymentId, transactionId, paymentStartedAt, "Payment submission deadline exceeded.")
            return false
        }
        val processedAt = now()

        logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${result.success}, message: ${result.message}")
        try {
            // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
            // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
            paymentESService.update(paymentId) {
                it.logSubmission(true, transactionId, submittedAt, Duration.ofMillis(submittedAt - paymentStartedAt))
            }

            // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
            // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
            paymentESService.update(paymentId) {
                it.logProcessing(result.success, processedAt, transactionId, reason = result.message)
            }
        } catch (e: Exception) {
            logger.error("[$accountName] Failed to record payment $paymentId, txId: $transactionId", e)
            return false
        }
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

    private fun executePaymentCall(call: Call, remaining: Long, isRetry: Boolean): AttemptResult {
        call.timeout().timeout(minOf(remaining, ATTEMPT_TIMEOUT_MILLIS), TimeUnit.MILLISECONDS)
        val sample = Timer.start(meterRegistry)
        var outcome = "error"
        return try {
            if (isRetry) retryCounter.increment()
            call.execute().use { response ->
                if (response.code == 408) {
                    outcome = "timeout"
                    return@use AttemptResult(false, "HTTP 408", shouldRetry = true)
                }
                val body = mapper.readValue(response.body?.string(), ExternalSysResponse::class.java)
                outcome = if (response.isSuccessful && body.result) "success" else "failure"
                val shouldRetry = response.isSuccessful && !body.result && body.message == "Temporary error"
                AttemptResult(body.result, body.message, shouldRetry)
            }
        } catch (e: Exception) {
            if (e is InterruptedIOException && isHttpTimeout(e)) {
                outcome = "timeout"
                AttemptResult(false, "Request timeout.", shouldRetry = true)
            } else {
                AttemptResult(false, e.message)
            }
        } finally {
            sample.stop(paymentCallTimers.getValue(outcome))
        }
    }

    private fun isHttpTimeout(e: InterruptedIOException): Boolean =
        e is SocketTimeoutException || e.message == "timeout"

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
