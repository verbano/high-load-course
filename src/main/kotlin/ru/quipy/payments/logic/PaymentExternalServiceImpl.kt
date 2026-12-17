package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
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
        val acquired = try {
            val remaining = submissionDeadline - now()
            remaining > 0 && paymentSlots.tryAcquire(remaining, TimeUnit.MILLISECONDS)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            rejectPayment(paymentId, transactionId, paymentStartedAt, "Interrupted while waiting for payment slot.")
            return false
        }
        if (!acquired) {
            rejectPayment(paymentId, transactionId, paymentStartedAt, "Not enough time to wait for payment slot and process payment.")
            return false
        }

        return try {
            performPaymentWithSlot(
                paymentId, amount, paymentStartedAt, deadline, submissionDeadline, transactionId, isRetry
            )
        } finally {
            paymentSlots.release()
        }
    }

    private fun rejectPayment(paymentId: UUID, transactionId: UUID, paymentStartedAt: Long, reason: String) {
        paymentESService.update(paymentId) {
            it.logSubmission(false, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }
        paymentESService.update(paymentId) {
            it.logProcessing(false, now(), transactionId, reason = reason)
        }
    }

    private fun performPaymentWithSlot(
        paymentId: UUID,
        amount: Int,
        paymentStartedAt: Long,
        deadline: Long,
        submissionDeadline: Long,
        transactionId: UUID,
        isRetry: Boolean,
    ): Boolean {

        val rejectionReason = try {
            if (rateLimiter.acquire(submissionDeadline)) null else "Not enough time to wait for rate limit and process payment."
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            "Interrupted while waiting for rate limit permission."
        }
        if (rejectionReason != null) {
            rejectPayment(paymentId, transactionId, paymentStartedAt, rejectionReason)
            return false
        }

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

        try {
            val request = Request.Builder().run {
                url("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount")
                post(emptyBody)
            }.build()

            val remaining = deadline - now()
            if (remaining <= 0) {
                paymentESService.update(paymentId) {
                    it.logProcessing(false, now(), transactionId, reason = "Payment deadline exceeded before HTTP call.")
                }
                return false
            }
            val call = client.newCall(request)
            val attemptTimeout = minOf(remaining, ATTEMPT_TIMEOUT_MILLIS)
            call.timeout().timeout(attemptTimeout, TimeUnit.MILLISECONDS)

            val sample = Timer.start(meterRegistry)
            var outcome = "error"
            var shouldRetry = false
            val body = try {
                if (isRetry) retryCounter.increment()
                call.execute().use { response ->
                    if (response.code == 408) {
                        outcome = "timeout"
                        return@use ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, "HTTP 408")
                    }
                    val responseBody = response.body?.string()
                    try {
                        mapper.readValue(responseBody, ExternalSysResponse::class.java).also {
                            outcome = if (response.isSuccessful && it.result) "success" else "failure"
                            shouldRetry = response.isSuccessful && !it.result && it.message == "Temporary error"
                        }
                    } catch (e: Exception) {
                        logger.error("[$accountName] Invalid payment response for txId: $transactionId, payment: $paymentId, result code: ${response.code}")
                        ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, e.message)
                    }
                }
            } catch (e: InterruptedIOException) {
                if (!isHttpTimeout(e)) throw e
                outcome = "timeout"
                ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, "Request timeout.")
            } finally {
                sample.stop(paymentCallTimers.getValue(outcome))
            }

            logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")

            // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
            // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
            paymentESService.update(paymentId) {
                it.logProcessing(body.result, now(), transactionId, reason = body.message)
            }
            return shouldRetry || outcome == "timeout"
        } catch (e: Exception) {
            logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", e)
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = e.message)
            }
        }
        return false
    }

    private fun isHttpTimeout(e: InterruptedIOException): Boolean =
        e is SocketTimeoutException || e.message == "timeout"

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()
