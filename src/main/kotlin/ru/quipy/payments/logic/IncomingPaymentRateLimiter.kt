package ru.quipy.payments.logic

import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.PacedRateLimiter

@Service
class IncomingPaymentRateLimiter(
    @Value("\${payment.inbound-rate-limit-per-sec:120}") ratePerSecond: Int,
) {
    private val limiter = PacedRateLimiter(ratePerSecond)

    fun awaitAdmission(deadline: Long): Boolean {
        return try {
            limiter.acquire(deadline)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            false
        }
    }
}
