package ru.quipy.payments.logic

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import java.util.concurrent.TimeUnit

internal class PaymentAttemptLimiter(ratePerSecond: Int, private val parallelRequests: Int) {
    init {
        require(ratePerSecond > 0)
    }

    private val windowNanos = TimeUnit.SECONDS.toNanos(1)
    private val slots = Semaphore(parallelRequests)
    private val mutex = Mutex()
    private val starts = LongArray(ratePerSecond) { System.nanoTime() - windowNanos }
    private var oldest = 0

    val activeCalls: Int get() = parallelRequests - slots.availablePermits

    suspend fun <T : Any> withPermitUntil(deadline: Long, call: suspend () -> T): T? {
        var acquired = false
        try {
            val admitted = withTimeoutOrNull(deadline - now()) {
                mutex.withLock {
                    val nextStart = starts[oldest] + windowNanos
                    while (true) {
                        val remaining = nextStart - System.nanoTime()
                        if (remaining <= 0) break
                        delay(TimeUnit.NANOSECONDS.toMillis(remaining - 1) + 1)
                    }
                    slots.acquire()
                    acquired = true
                    starts[oldest] = System.nanoTime()
                    oldest = (oldest + 1) % starts.size
                }
                true
            }
            if (admitted != true || now() >= deadline) return null
            return call()
        } finally {
            if (acquired) slots.release()
        }
    }
}
