package ru.quipy.payments.logic

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.binder.jvm.ExecutorServiceMetrics
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    private val meterRegistry: MeterRegistry,
    @Value("\${payment.max-in-flight}") maxInFlight: Int,
) {
    companion object {
        private val logger = LoggerFactory.getLogger(OrderPayer::class.java)
        private const val PAYMENT_WORKERS = 32
    }

    private val capacity = Semaphore(maxInFlight)
    private val paymentExecutor = ThreadPoolExecutor(
        PAYMENT_WORKERS, PAYMENT_WORKERS, 0L, TimeUnit.MILLISECONDS,
        ArrayBlockingQueue(maxInFlight), NamedThreadFactory("payment-submission-executor")
    )
    private val dispatcher = paymentExecutor.asCoroutineDispatcher()
    private val scope = CoroutineScope(SupervisorJob() + dispatcher + CoroutineExceptionHandler { _, error ->
        logger.error("Payment processing failed", error)
    })

    @PostConstruct
    fun bindExecutorMetrics() {
        ExecutorServiceMetrics(paymentExecutor, "payment-submission-executor", emptyList())
            .bindTo(meterRegistry)
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long? {
        val createdAt = System.currentTimeMillis()
        if (!capacity.tryAcquire()) return null
        scope.launch {
            val createdEvent = paymentESService.create { it.create(paymentId, orderId, amount) }
            logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")
            paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
        }.invokeOnCompletion { capacity.release() }
        return createdAt
    }

    @PreDestroy
    fun shutdown() {
        scope.cancel()
        dispatcher.close()
    }
}
