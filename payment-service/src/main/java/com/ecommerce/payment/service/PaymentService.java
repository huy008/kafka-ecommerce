package com.ecommerce.payment.service;

import com.ecommerce.common.constant.KafkaTopicConstants;
import com.ecommerce.common.event.*;
import com.ecommerce.payment.entity.PaymentEntity;
import com.ecommerce.payment.entity.PaymentOutboxEventEntity;
import com.ecommerce.payment.entity.ProcessedEventEntity;
import com.ecommerce.payment.repository.PaymentOutboxEventRepository;
import com.ecommerce.payment.repository.PaymentRepository;
import com.ecommerce.payment.repository.ProcessedEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.tracing.Tracer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Slf4j
@Service
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final PaymentOutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final Tracer tracer;

    @Autowired
    public PaymentService(PaymentRepository paymentRepository,
                          ProcessedEventRepository processedEventRepository,
                          PaymentOutboxEventRepository outboxEventRepository,
                          ObjectMapper objectMapper,
                          @Autowired(required = false) Tracer tracer) {
        this.paymentRepository = paymentRepository;
        this.processedEventRepository = processedEventRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
        this.tracer = tracer;
    }

    public PaymentService(PaymentRepository paymentRepository,
                          ProcessedEventRepository processedEventRepository,
                          PaymentOutboxEventRepository outboxEventRepository,
                          ObjectMapper objectMapper) {
        this(paymentRepository, processedEventRepository, outboxEventRepository, objectMapper, null);
    }

    /**
     * SAGA CHOREOGRAPHY: Processes payment upon receiving InventoryReservedEvent.
     * Uses atomic ProcessedEvent PK guard + Transactional Outbox (zero Dual-Write).
     */
    @Transactional
    public void processPayment(InventoryReservedEvent event) {
        String eventId = event.getEventId();

        // 1. Fast-path Idempotent Guard
        if (processedEventRepository.existsById(eventId)) {
            log.warn("🛡️ [Payment Idempotent Guard] Event {} already charged previously. Skipping duplicate charge!", eventId);
            return;
        }

        // Atomic DB PK insertion: concurrent duplicate delivery fails with DataIntegrityViolationException & rolls back cleanly
        processedEventRepository.saveAndFlush(new ProcessedEventEntity(eventId, "PaymentService"));

        String paymentId = "PAY-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        log.info("💳 [PaymentService] Processing payment for order: {} | Amount: {} VND | Method: {}",
                event.getOrderNumber(), event.getTotalAmount(), event.getPaymentMethod());

        // 2. SIMULATE PAYMENT GATEWAY REJECTION (If customer ID requests failure or amount exceeds 200M)
        boolean paymentFailed = (event.getCustomerId() != null && event.getCustomerId().contains("FAIL_PAYMENT"))
                || (event.getTotalAmount() != null && event.getTotalAmount() > 200_000_000.0);

        if (paymentFailed) {
            String failureReason = "Payment gateway declined: Insufficient credit limit or account locked!";
            log.warn("❌ [PaymentService] Payment FAILED for order: {}. Reason: {}", event.getOrderNumber(), failureReason);

            PaymentEntity payment = new PaymentEntity(
                    paymentId,
                    event.getOrderNumber(),
                    event.getCustomerId(),
                    event.getTotalAmount(),
                    event.getPaymentMethod(),
                    "FAILED",
                    failureReason
            );
            paymentRepository.save(payment);

            // Persist PaymentFailedEvent to Outbox in the same transaction
            String failEventId = "EVT-PAY-FAIL-" + UUID.randomUUID().toString().substring(0, 8);
            PaymentFailedEvent failedEvent = new PaymentFailedEvent(
                    failEventId,
                    event.getOrderNumber(),
                    event.getCustomerId(),
                    event.getProductName(),
                    event.getQuantity(),
                    event.getTotalAmount(),
                    failureReason
            );
            saveOutboxEvent(failEventId, KafkaTopicConstants.TOPIC_PAYMENT_FAILED,
                    event.getCustomerId(), event.getOrderNumber(), "PAYMENT_FAILED", failedEvent);

            // TRIGGER SAGA COMPENSATION via Outbox: InventoryReleaseCommand to release reserved stock!
            log.warn("⚡ [Saga Compensating Trigger] Queued inventory release compensation command in outbox for order: {}!", event.getOrderNumber());
            String releaseEventId = "EVT-COMP-REL-" + UUID.randomUUID().toString().substring(0, 8);
            InventoryReleaseCommand releaseCmd = new InventoryReleaseCommand(
                    releaseEventId,
                    event.getOrderNumber(),
                    event.getProductName(),
                    event.getQuantity(),
                    "Payment failed: " + failureReason
            );
            saveOutboxEvent(releaseEventId, KafkaTopicConstants.TOPIC_INVENTORY_RELEASE,
                    event.getCustomerId(), event.getOrderNumber(), "INVENTORY_RELEASE_COMMAND", releaseCmd);

        } else {
            // PAYMENT SUCCESSFUL
            log.info("✅ [PaymentService] Payment SUCCESSFUL for order: {}. Transaction ID: {}", event.getOrderNumber(), paymentId);

            PaymentEntity payment = new PaymentEntity(
                    paymentId,
                    event.getOrderNumber(),
                    event.getCustomerId(),
                    event.getTotalAmount(),
                    event.getPaymentMethod(),
                    "SUCCESS",
                    null
            );
            paymentRepository.save(payment);

            // Persist PaymentSuccessEvent to Outbox in the same transaction
            String successEventId = "EVT-PAY-SUCC-" + UUID.randomUUID().toString().substring(0, 8);
            PaymentSuccessEvent successEvent = new PaymentSuccessEvent(
                    successEventId,
                    paymentId,
                    event.getOrderNumber(),
                    event.getCustomerId(),
                    event.getTotalAmount(),
                    event.getPaymentMethod()
            );
            saveOutboxEvent(successEventId, KafkaTopicConstants.TOPIC_PAYMENT_SUCCESS,
                    event.getCustomerId(), event.getOrderNumber(), "PAYMENT_SUCCESS", successEvent);
        }
    }

    private void saveOutboxEvent(String eventId, String topic, String partitionKey,
                                 String aggregateId, String eventType, Object payload) {
        try {
            String json = objectMapper.writeValueAsString(payload);
            String traceparent = currentTraceparent();
            PaymentOutboxEventEntity outbox = new PaymentOutboxEventEntity(
                    eventId, topic, partitionKey != null ? partitionKey : aggregateId,
                    aggregateId, eventType, json, traceparent
            );
            outboxEventRepository.save(outbox);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Error serializing payment outbox payload", e);
        }
    }

    private String currentTraceparent() {
        if (tracer != null && tracer.currentSpan() != null) {
            var ctx = tracer.currentSpan().context();
            return "00-" + ctx.traceId() + "-" + ctx.spanId() + "-01";
        }
        return null;
    }

    public List<PaymentEntity> getRecentPayments() {
        return paymentRepository.findTop50ByOrderByCreatedAtDesc();
    }
}
