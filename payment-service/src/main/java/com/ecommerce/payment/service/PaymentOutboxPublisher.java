package com.ecommerce.payment.service;

import com.ecommerce.common.kafka.OutboxRelaySupport;
import com.ecommerce.payment.entity.PaymentOutboxEventEntity;
import com.ecommerce.payment.repository.PaymentOutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentOutboxPublisher {

    private static final int MAX_RETRIES = 5;

    private final PaymentOutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    /**
     * Relays PENDING payment outbox events (PaymentSuccess, PaymentFailed, InventoryReleaseCommand) to Kafka.
     */
    @Scheduled(fixedDelay = 200)
    @Transactional
    public void publishPendingOutboxEvents() {
        List<PaymentOutboxEventEntity> pendingEvents =
                outboxEventRepository.findTop20ByStatusOrderByCreatedAtAsc("PENDING");

        if (pendingEvents.isEmpty()) {
            return;
        }

        for (PaymentOutboxEventEntity outbox : pendingEvents) {
            try {
                SendResult<String, String> result = OutboxRelaySupport.sendWithTraceparent(
                        kafkaTemplate,
                        outbox.getTopic(),
                        outbox.getPartitionKey(),
                        outbox.getPayload(),
                        outbox.getTraceparent()
                );

                outbox.setStatus("SENT");
                outbox.setSentAt(LocalDateTime.now());
                outbox.setLastError(null);
                outboxEventRepository.save(outbox);

                log.info("✅ [Payment Outbox -> Kafka] Published {} ({}) to topic {} [P:{}, O:{}]",
                        outbox.getEventId(), outbox.getAggregateId(), outbox.getTopic(),
                        result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
            } catch (Exception e) {
                outbox.incrementRetryCount();
                String errorMsg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                outbox.setLastError(errorMsg);

                if (outbox.getRetryCount() >= MAX_RETRIES) {
                    outbox.setStatus("FAILED_MAX_RETRIES");
                    log.error("💥 [PaymentOutboxPublisher] Event {} reached max retries ({}/{}). Marked as FAILED_MAX_RETRIES!",
                            outbox.getEventId(), outbox.getRetryCount(), MAX_RETRIES);
                } else {
                    log.warn("⚠️ [PaymentOutboxPublisher] Kafka send failed (attempt {}/{}) for event {}: {}",
                            outbox.getRetryCount(), MAX_RETRIES, outbox.getEventId(), errorMsg);
                }
                outboxEventRepository.save(outbox);
            }
        }
    }
}
