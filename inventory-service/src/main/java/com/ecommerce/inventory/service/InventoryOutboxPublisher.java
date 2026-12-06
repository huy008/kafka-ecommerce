package com.ecommerce.inventory.service;

import com.ecommerce.common.kafka.OutboxRelaySupport;
import com.ecommerce.inventory.entity.InventoryOutboxEventEntity;
import com.ecommerce.inventory.repository.InventoryOutboxEventRepository;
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
public class InventoryOutboxPublisher {

    private static final int MAX_RETRIES = 5;

    private final InventoryOutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    /**
     * Relays PENDING inventory outbox events to Kafka asynchronously after DB transaction commits.
     */
    @Scheduled(fixedDelay = 200)
    @Transactional
    public void publishPendingOutboxEvents() {
        List<InventoryOutboxEventEntity> pendingEvents =
                outboxEventRepository.findTop20ByStatusOrderByCreatedAtAsc("PENDING");

        if (pendingEvents.isEmpty()) {
            return;
        }

        for (InventoryOutboxEventEntity outbox : pendingEvents) {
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

                log.info("✅ [Inventory Outbox -> Kafka] Published {} ({}) to topic {} [P:{}, O:{}]",
                        outbox.getEventId(), outbox.getAggregateId(), outbox.getTopic(),
                        result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
            } catch (Exception e) {
                outbox.incrementRetryCount();
                String errorMsg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                outbox.setLastError(errorMsg);

                if (outbox.getRetryCount() >= MAX_RETRIES) {
                    outbox.setStatus("FAILED_MAX_RETRIES");
                    log.error("💥 [InventoryOutboxPublisher] Event {} reached max retries ({}/{}). Marked as FAILED_MAX_RETRIES!",
                            outbox.getEventId(), outbox.getRetryCount(), MAX_RETRIES);
                } else {
                    log.warn("⚠️ [InventoryOutboxPublisher] Kafka send failed (attempt {}/{}) for event {}: {}",
                            outbox.getRetryCount(), MAX_RETRIES, outbox.getEventId(), errorMsg);
                }
                outboxEventRepository.save(outbox);
            }
        }
    }
}
