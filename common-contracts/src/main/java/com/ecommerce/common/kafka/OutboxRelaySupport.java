package com.ecommerce.common.kafka;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

/**
 * Shared synchronous Kafka dispatch helper for Transactional Outbox publishers.
 * Preserves W3C traceparent headers across asynchronous outbox worker threads.
 */
public final class OutboxRelaySupport {

    private static final long SEND_TIMEOUT_SECONDS = 5L;

    private OutboxRelaySupport() {}

    /**
     * Publishes an outbox payload synchronously to Kafka and awaits broker ACK.
     */
    public static SendResult<String, String> sendWithTraceparent(
            KafkaTemplate<String, String> kafkaTemplate,
            String topic,
            String partitionKey,
            String payload,
            String traceparent) throws Exception {

        ProducerRecord<String, String> record = new ProducerRecord<>(topic, partitionKey, payload);
        if (traceparent != null && !traceparent.isBlank()) {
            record.headers().add("traceparent", traceparent.getBytes(StandardCharsets.UTF_8));
        }
        return kafkaTemplate.send(record).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }
}
