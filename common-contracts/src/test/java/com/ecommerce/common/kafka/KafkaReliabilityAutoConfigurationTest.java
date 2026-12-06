package com.ecommerce.common.kafka;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class KafkaReliabilityAutoConfigurationTest {

    @Test
    @DisplayName("DLQ Routing: Routes non-retryable poison pill immediately to <topic>.DLT")
    @SuppressWarnings("unchecked")
    void testPoisonPillRoutesImmediatelyToDlt() {
        KafkaOperations<Object, Object> kafkaOperations = mock(KafkaOperations.class);
        when(kafkaOperations.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        KafkaReliabilityAutoConfiguration config = new KafkaReliabilityAutoConfiguration();
        DefaultErrorHandler errorHandler = (DefaultErrorHandler) config.kafkaDefaultErrorHandler(
                kafkaOperations, 3, 10L, 2.0, 50L
        );

        ConsumerRecord<String, String> poisonRecord = new ConsumerRecord<>("order-created-events", 0, 42L, "CUST-1", "{bad-json");
        Consumer<?, ?> consumer = mock(Consumer.class);
        MessageListenerContainer container = mock(MessageListenerContainer.class);

        errorHandler.handleRemaining(
                new IllegalArgumentException("Malformed OrderCreatedEvent payload"),
                Collections.singletonList(poisonRecord),
                consumer,
                container
        );

        ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaOperations, times(1)).send(captor.capture());

        ProducerRecord<Object, Object> dltRecord = captor.getValue();
        assertEquals("order-created-events.DLT", dltRecord.topic());
        assertEquals("CUST-1", dltRecord.key());
        assertEquals("{bad-json", dltRecord.value());
    }
}
