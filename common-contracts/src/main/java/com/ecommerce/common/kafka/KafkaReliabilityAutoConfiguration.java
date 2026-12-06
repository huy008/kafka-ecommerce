package com.ecommerce.common.kafka;

import com.ecommerce.common.constant.KafkaTopicConstants;
import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;

/**
 * Shared enterprise Kafka Consumer reliability configuration:
 * - Exponential Backoff Retry for transient errors (DB lock, optimistic lock conflicts, network timeouts)
 * - Immediate Dead Letter Topic (&lt;topic&gt;.DLT) routing for Poison Pills (malformed JSON, IllegalArgumentException)
 */
@AutoConfiguration
@ConditionalOnClass({KafkaOperations.class, DefaultErrorHandler.class})
@ConditionalOnBean(KafkaOperations.class)
@ConditionalOnProperty(prefix = "ecommerce.kafka.dlt", name = "enabled", havingValue = "true", matchIfMissing = true)
public class KafkaReliabilityAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(KafkaReliabilityAutoConfiguration.class);

    @Bean
    @ConditionalOnMissingBean(CommonErrorHandler.class)
    public CommonErrorHandler kafkaDefaultErrorHandler(
            KafkaOperations<?, ?> kafkaOperations,
            @Value("${ecommerce.kafka.retry.max-attempts:3}") int maxRetries,
            @Value("${ecommerce.kafka.retry.initial-interval-ms:500}") long initialIntervalMs,
            @Value("${ecommerce.kafka.retry.multiplier:2.0}") double multiplier,
            @Value("${ecommerce.kafka.retry.max-interval-ms:5000}") long maxIntervalMs) {

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaOperations,
                (ConsumerRecord<?, ?> record, Exception ex) -> {
                    String dltTopic = record.topic() + KafkaTopicConstants.DLT_SUFFIX;
                    log.error("☠️ [Kafka DLQ] Routing failed record to Dead Letter Topic '{}' | originalTopic={} partition={} offset={} key={} reason={}",
                            dltTopic, record.topic(), record.partition(), record.offset(), record.key(),
                            ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName());
                    return new TopicPartition(dltTopic, -1);
                }
        );

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialIntervalMs);
        backOff.setMultiplier(multiplier);
        backOff.setMaxInterval(maxIntervalMs);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
        errorHandler.addNotRetryableExceptions(
                IllegalArgumentException.class,
                JsonProcessingException.class,
                DeserializationException.class,
                MessageConversionException.class
        );

        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("🔁 [Kafka Retry] Attempt #{} failed for topic={} partition={} offset={} | exception={}",
                        deliveryAttempt, record.topic(), record.partition(), record.offset(), ex.getMessage()));

        return errorHandler;
    }
}
