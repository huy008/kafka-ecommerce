package com.ecommerce.inventory.service;

import com.ecommerce.common.constant.KafkaTopicConstants;
import com.ecommerce.common.event.InventoryReleaseCommand;
import com.ecommerce.common.event.OrderCreatedEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryEventListener {

    private final InventoryService inventoryService;
    private final ObjectMapper objectMapper;

    /**
     * Listens for new orders created from Order Service.
     * Exceptions propagate to DefaultErrorHandler for exponential backoff retries and DLT routing.
     */
    @KafkaListener(topics = KafkaTopicConstants.TOPIC_ORDER_CREATED, groupId = "inventory-service-group")
    public void onOrderCreated(ConsumerRecord<String, String> record) {
        OrderCreatedEvent event = parsePayload(record.value(), OrderCreatedEvent.class, "OrderCreatedEvent");
        inventoryService.reserveStock(event);
    }

    /**
     * Listens for inventory release commands (Saga Compensating Transaction) from Payment Service when payment fails.
     */
    @KafkaListener(topics = KafkaTopicConstants.TOPIC_INVENTORY_RELEASE, groupId = "inventory-service-compensation-group")
    public void onInventoryRelease(ConsumerRecord<String, String> record) {
        InventoryReleaseCommand cmd = parsePayload(record.value(), InventoryReleaseCommand.class, "InventoryReleaseCommand");
        inventoryService.releaseStock(cmd);
    }

    private <T> T parsePayload(String json, Class<T> targetType, String eventName) {
        try {
            return objectMapper.readValue(json, targetType);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Malformed " + eventName + " payload: " + e.getMessage(), e);
        }
    }
}
