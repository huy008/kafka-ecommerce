package com.ecommerce.voucher.service;

import com.ecommerce.common.constant.KafkaTopicConstants;
import com.ecommerce.common.event.InventoryFailedEvent;
import com.ecommerce.common.event.PaymentFailedEvent;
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
public class VoucherEventListener {

    private final VoucherService voucherService;
    private final ObjectMapper objectMapper;

    /**
     * SAGA COMPENSATION: Listens for PaymentFailedEvent -> Releases used voucher quota!
     */
    @KafkaListener(topics = KafkaTopicConstants.TOPIC_PAYMENT_FAILED, groupId = "voucher-service-saga-group")
    public void onPaymentFailed(ConsumerRecord<String, String> record) {
        PaymentFailedEvent event = parsePayload(record.value(), PaymentFailedEvent.class, "PaymentFailedEvent");
        log.warn("🔄 [Voucher Saga Compensator] Received PaymentFailedEvent for order: {}. Releasing voucher quota...",
                event.getOrderNumber());
        voucherService.releaseVoucherCompensation(event.getOrderNumber(), "Payment failed: " + event.getReason());
    }

    /**
     * SAGA COMPENSATION: Listens for InventoryFailedEvent -> Releases used voucher quota!
     */
    @KafkaListener(topics = KafkaTopicConstants.TOPIC_INVENTORY_FAILED, groupId = "voucher-service-saga-group")
    public void onInventoryFailed(ConsumerRecord<String, String> record) {
        InventoryFailedEvent event = parsePayload(record.value(), InventoryFailedEvent.class, "InventoryFailedEvent");
        log.warn("🔄 [Voucher Saga Compensator] Received InventoryFailedEvent for order: {}. Releasing voucher quota...",
                event.getOrderNumber());
        voucherService.releaseVoucherCompensation(event.getOrderNumber(), "Inventory out of stock: " + event.getReason());
    }

    private <T> T parsePayload(String json, Class<T> targetType, String eventName) {
        try {
            return objectMapper.readValue(json, targetType);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Malformed " + eventName + " payload: " + e.getMessage(), e);
        }
    }
}
