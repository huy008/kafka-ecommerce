package com.ecommerce.notification.service;

import com.ecommerce.common.constant.KafkaTopicConstants;
import com.ecommerce.common.event.*;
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
public class NotificationEventListener {

    private final NotificationService notificationService;
    private final ObjectMapper objectMapper;

    /**
     * When payment is successful -> Send order confirmation & e-invoice notification
     */
    @KafkaListener(topics = KafkaTopicConstants.TOPIC_PAYMENT_SUCCESS, groupId = "notification-service-group")
    public void onPaymentSuccess(ConsumerRecord<String, String> record) {
        PaymentSuccessEvent event = parsePayload(record.value(), PaymentSuccessEvent.class, "PaymentSuccessEvent");
        notificationService.sendNotification(
                "ORDER_CONFIRMED",
                event.getCustomerId(),
                "Order " + event.getOrderNumber() + " has been confirmed!",
                "Payment of " + String.format("%,.0f", event.getAmount()) + " VND via " + event.getPaymentMethod() + " succeeded. Your order is being packed."
        );
    }

    /**
     * When inventory runs out of stock -> Send apology & cancellation notification
     */
    @KafkaListener(topics = KafkaTopicConstants.TOPIC_INVENTORY_FAILED, groupId = "notification-service-group")
    public void onInventoryFailed(ConsumerRecord<String, String> record) {
        InventoryFailedEvent event = parsePayload(record.value(), InventoryFailedEvent.class, "InventoryFailedEvent");
        notificationService.sendNotification(
                "OUT_OF_STOCK",
                event.getCustomerId(),
                "Order " + event.getOrderNumber() + " could not be completed due to out of stock!",
                "We are sorry, product '" + event.getProductName() + "' is currently out of stock. We apologize for the inconvenience."
        );
    }

    /**
     * When fraud is detected -> Send security alert notification
     */
    @KafkaListener(topics = KafkaTopicConstants.TOPIC_FRAUD_ALERTS, groupId = "notification-service-group")
    public void onFraudAlert(ConsumerRecord<String, String> record) {
        FraudAlertEvent event = parsePayload(record.value(), FraudAlertEvent.class, "FraudAlertEvent");
        notificationService.sendNotification(
                "SECURITY_ALERT",
                event.getCustomerId(),
                "Security Warning: Suspicious activity detected on your account!",
                event.getAlertReason()
        );
    }

    private <T> T parsePayload(String json, Class<T> targetType, String eventName) {
        try {
            return objectMapper.readValue(json, targetType);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Malformed " + eventName + " payload: " + e.getMessage(), e);
        }
    }
}
