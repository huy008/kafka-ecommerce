package com.ecommerce.payment;

import com.ecommerce.common.constant.KafkaTopicConstants;
import com.ecommerce.common.event.InventoryReservedEvent;
import com.ecommerce.payment.entity.PaymentEntity;
import com.ecommerce.payment.entity.PaymentOutboxEventEntity;
import com.ecommerce.payment.entity.ProcessedEventEntity;
import com.ecommerce.payment.repository.PaymentOutboxEventRepository;
import com.ecommerce.payment.repository.PaymentRepository;
import com.ecommerce.payment.repository.ProcessedEventRepository;
import com.ecommerce.payment.service.PaymentService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Mock
    private PaymentOutboxEventRepository outboxEventRepository;

    private ObjectMapper objectMapper;
    private PaymentService paymentService;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        paymentService = new PaymentService(paymentRepository, processedEventRepository, outboxEventRepository, objectMapper);
    }

    @Test
    @DisplayName("Saga Choreography: Successful payment persists Payment and OutboxEvent atomically")
    void testProcessPaymentSuccess() {
        InventoryReservedEvent event = new InventoryReservedEvent("EVT-RES-1", "ORD-1", "USER_VIP", "MacBook Pro", 1, 45000000.0, "CREDIT_CARD");
        when(processedEventRepository.existsById("EVT-RES-1")).thenReturn(false);

        paymentService.processPayment(event);

        ArgumentCaptor<PaymentEntity> captor = ArgumentCaptor.forClass(PaymentEntity.class);
        verify(paymentRepository, times(1)).save(captor.capture());
        verify(processedEventRepository, times(1)).saveAndFlush(any(ProcessedEventEntity.class));

        PaymentEntity saved = captor.getValue();
        assertEquals("SUCCESS", saved.getStatus());
        assertEquals("ORD-1", saved.getOrderNumber());

        ArgumentCaptor<PaymentOutboxEventEntity> outboxCaptor = ArgumentCaptor.forClass(PaymentOutboxEventEntity.class);
        verify(outboxEventRepository, times(1)).save(outboxCaptor.capture());
        assertEquals(KafkaTopicConstants.TOPIC_PAYMENT_SUCCESS, outboxCaptor.getValue().getTopic());
        assertEquals("USER_VIP", outboxCaptor.getValue().getPartitionKey());
    }

    @Test
    @DisplayName("Idempotent Consumer: Skips duplicate payment event")
    void testProcessPaymentIdempotentSkip() {
        InventoryReservedEvent event = new InventoryReservedEvent("EVT-DUP", "ORD-9", "USER_VIP", "MacBook Pro", 1, 45000000.0, "CREDIT_CARD");
        when(processedEventRepository.existsById("EVT-DUP")).thenReturn(true);

        paymentService.processPayment(event);

        verify(paymentRepository, never()).save(any());
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    @DisplayName("Saga Compensation: Payment failure persists PaymentFailedEvent + InventoryReleaseCommand to Outbox atomically")
    void testProcessPaymentFailureTriggersCompensation() {
        // User with FAIL_PAYMENT in customerId triggers card failure scenario
        InventoryReservedEvent event = new InventoryReservedEvent("EVT-RES-2", "ORD-2", "FAIL_PAYMENT_USER", "iPhone 16", 1, 34000000.0, "CREDIT_CARD");
        when(processedEventRepository.existsById("EVT-RES-2")).thenReturn(false);

        paymentService.processPayment(event);

        ArgumentCaptor<PaymentEntity> captor = ArgumentCaptor.forClass(PaymentEntity.class);
        verify(paymentRepository, times(1)).save(captor.capture());

        PaymentEntity saved = captor.getValue();
        assertEquals("FAILED", saved.getStatus());

        ArgumentCaptor<PaymentOutboxEventEntity> outboxCaptor = ArgumentCaptor.forClass(PaymentOutboxEventEntity.class);
        verify(outboxEventRepository, times(2)).save(outboxCaptor.capture());

        List<PaymentOutboxEventEntity> queued = outboxCaptor.getAllValues();
        assertEquals(KafkaTopicConstants.TOPIC_PAYMENT_FAILED, queued.get(0).getTopic());
        assertEquals(KafkaTopicConstants.TOPIC_INVENTORY_RELEASE, queued.get(1).getTopic());
    }
}
