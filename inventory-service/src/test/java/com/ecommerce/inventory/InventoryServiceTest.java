package com.ecommerce.inventory;

import com.ecommerce.common.constant.KafkaTopicConstants;
import com.ecommerce.common.event.InventoryReleaseCommand;
import com.ecommerce.common.event.OrderCreatedEvent;
import com.ecommerce.inventory.entity.InventoryOutboxEventEntity;
import com.ecommerce.inventory.entity.InventoryStockEntity;
import com.ecommerce.inventory.entity.ProcessedEventEntity;
import com.ecommerce.inventory.repository.InventoryOutboxEventRepository;
import com.ecommerce.inventory.repository.InventoryStockRepository;
import com.ecommerce.inventory.repository.ProcessedEventRepository;
import com.ecommerce.inventory.service.InventoryService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class InventoryServiceTest {

    @Mock
    private InventoryStockRepository stockRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Mock
    private InventoryOutboxEventRepository outboxEventRepository;

    private ObjectMapper objectMapper;
    private InventoryService inventoryService;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        inventoryService = new InventoryService(stockRepository, processedEventRepository, outboxEventRepository, objectMapper);
    }

    @Test
    @DisplayName("Saga Choreography: Reserves stock and persists InventoryReservedEvent to Outbox atomically")
    void testReserveStockSuccess() {
        OrderCreatedEvent event = new OrderCreatedEvent("EVT-1", "ORD-1", "CUST-1", "MacBook Pro", 2, 45000000.0, 90000000.0, "CREDIT_CARD", "HN");
        InventoryStockEntity stock = new InventoryStockEntity("MacBook Pro", 10);

        when(processedEventRepository.existsById("EVT-1")).thenReturn(false);
        when(stockRepository.findByProductName("MacBook Pro")).thenReturn(Optional.of(stock));

        inventoryService.reserveStock(event);

        assertEquals(8, stock.getAvailableStock());
        assertEquals(2, stock.getReservedStock());
        verify(processedEventRepository, times(1)).saveAndFlush(any(ProcessedEventEntity.class));
        verify(stockRepository, times(1)).saveAndFlush(stock);

        ArgumentCaptor<InventoryOutboxEventEntity> outboxCaptor = ArgumentCaptor.forClass(InventoryOutboxEventEntity.class);
        verify(outboxEventRepository, times(1)).save(outboxCaptor.capture());
        assertEquals(KafkaTopicConstants.TOPIC_INVENTORY_RESERVED, outboxCaptor.getValue().getTopic());
        assertEquals("PENDING", outboxCaptor.getValue().getStatus());
        assertTrue(outboxCaptor.getValue().getPayload().contains("ORD-1"));
    }

    @Test
    @DisplayName("Idempotent Consumer: Skips duplicate event when already processed")
    void testReserveStockIdempotentSkip() {
        OrderCreatedEvent event = new OrderCreatedEvent("EVT-DUP", "ORD-2", "CUST-1", "MacBook Pro", 1, 45000000.0, 45000000.0, "CREDIT_CARD", "HN");
        when(processedEventRepository.existsById("EVT-DUP")).thenReturn(true);

        inventoryService.reserveStock(event);

        verify(stockRepository, never()).findByProductName(any());
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    @DisplayName("Saga Compensation: Releases reserved stock idempotently when payment fails")
    void testReleaseStockCompensation() {
        InventoryReleaseCommand cmd = new InventoryReleaseCommand("EVT-COMP-1", "ORD-1", "MacBook Pro", 2, "Payment failed");
        InventoryStockEntity stock = new InventoryStockEntity("MacBook Pro", 10);
        stock.setAvailableStock(8);
        stock.setReservedStock(2);

        when(processedEventRepository.existsById("EVT-COMP-1")).thenReturn(false);
        when(stockRepository.findByProductName("MacBook Pro")).thenReturn(Optional.of(stock));

        inventoryService.releaseStock(cmd);

        assertEquals(10, stock.getAvailableStock());
        assertEquals(0, stock.getReservedStock());
        verify(processedEventRepository, times(1)).saveAndFlush(any(ProcessedEventEntity.class));
        verify(stockRepository, times(1)).saveAndFlush(stock);
    }
}

