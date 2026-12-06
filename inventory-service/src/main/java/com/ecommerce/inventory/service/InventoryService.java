package com.ecommerce.inventory.service;

import com.ecommerce.common.constant.KafkaTopicConstants;
import com.ecommerce.common.event.*;
import com.ecommerce.inventory.entity.InventoryOutboxEventEntity;
import com.ecommerce.inventory.entity.InventoryStockEntity;
import com.ecommerce.inventory.entity.ProcessedEventEntity;
import com.ecommerce.inventory.repository.InventoryOutboxEventRepository;
import com.ecommerce.inventory.repository.InventoryStockRepository;
import com.ecommerce.inventory.repository.ProcessedEventRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.tracing.Tracer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import jakarta.annotation.PostConstruct;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Slf4j
@Service
public class InventoryService {

    private final InventoryStockRepository stockRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final InventoryOutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final Tracer tracer;

    @Autowired
    public InventoryService(InventoryStockRepository stockRepository,
                            ProcessedEventRepository processedEventRepository,
                            InventoryOutboxEventRepository outboxEventRepository,
                            ObjectMapper objectMapper,
                            @Autowired(required = false) Tracer tracer) {
        this.stockRepository = stockRepository;
        this.processedEventRepository = processedEventRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
        this.tracer = tracer;
    }

    public InventoryService(InventoryStockRepository stockRepository,
                            ProcessedEventRepository processedEventRepository,
                            InventoryOutboxEventRepository outboxEventRepository,
                            ObjectMapper objectMapper) {
        this(stockRepository, processedEventRepository, outboxEventRepository, objectMapper, null);
    }

    @PostConstruct
    public void seedInitialStock() {
        if (stockRepository.count() == 0) {
            stockRepository.save(new InventoryStockEntity("MacBook Pro M3 Max", 20));
            stockRepository.save(new InventoryStockEntity("iPhone 16 Pro Max", 30));
            stockRepository.save(new InventoryStockEntity("PlayStation 5 Pro", 15));
            stockRepository.save(new InventoryStockEntity("Laptop Dell XPS 15", 25));
            stockRepository.save(new InventoryStockEntity("Tai nghe Sony WH-1000XM5", 40));
            stockRepository.save(new InventoryStockEntity("Bàn phím cơ Keychron", 50));
            stockRepository.save(new InventoryStockEntity("FAIL_INVENTORY_PRODUCT", 0)); // Always out-of-stock for error scenario testing
            log.info("📦 [InventoryService] Initial stock data successfully seeded!");
        }
    }

    /**
     * SAGA CHOREOGRAPHY: Locks and reserves inventory upon receiving OrderCreatedEvent.
     * Uses Optimistic Locking (@Version), atomic ProcessedEvent PK guard, and Transactional Outbox (no Dual-Write).
     */
    @Transactional
    public void reserveStock(OrderCreatedEvent orderEvent) {
        String eventId = orderEvent.getEventId();

        // 1. Fast-path Idempotent Guard
        if (processedEventRepository.existsById(eventId)) {
            log.warn("🛡️ [Inventory Idempotent Guard] Event {} already processed. Skipping!", eventId);
            return;
        }

        // Atomic DB PK insertion: concurrent duplicate delivery fails with DataIntegrityViolationException & rolls back cleanly
        processedEventRepository.saveAndFlush(new ProcessedEventEntity(eventId, "InventoryService"));

        log.info("📦 [InventoryService] Checking stock for order: {} | Product: {} | Qty: {}",
                orderEvent.getOrderNumber(), orderEvent.getProductName(), orderEvent.getQuantity());

        // 2. Check for simulated failure scenario
        if (orderEvent.getProductName() != null && orderEvent.getProductName().contains("FAIL_INVENTORY")) {
            enqueueInventoryFailed(orderEvent, "Product is unavailable or out of stock!");
            return;
        }

        // 3. Search product in inventory
        Optional<InventoryStockEntity> stockOpt = stockRepository.findByProductName(orderEvent.getProductName());
        int qty = orderEvent.getQuantity() != null ? orderEvent.getQuantity() : 1;

        if (stockOpt.isPresent()) {
            InventoryStockEntity stock = stockOpt.get();

            if (stock.reserve(qty)) {
                stockRepository.saveAndFlush(stock);
                log.info("✅ [InventoryService] Reserved stock SUCCESSFULLY for order: {}. Remaining available: {}",
                        orderEvent.getOrderNumber(), stock.getAvailableStock());

                enqueueInventoryReserved(orderEvent, qty);
            } else {
                enqueueInventoryFailed(orderEvent, "Insufficient stock (Available: " + stock.getAvailableStock() + ", Requested: " + qty + ")");
            }
        } else {
            // Product not yet in catalog -> auto-seed with 10 units to support custom testing
            InventoryStockEntity newStock = new InventoryStockEntity(orderEvent.getProductName(), 10);
            newStock.reserve(qty);
            stockRepository.saveAndFlush(newStock);

            enqueueInventoryReserved(orderEvent, qty);
        }
    }

    /**
     * SAGA COMPENSATING TRANSACTION: Idempotently releases reserved stock back to available stock when payment fails.
     */
    @Transactional
    public void releaseStock(InventoryReleaseCommand cmd) {
        String eventId = cmd.getEventId();
        if (eventId != null) {
            if (processedEventRepository.existsById(eventId)) {
                log.warn("🛡️ [Compensation Idempotent Guard] Release command {} already processed. Skipping!", eventId);
                return;
            }
            processedEventRepository.saveAndFlush(new ProcessedEventEntity(eventId, "InventoryCompensation"));
        }

        log.warn("🔄 [Saga Compensation] Executing COMPENSATING STOCK RELEASE for order: {} | Product: {} | Qty: {}",
                cmd.getOrderNumber(), cmd.getProductName(), cmd.getQuantity());

        stockRepository.findByProductName(cmd.getProductName()).ifPresent(stock -> {
            stock.release(cmd.getQuantity());
            stockRepository.saveAndFlush(stock);
            log.info("✅ [Saga Compensation] Released {} units of '{}' back to available stock (New Available: {})",
                    cmd.getQuantity(), cmd.getProductName(), stock.getAvailableStock());
        });
    }

    private void enqueueInventoryReserved(OrderCreatedEvent orderEvent, int qty) {
        String outboxEventId = "EVT-INV-RES-" + UUID.randomUUID().toString().substring(0, 8);
        InventoryReservedEvent reservedEvent = new InventoryReservedEvent(
                outboxEventId,
                orderEvent.getOrderNumber(),
                orderEvent.getCustomerId(),
                orderEvent.getProductName(),
                qty,
                orderEvent.getTotalAmount(),
                orderEvent.getPaymentMethod()
        );
        saveOutboxEvent(outboxEventId, KafkaTopicConstants.TOPIC_INVENTORY_RESERVED,
                orderEvent.getCustomerId(), orderEvent.getOrderNumber(), "INVENTORY_RESERVED", reservedEvent);
    }

    private void enqueueInventoryFailed(OrderCreatedEvent orderEvent, String reason) {
        log.warn("❌ [InventoryService] REJECTED order: {}. Reason: {}", orderEvent.getOrderNumber(), reason);
        String outboxEventId = "EVT-INV-FAIL-" + UUID.randomUUID().toString().substring(0, 8);
        InventoryFailedEvent failedEvent = new InventoryFailedEvent(
                outboxEventId,
                orderEvent.getOrderNumber(),
                orderEvent.getCustomerId(),
                orderEvent.getProductName(),
                orderEvent.getQuantity(),
                reason
        );
        saveOutboxEvent(outboxEventId, KafkaTopicConstants.TOPIC_INVENTORY_FAILED,
                orderEvent.getCustomerId(), orderEvent.getOrderNumber(), "INVENTORY_FAILED", failedEvent);
    }

    private void saveOutboxEvent(String eventId, String topic, String partitionKey,
                                 String aggregateId, String eventType, Object payload) {
        try {
            String json = objectMapper.writeValueAsString(payload);
            String traceparent = currentTraceparent();
            InventoryOutboxEventEntity outbox = new InventoryOutboxEventEntity(
                    eventId, topic, partitionKey != null ? partitionKey : aggregateId,
                    aggregateId, eventType, json, traceparent
            );
            outboxEventRepository.save(outbox);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Error serializing inventory outbox payload", e);
        }
    }

    private String currentTraceparent() {
        if (tracer != null && tracer.currentSpan() != null) {
            var ctx = tracer.currentSpan().context();
            return "00-" + ctx.traceId() + "-" + ctx.spanId() + "-01";
        }
        return null;
    }

    public List<InventoryStockEntity> getAllStocks() {
        return stockRepository.findAll();
    }
}
