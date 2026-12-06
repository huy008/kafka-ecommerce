package com.ecommerce.inventory.repository;

import com.ecommerce.inventory.entity.InventoryOutboxEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface InventoryOutboxEventRepository extends JpaRepository<InventoryOutboxEventEntity, Long> {
    List<InventoryOutboxEventEntity> findTop20ByStatusOrderByCreatedAtAsc(String status);
    long countByStatus(String status);
}
