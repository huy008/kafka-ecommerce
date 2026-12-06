package com.ecommerce.payment.repository;

import com.ecommerce.payment.entity.PaymentOutboxEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface PaymentOutboxEventRepository extends JpaRepository<PaymentOutboxEventEntity, Long> {
    List<PaymentOutboxEventEntity> findTop20ByStatusOrderByCreatedAtAsc(String status);
    long countByStatus(String status);
}
