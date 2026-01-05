package com.erez.ticketbot.orderservice.repository;

import com.erez.ticketbot.orderservice.entity.OrderTransaction;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface OrderTransactionRepository extends JpaRepository<OrderTransaction, Long> {
    Optional<OrderTransaction> findByTransactionId(String transactionId);
    Optional<OrderTransaction> findByOrderId(Long orderId);
}
