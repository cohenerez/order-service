package com.erez.ticketbot.orderservice.repository;

import com.erez.ticketbot.orderservice.entity.Order;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderRepository extends JpaRepository<Order, Long> {
}
