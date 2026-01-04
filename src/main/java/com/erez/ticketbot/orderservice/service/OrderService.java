package com.erez.ticketbot.orderservice.service;

import com.erez.ticketbot.orderservice.client.InventoryServiceClient;
import com.erez.ticketbot.orderservice.entity.Order;
import com.erez.ticketbot.orderservice.repository.OrderRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import com.erez.ticketbot.common.event.BookingEvent;

@Service
@Slf4j
public class OrderService {
   private OrderRepository myOrderRepository;
   private InventoryServiceClient inventoryServiceClient;

   @Autowired
   public OrderService(OrderRepository orderRepository, InventoryServiceClient inventoryServiceClient) {
        this.myOrderRepository = orderRepository;
        this.inventoryServiceClient = inventoryServiceClient;
   }


    @KafkaListener(topics = "booking",groupId = "order-service")
    public void orderEvent(com.erez.ticketbot.common.event.BookingEvent bookingEvent) {
    log.info("receive order event {}", bookingEvent);
    Order order = createOrder(bookingEvent);
    inventoryServiceClient.updateInventory(order.getEventId(),order.getTicketCount());
    log.info("update order event inventory {}", order);
        myOrderRepository.save(order);

    }

    private Order createOrder(com.erez.ticketbot.common.event.BookingEvent bookingEvent) {
        return Order.builder()
                .customerId(bookingEvent.getUserId())
                .eventId(bookingEvent.getEventId())
                .ticketCount(bookingEvent.getTicketCount())
                .totalPrice(bookingEvent.getTotalPrice())
                .build();
    }

}
