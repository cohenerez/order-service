package com.erez.ticketbot.orderservice.service;

import com.erez.ticketbot.orderservice.entity.Order;
import com.erez.ticketbot.orderservice.entity.OrderTransaction;
import com.erez.ticketbot.orderservice.event.OrderEvent;
import com.erez.ticketbot.orderservice.repository.OrderRepository;
import com.erez.ticketbot.orderservice.repository.OrderTransactionRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Slf4j
public class OrderService {
    private final OrderRepository orderRepository;
    private final OrderTransactionRepository orderTransactionRepository;
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Autowired
    public OrderService(OrderRepository orderRepository,
                        OrderTransactionRepository orderTransactionRepository,
                        KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.orderRepository = orderRepository;
        this.orderTransactionRepository = orderTransactionRepository;
        this.kafkaTemplate = kafkaTemplate;
    }


    @KafkaListener(topics = "inventory-events", groupId = "order-service")
    public void handleInventoryEvent(OrderEvent event) {
        if (event.eventType() == OrderEvent.EventType.INVENTORY_RESERVED) {
            createOrderFromEvent(event);
        }
    }

    @Transactional
    private void createOrderFromEvent(OrderEvent inventoryEvent) {
        log.info("Creating order for transaction: {}", inventoryEvent.transactionId());

        try {

            Order order = Order.builder()
                    .customerId(inventoryEvent.userId())
                    .eventId(inventoryEvent.eventId())
                    .ticketCount(inventoryEvent.ticketCount())
                    .totalPrice(inventoryEvent.totalPrice())
                    .build();

            Order savedOrder = orderRepository.save(order);
            log.info("Order created with ID: {} for transaction: {}", savedOrder.getId(), inventoryEvent.transactionId());


            OrderTransaction orderTransaction = OrderTransaction.builder()
                    .transactionId(inventoryEvent.transactionId())
                    .orderId(savedOrder.getId())
                    .userId(inventoryEvent.userId())
                    .eventId(inventoryEvent.eventId())
                    .ticketCount(inventoryEvent.ticketCount())
                    .totalPrice(inventoryEvent.totalPrice())
                    .status(OrderTransaction.TransactionStatus.CREATED)
                    .build();

            orderTransactionRepository.save(orderTransaction);
            log.info("Order transaction stored in database for transaction: {}", inventoryEvent.transactionId());


            OrderEvent orderCreated = new OrderEvent(
                    inventoryEvent.transactionId(),
                    inventoryEvent.userId(),
                    inventoryEvent.eventId(),
                    inventoryEvent.ticketCount(),
                    inventoryEvent.totalPrice(),
                    savedOrder.getId(),
                    OrderEvent.EventType.ORDER_CREATED
            );

            kafkaTemplate.send("order-events", orderCreated);
            log.info("Order created event published for transaction: {}", inventoryEvent.transactionId());

        } catch (Exception e) {
            log.error("Order creation failed for transaction: {}", inventoryEvent.transactionId(), e);

            OrderEvent failureEvent = OrderEvent.failure(
                    inventoryEvent.transactionId(),
                    inventoryEvent.userId(),
                    inventoryEvent.eventId(),
                    inventoryEvent.ticketCount(),
                    OrderEvent.EventType.ORDER_CREATION_FAILED,
                    e.getMessage()
            );

            kafkaTemplate.send("order-events", failureEvent);
        }
    }


    @KafkaListener(topics = "order-events", groupId = "order-compensation")
    public void handleCompensation(OrderEvent event) {
        if (event.eventType() == OrderEvent.EventType.COMPENSATE_ORDER) {
            compensateOrder(event);
        }
    }

    @Transactional
    private void compensateOrder(OrderEvent compensationEvent) {
        log.info("Compensating order for transaction: {}", compensationEvent.transactionId());

        try {
              OrderTransaction orderTransaction = orderTransactionRepository
                    .findByTransactionId(compensationEvent.transactionId())
                    .orElse(null);

            if (orderTransaction != null) {
                Long orderId = orderTransaction.getOrderId();

                log.info("Found order transaction in database: orderId={}, userId={}, eventId={}, tickets={}, total=${}",
                        orderId,
                        orderTransaction.getUserId(),
                        orderTransaction.getEventId(),
                        orderTransaction.getTicketCount(),
                        orderTransaction.getTotalPrice());

                orderRepository.deleteById(orderId);
                log.info("Deleted order {} from database for transaction: {}", orderId, compensationEvent.transactionId());

                orderTransaction.setStatus(OrderTransaction.TransactionStatus.COMPENSATED);
                orderTransaction.setErrorMessage("Order compensated due to SAGA rollback");
                orderTransactionRepository.save(orderTransaction);

                log.info("Order transaction marked as COMPENSATED in database");
                notifyCustomer(orderTransaction, "Order cancelled due to processing issue");
                updateAnalytics(orderTransaction, "COMPENSATED");

            } else {
                log.warn("No order transaction found in database for transaction: {}", compensationEvent.transactionId());
            }

            OrderEvent compensated = OrderEvent.compensation( compensationEvent.transactionId(),OrderEvent.EventType.ORDER_COMPENSATED);

            kafkaTemplate.send("order-events", compensated);
            log.info("Order compensated successfully for transaction: {}", compensationEvent.transactionId());

        } catch (Exception e) {
            log.error("Order compensation failed for transaction: {}",
                    compensationEvent.transactionId(), e);

            orderTransactionRepository.findByTransactionId(compensationEvent.transactionId())
                    .ifPresent(txn -> {
                        txn.setStatus(OrderTransaction.TransactionStatus.FAILED);
                        txn.setErrorMessage("Compensation failed: " + e.getMessage());
                        orderTransactionRepository.save(txn);
                    });
        }
    }



    private void notifyCustomer(OrderTransaction transaction, String message) {
        log.info("Sending notification to user {}: {}", transaction.getUserId(), message);
        // TODO: Implement email/SMS notification
        // emailService.sendCancellation(transaction.getUserId(), message);
    }

    private void updateAnalytics(OrderTransaction transaction, String outcome) {
        log.info("Updating analytics - Transaction: {}, Outcome: {}", transaction.getTransactionId(), outcome);
        // TODO: Send to analytics/metrics service
        // analyticsService.track("order.compensation", transaction);
    }
}
