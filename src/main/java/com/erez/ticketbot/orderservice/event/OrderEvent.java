package com.erez.ticketbot.orderservice.event;

import java.math.BigDecimal;

public record OrderEvent(
        String transactionId,
        Long userId,
        Long eventId,
        Long ticketCount,
        BigDecimal totalPrice,
        Long orderId,
        EventType eventType,
        String errorMessage
) {

    public OrderEvent {
        if (transactionId == null || transactionId.isBlank()) {
            throw new IllegalArgumentException("Transaction ID cannot be null or empty");
        }
        if (eventType == null) {
            throw new IllegalArgumentException("Event type cannot be null");
        }
    }


    public OrderEvent(String transactionId, Long userId, Long eventId, Long ticketCount, BigDecimal totalPrice, EventType eventType) {

        this(transactionId, userId, eventId, ticketCount, totalPrice, null, eventType, null);
    }


    public OrderEvent(String transactionId, Long userId, Long eventId,Long ticketCount, BigDecimal totalPrice, Long orderId, EventType eventType) {

        this(transactionId, userId, eventId, ticketCount, totalPrice, orderId, eventType, null);
    }


    public static OrderEvent failure(String transactionId, Long userId, Long eventId, Long ticketCount, EventType eventType, String errorMessage) {

        return new OrderEvent(transactionId, userId, eventId, ticketCount, null, null, eventType, errorMessage);
    }


    public static OrderEvent compensation(String transactionId, EventType eventType) {
        return new OrderEvent(transactionId, null, null, null, null, null, eventType, null);
    }


    public enum EventType {
        INVENTORY_RESERVED,
        ORDER_CREATED,
        ORDER_CREATION_FAILED,
        COMPENSATE_ORDER,
        ORDER_COMPENSATED
    }
}
