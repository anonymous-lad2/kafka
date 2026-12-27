package io.happysat.kafkalab.model;


import java.math.BigDecimal;
import java.time.Instant;

public record OrderEvent(String orderId, String status, BigDecimal amount, Instant createdAt) {
}
