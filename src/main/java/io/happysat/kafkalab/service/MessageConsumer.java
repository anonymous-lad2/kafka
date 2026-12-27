package io.happysat.kafkalab.service;

import io.happysat.kafkalab.model.CustomMessage;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

@Service
public class MessageConsumer {

    @KafkaListener(topics = "${app.kafka.orders-topic}", groupId = "sample-consumer-group")
    public void listen(CustomMessage message, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
        
        if ("fail".equalsIgnoreCase(message.getDescription())) {
            throw new RuntimeException("Simulated failure for " + message.getOrderId());
        }

        System.out.println(
            "Received order: " + message.getOrderId()
            + " - " + message.getDescription()
            + " | Partition: " + partition
            + " | Thread name: " + Thread.currentThread().getName()
        );
    }
}