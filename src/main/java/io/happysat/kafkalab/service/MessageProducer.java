package io.happysat.kafkalab.service;

import io.happysat.kafkalab.model.CustomMessage;
import lombok.RequiredArgsConstructor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
public class MessageProducer {

    private final KafkaTemplate<String, Object> template;

    @Value("${app.kafka.orders-topic}")
    private String topic;


    public void sendMessage(CustomMessage message) {
        CompletableFuture<SendResult<String, Object>> res =
                template.send(
                        topic,
                        message.getOrderId(),
                        message
                );

        res.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("Message sent successfully!");
                System.out.println("Topic: " + result.getRecordMetadata().topic());
                System.out.println("Partition: " + result.getRecordMetadata().partition());
                System.out.println("Offset: " + result.getRecordMetadata().offset());
            } else {
                System.err.println("Failed to send message: " + ex.getMessage());
            }
        });
    }
}
