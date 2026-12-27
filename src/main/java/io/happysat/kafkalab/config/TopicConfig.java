package io.happysat.kafkalab.config;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

@Configuration
public class TopicConfig {

    @Value("${app.kafka.orders-topic}")
    private String topicName;

    @Bean
    public KafkaAdmin kafkaAdmin(KafkaConnectionDetails connectionDetails) {
        Map<String, Object> config = new HashMap<>();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, connectionDetails.getBootstrapServers());

        return new KafkaAdmin(config);
    }

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(topicName)
                .partitions(3)
                .replicas(1)
                .config("retention.ms", "86400000")
                .build();
    }

    @Bean
    public  NewTopic ordersDltTopic() {
        return TopicBuilder.name(topicName + ".DLT")
                .partitions(3)
                .replicas(1)
                .config("retention.ms", "604800000")
                .build();
    }
}
