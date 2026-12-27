package io.happysat.kafkalab;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.context.ImportTestcontainers;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.assertj.core.api.Assertions.assertThat;


import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import io.happysat.kafkalab.model.CustomMessage;
import io.happysat.kafkalab.service.MessageConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;


@SpringBootTest
@ImportTestcontainers(MyContainers.class)
@Testcontainers
public class MessageConsumerTest {
    
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @MockitoSpyBean
    private MessageConsumer messageConsumer;

    private ConsumerRecord<String, String> awaitDltRecord(String expectedKey) {
        var props = KafkaTestUtils.consumerProps(
                MyContainers.kafka.getBootstrapServers(),
                "dlt-test-" + UUID.randomUUID(),
                false
        );
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (Consumer<String, String> dltConsumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            dltConsumer.subscribe(List.of("orders.DLT"));
            await().pollInSameThread().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
                dltConsumer.poll(Duration.ofMillis(500)).forEach(records::add);
                assertThat(records).anyMatch(r -> expectedKey.equals(r.key()));
            });
        }
        return records.stream().filter(r -> expectedKey.equals(r.key())).findFirst().orElseThrow();
    }
    @Test
    void testConsumerReceivesMessage() {
        CustomMessage message = new CustomMessage("Test", "Hello from test");
        kafkaTemplate.send("orders", message.getOrderId(), message);
        
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            // Assert that the message was received
            verify(messageConsumer).listen(
                argThat(m -> "Test".equals(m.getOrderId()) && 
                "Hello from test".equals(m.getDescription())), 
                anyInt());
        });
    }

    @Test
    void TestErrorMessage() {
        CustomMessage message = new CustomMessage("Error", "fail");
        kafkaTemplate.send("orders", message.getOrderId(), message);

        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
            verify(messageConsumer, times(3)).listen(
                argThat(m -> "Error".equals(m.getOrderId()) && "fail".equals(m.getDescription())),
                anyInt())
        );
        var dlt = awaitDltRecord("Error");
        assertThat(dlt.headers().lastHeader("kafka_dlt-exception-cause-fqcn")).isNotNull();
    }

    @Test
    void TestInvalidJson() {
        kafkaTemplate.send("orders", "bad-json", "{not-valid-json".getBytes(StandardCharsets.UTF_8));

        var dlt = awaitDltRecord("bad-json");
        assertThat(dlt.value()).isEqualTo("{not-valid-json");
        assertThat(dlt.headers().lastHeader("kafka_dlt-exception-fqcn")).isNotNull();
    }
}