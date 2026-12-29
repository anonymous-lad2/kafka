package io.happysat.kafkalab.raw;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;

public class RawConsumer {

    private final Properties props = new Properties();

    public RawConsumer() {
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "orders-raw-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    }


    void main() {
        Thread mainThread = Thread.currentThread();
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try{
                mainThread.join();
            } catch(InterruptedException ignored) {}
        }));

        try {
            // consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
            //     @Override
            //     public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            //         System.out.println("Revoked: " + partitions + " --> commiting sync");
            //         consumer.commitSync();
            //     }

            //     @Override
            //     public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            //         System.out.println("Assigned: " + partitions);
            //         // consumer.seekToBeginning(
            //         //         partitions
            //         // );
            //         consumer.seek(new TopicPartition("orders", 0), 30L);
            //     }
            // });

            TopicPartition p0 = new TopicPartition("orders", 0);
            consumer.assign(List.of(p0));

            while(true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> rec : records) {
                    System.out.printf("Consumed -> p=%d offset=%d key=%s val=%s%n",
                            rec.partition(), rec.offset(), rec.key(), rec.value());
                }

                if (!records.isEmpty()) {
                    consumer.commitAsync((offsets, ex) -> {
                        if (ex != null) System.err.println("Async commit failed: " + ex.getMessage());
                    });
                }
            }
        }  catch (WakeupException e) {
            // Expected during graceful shutdown
        }
        finally {
            try {
                consumer.commitSync();
            } finally {
                consumer.close();
            }
        }
    }
}
