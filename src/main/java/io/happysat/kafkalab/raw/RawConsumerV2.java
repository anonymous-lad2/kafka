package io.happysat.kafkalab.raw;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.OutOfOrderSequenceException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.*;

public class RawConsumerV2 {

    private final Properties consumerProps = new Properties();
    private final Properties producerProps = new Properties();

    public RawConsumerV2() {
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "orders-enricher-group");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:19092");
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        producerProps.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        producerProps.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120000);
        // transactional.id implicitly turns on enable.idempotence=true & acks=all
        // producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "order-enricher-tx-0");
    }

    void main(String[] args) {
        Thread mainThread = Thread.currentThread();
        String instanceId = args.length > 0 ? args[0] : "0";
        producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "order-enricher-tx-" + instanceId);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
             KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {

            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                consumer.wakeup();
                try {
                    mainThread.join();
                } catch (InterruptedException ignored) {}
            }));

            producer.initTransactions();

            consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    System.out.println("Revoked: " + partitions + " (offsets are managed by transactions)");
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    System.out.println("Assigned: " + partitions);
                }
            });

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                if (records.isEmpty()) continue;

                try {
                    producer.beginTransaction();

                    Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>();
                    for (ConsumerRecord<String, String> rec : records) {
                        String enriched = rec.value() == null ? null : rec.value().toUpperCase();
                        producer.send(new ProducerRecord<>("enriched-orders", rec.key(), enriched));

                        offsetsToCommit.put(
                                new TopicPartition(rec.topic(), rec.partition()),
                                new OffsetAndMetadata(rec.offset() + 1)
                        );
                    }

                    producer.sendOffsetsToTransaction(offsetsToCommit, consumer.groupMetadata());
                    producer.commitTransaction();
                    System.out.printf("Committed tx batch (%d records)%n", records.count());
                } catch (ProducerFencedException | OutOfOrderSequenceException | AuthorizationException e) {
                    // Fatal errors — cannot recover this producer instance
                    throw e;
                } catch (KafkaException e) {
                    // Retriable error — roll back output messages AND offsets, then rewind consumer
                    producer.abortTransaction();
                    resetConsumerToLastCommittedOffsets(consumer, records.partitions());
                }
            }
        } catch (WakeupException e) {
            // Expected during graceful shutdown
        }
    }

    private static void resetConsumerToLastCommittedOffsets(
            KafkaConsumer<String, String> consumer,
            Set<TopicPartition> partitions) {
        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(partitions);
        for (TopicPartition tp : partitions) {
            OffsetAndMetadata offsetMeta = committed.get(tp);
            if (offsetMeta != null) {
                consumer.seek(tp, offsetMeta.offset());
            } else {
                consumer.seekToBeginning(List.of(tp));
            }
        }
    }
}
