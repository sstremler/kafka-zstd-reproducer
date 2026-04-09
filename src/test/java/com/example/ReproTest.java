package com.example;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public class ReproTest {

    static final String TOPIC = "zstd-reproducer";

    @Test
    public void createTopic() throws ExecutionException, InterruptedException, TimeoutException {
        System.out.println("[STEP 1] Creating topic with compression.type=zstd");

        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");

        try (AdminClient admin = AdminClient.create(props)) {
            NewTopic topic = new NewTopic(TOPIC, 1, (short) 1)
                    .configs(Map.of(
                            TopicConfig.COMPRESSION_TYPE_CONFIG, "zstd"
                    ));

            CreateTopicsResult result = admin.createTopics(List.of(topic));
            result.all().get(10, TimeUnit.SECONDS);
            System.out.println("[STEP 1] Topic created (or already exists).");
        }
    }

    @Test
    public void produceMessage() throws ExecutionException, InterruptedException, TimeoutException {
        System.out.println("[STEP 2] Sending record with producer compression.type=zstd");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
//        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, "0");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(TOPIC, "key-1", "payload".repeat(5000));

            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata meta = future.get(12, TimeUnit.SECONDS);

            System.out.printf("[STEP 2] Record sent → partition=%d offset=%d%n",
                    meta.partition(), meta.offset());
        }
    }
}
