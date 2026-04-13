package com.course.kafka.manin.consumer;

import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

// @Service
public class KafkaKeyConsumer {

    public static final Logger LOG = LoggerFactory.getLogger(KafkaKeyConsumer.class);

    @KafkaListener(topics = "t-multi-partitions", concurrency = "4")
    public void getMessage(ConsumerRecord<String, String> record) {
        String key = record.key();
        String value = record.value();
        LOG.info("Received message with key: {} , value: {}, partition: {}", key, value, record.partition());
        try {
            TimeUnit.SECONDS.sleep(1); // Simulate processing time
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.info("Sleep interrupted: " + e.getMessage());
        }
    }

}
