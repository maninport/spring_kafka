package com.course.kafka.manin.consumer;

import java.util.logging.Logger;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

// @Service
public class CounterConsumer {

    private static final Logger LOG = Logger.getLogger(CounterConsumer.class.getName());

    @KafkaListener(topics = "t-counter", groupId = "counter-group-fast")
    public void listen(String message) {
        try {
            LOG.info("Received fast counter message: " + message);
        } catch (Exception e) {
            LOG.severe("Error processing message: " + message + ", error: " + e.getMessage());
        }
    }

    @KafkaListener(topics = "t-counter", groupId = "counter-group-slow")
    public void listenSlow(String message) {
        try {
            LOG.info("Received slow counter message: " + message);
            Thread.sleep(3000); // Simulate slow processing
        } catch (Exception e) {
            LOG.severe("Error processing slow message: " + message + ", error: " + e.getMessage());
        }
    }

}
