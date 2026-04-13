package com.course.kafka.manin.consumer;

import java.util.concurrent.TimeUnit;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

// @Service
public class RebalanceConsumer {

    @KafkaListener(topics = { "t-rebalance-alpha", "t-rebalance-beta" }, groupId = "rebalance-group", concurrency = "3")
    public void listen(String message) throws InterruptedException {
        TimeUnit.SECONDS.sleep(5); // Simulate processing delay
        System.out.println("Received rebalance message: " + message);
    }
}
