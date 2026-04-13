package com.course.kafka.manin.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

// @Service
public class FixedRate2Consumer {

    @KafkaListener(topics = "t-fixedrate-2")
    public void listen(String message) {
        System.out.println("Received message: " + message);
    }

}
