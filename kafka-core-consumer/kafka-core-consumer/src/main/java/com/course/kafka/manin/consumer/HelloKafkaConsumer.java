package com.course.kafka.manin.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

// @Service
public class HelloKafkaConsumer {

    @KafkaListener(topics="t-hello")
    public void listen(String message) {
        System.out.println("Received message: " + message);
    }

}
