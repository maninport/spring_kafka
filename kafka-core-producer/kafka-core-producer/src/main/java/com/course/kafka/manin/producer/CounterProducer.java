package com.course.kafka.manin.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

// @Service
public class CounterProducer {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    // Create a method that takes an integer parameter number.
    // It then runs a for loop from 0 to the parameter, excluding the parameter
    // itself. Inside the loop, it sends a message to Kafka topic `t-counter`.
    // The message is a string that starts with "Data " and ends with the current
    // loop index.
    // The message has no key.
    public void sendCounter(int number) {
        for (int i = 0; i < number; i++) {
            String message = "Data " + i;
            kafkaTemplate.send("t-counter", message);
        }
    }

}
