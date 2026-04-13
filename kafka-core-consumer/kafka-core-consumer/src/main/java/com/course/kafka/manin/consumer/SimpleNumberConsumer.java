package com.course.kafka.manin.consumer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;

import com.course.kafka.manin.entity.SimpleNumber;

// @Service
public class SimpleNumberConsumer {

    private static final Logger LOG = org.slf4j.LoggerFactory.getLogger(SimpleNumberConsumer.class);

    @Autowired
    private ObjectMapper objectMapper;

    @KafkaListener(topics = "t-simple-number")
    private void listenSimpleNumber(String message) {
        try {
            Integer number = objectMapper.readValue(message, SimpleNumber.class).getNumber();
            LOG.info("Received simple number: {}", number);
            if (number % 2 != 0) {
                throw new IllegalArgumentException("Odd number received: " + number);
            }
        } catch (Exception e) {
            LOG.error("Failed to parse message: {}", message, e);
        }
    }

}
