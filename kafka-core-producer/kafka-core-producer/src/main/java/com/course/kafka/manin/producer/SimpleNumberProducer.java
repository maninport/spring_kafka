package com.course.kafka.manin.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.course.kafka.manin.entity.SimpleNumber;

// @Service
public class SimpleNumberProducer {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    public void sendSimpleNumber(SimpleNumber simpleNumber) {
        try {
            String message = objectMapper.writeValueAsString(simpleNumber);
            kafkaTemplate.send("t-simple-number", message);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

}
