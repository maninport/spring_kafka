package com.course.kafka.manin.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Employee;
import com.fasterxml.jackson.databind.ObjectMapper;

// @Service
public class Employee2JsonConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(Employee2JsonConsumer.class);

    @Autowired
    private ObjectMapper objectMapper;

    @KafkaListener(topics = "t-employee-2")
    public void consume(String message) {
        try {
            Employee employee = objectMapper.readValue(message, Employee.class);
            LOG.info("Received employee: {}", employee);
        } catch (Exception e) {
            LOG.error("Error processing message: {}", message, e);
        }
    }
}
