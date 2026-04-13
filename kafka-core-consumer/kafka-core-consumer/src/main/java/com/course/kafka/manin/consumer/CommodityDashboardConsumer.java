package com.course.kafka.manin.consumer;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Commodity;
import com.fasterxml.jackson.databind.ObjectMapper;

// @Service
public class CommodityDashboardConsumer {

    private static final Logger LOG = Logger.getLogger(CommodityDashboardConsumer.class.getName());

    @Autowired
    private ObjectMapper objectMapper;

    @KafkaListener(topics = "t-commodity", groupId = "consumer-group-dashboard")
    public void consume(String message) {
        try {
            Commodity commodity = objectMapper.readValue(message, Commodity.class);
            LOG.info("Received commodity dashboard: " + commodity);
            TimeUnit.SECONDS.sleep(ThreadLocalRandom.current().nextInt(5)); // Simulate processing time

        } catch (Exception e) {
            LOG.severe("Error processing message: " + message + ", error: " + e.getMessage());
        }
    }

}
