package com.course.kafka.manin.consumer;

import java.util.logging.Logger;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Commodity;
import com.fasterxml.jackson.databind.ObjectMapper;

// @Service
public class CommodityNotificationConsumer {

    private static final Logger LOG = Logger.getLogger(CommodityNotificationConsumer.class.getName());

    @Autowired
    private ObjectMapper objectMapper;

    @KafkaListener(topics = "t-commodity", groupId = "consumer-group-notification")
    public void consume(String message) {
        try {
            Commodity commodity = objectMapper.readValue(message, Commodity.class);
            LOG.info("Received commodity notification: " + commodity);
        } catch (Exception e) {
            LOG.severe("Error processing message: " + message + ", error: " + e.getMessage());
        }
    }

}
