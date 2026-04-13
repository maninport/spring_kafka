package com.course.kafka.manin.producer;

import java.util.logging.Logger;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.PurchaseRequest;
import com.fasterxml.jackson.databind.ObjectMapper;

// @Service
public class PurchaseRequestProducer {

    private static final Logger logger = Logger.getLogger(PurchaseRequestProducer.class.getName());

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    public void sendPurchaseRequest(PurchaseRequest purchaseRequest) {
        try {
            String message = objectMapper.writeValueAsString(purchaseRequest);
            kafkaTemplate.send("t-purchase-requests", purchaseRequest.getRequestNumber(), message);
            logger.info("Sent purchase request: " + message);
        } catch (Exception e) {
            logger.severe("Error sending purchase request: " + e.getMessage());
        }
    }

}
