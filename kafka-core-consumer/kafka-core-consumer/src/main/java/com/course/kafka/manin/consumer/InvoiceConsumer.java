package com.course.kafka.manin.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Invoice;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.kafka.annotation.KafkaListener;

// @Service
public class InvoiceConsumer {
    private static final Logger logger = LoggerFactory.getLogger(InvoiceConsumer.class);

    @Autowired
    private ObjectMapper objectMapper;

    @KafkaListener(topics = "t-invoice", concurrency = "2", containerFactory = "InvoiceDltContainerFactory")
    public void listen(String message) {
        try {
            Invoice invoice = objectMapper.readValue(message, Invoice.class);
            if (invoice.getAmount() < 1) {
                throw new IllegalArgumentException("Invalid invoice amount: " + invoice.getAmount());
            }

            logger.info("Received invoice: {}", invoice);
        } catch (JsonProcessingException e) {
            logger.error("Error processing invoice message: {}", message, e);
        }
    }
}
