package com.course.kafka.manin.consumer;

import org.slf4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.PurchaseRequest;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;

// @Service
public class PurchaseRequestConsumer {

    private static final Logger LOG = org.slf4j.LoggerFactory.getLogger(PurchaseRequestConsumer.class);

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    @Qualifier("cachePurchaseRequest")
    private Cache<String, Boolean> cachePurchaseRequest;

    private boolean isExistsCache(String requestNumber) {
        Boolean exists = cachePurchaseRequest.getIfPresent(requestNumber);
        if (exists != null && exists) {
            LOG.info("Purchase request already processed: {}", requestNumber);
            return true;
        }
        return false;
    }

    @KafkaListener(topics = "t-purchase-requests")
    private void listenPurchaseRequest(String message) {
        try {
            PurchaseRequest purchaseRequest = objectMapper.readValue(message, PurchaseRequest.class);
            String requestNumber = purchaseRequest.getRequestNumber();

            if (isExistsCache(requestNumber)) {
                LOG.info(requestNumber + " already exists in cache, skipping processing.");
                return; // Skip processing if already exists in cache
            }

            // Process the purchase request
            LOG.info("Processing purchase request: {}", purchaseRequest);

            // Add to cache to avoid reprocessing
            cachePurchaseRequest.put(requestNumber, true);
        } catch (Exception e) {
            LOG.error("Error processing purchase request: {}", e.getMessage(), e);
        }
    }
}
