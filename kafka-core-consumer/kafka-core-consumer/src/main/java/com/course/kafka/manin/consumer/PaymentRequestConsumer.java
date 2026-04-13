package com.course.kafka.manin.consumer;

import org.slf4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.PaymentRequest;
import com.course.kafka.manin.entity.PurchaseRequest;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;

// @Service
public class PaymentRequestConsumer {

    private static final Logger LOG = org.slf4j.LoggerFactory.getLogger(PaymentRequestConsumer.class);

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    @Qualifier("cachePaymentRequest")
    private Cache<String, Boolean> cachePaymentRequest;

    private boolean isExistsCache(String sha256Code) {
        Boolean exists = cachePaymentRequest.getIfPresent(sha256Code);
        if (exists != null && exists) {
            LOG.info("Payment request already processed: {}", sha256Code);
            return true;
        }
        return false;
    }

    @KafkaListener(topics = "t-payment-request", containerFactory = "paymentRequestContainerFactory")
    private void listenPaymentRequest(String message) {
        try {
            PaymentRequest paymentRequest = objectMapper.readValue(message, PaymentRequest.class);
            String uniqueKey = paymentRequest.calculateSha256();

            if (isExistsCache(uniqueKey)) {
                LOG.info(uniqueKey + " already exists in cache, skipping processing.");
                return; // Skip processing if already exists in cache
            }

            // Process the payment request
            LOG.info("Processing payment request: {}", paymentRequest);

            // Add to cache to avoid reprocessing
            cachePaymentRequest.put(uniqueKey, true);
        } catch (Exception e) {
            LOG.error("Error processing payment request: {}", e.getMessage(), e);
        }
    }
}
