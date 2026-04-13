package com.course.kafka.manin.broker.consumer;

import java.util.logging.Logger;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class PromotionStreamUpperCase {

    private static final Logger logger = Logger.getLogger(PromotionStreamUpperCase.class.getName());

    @KafkaListener(topics = "t-commodity-promotion-upper-case")
    public void processPromotion(String message) {
        // Process the promotion message
        // For example, log the message or update the promotion status
        logger.info("Received promotion message: " + message);
    }

}
