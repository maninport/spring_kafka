package com.course.kafka.manin.broker.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.broker.message.DiscountMessage;
import com.course.kafka.manin.broker.message.PromotionMessage;

// @Service
@KafkaListener(topics = "t-commodity-promotion")
public class PromotionConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(PromotionConsumer.class);

    @KafkaHandler
    public void handlePromotionMessage(PromotionMessage promotionMessage) {
        LOG.info("Received promotion message: {}", promotionMessage);
        // Process the promotion message
        // For example, apply the promotion code to an order or notify users
    }

    @KafkaHandler
    public void handleDiscountMessage(DiscountMessage discountMessage) {
        LOG.info("Received discount message: {}", discountMessage);
        // Process the discount message
        // For example, apply the discount code to an order or notify users
    }

}
