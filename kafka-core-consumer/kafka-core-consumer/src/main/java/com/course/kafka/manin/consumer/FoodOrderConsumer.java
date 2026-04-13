package com.course.kafka.manin.consumer;

import com.course.kafka.manin.entity.FoodOrder;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

// @Service
public class FoodOrderConsumer {

    private static final Logger LOG = org.slf4j.LoggerFactory.getLogger(FoodOrderConsumer.class);

    @Autowired
    private ObjectMapper objectMapper;

    private static final int MAX_AMOUNT_ORDER = 7;

    @KafkaListener(topics = "t-food-order", errorHandler = "myFoodOrderErrorHandler")
    private void listenFoodOrder(String message) throws Exception {
        FoodOrder foodOrder = objectMapper.readValue(message, FoodOrder.class);
        if (foodOrder.getAmount() > MAX_AMOUNT_ORDER) {
            LOG.error("Order amount {} exceeds the maximum allowed ({}) for order: {}", foodOrder.getAmount(),
                    MAX_AMOUNT_ORDER, foodOrder);
            throw new IllegalArgumentException("Order amount exceeds the maximum allowed: " + MAX_AMOUNT_ORDER);
        }
        LOG.info("Received food order: {}", foodOrder);
    }

}
