package com.course.kafka.manin.producer;

import com.course.kafka.manin.entity.FoodOrder;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

// @Service
public class FoodOrderProducer {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    public void sendFoodOrder(FoodOrder foodOrder) {
        try {
            String message = objectMapper.writeValueAsString(foodOrder);
            kafkaTemplate.send("t-food-order", message);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

}
