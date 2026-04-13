package com.course.kafka.manin.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Commodity;
import com.course.kafka.manin.entity.Employee;
import com.fasterxml.jackson.databind.ObjectMapper;

// @Service
public class CommodityProducer {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;
    @Autowired
    private ObjectMapper objectMapper;

    public void sendMessage(Commodity commodity) {
        try {
            String jsonMessage = objectMapper.writeValueAsString(commodity);
            kafkaTemplate.send("t-commodity", commodity.getName(), jsonMessage);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
