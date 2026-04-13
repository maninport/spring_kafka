package com.course.kafka.manin.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

// @Service
public class HelloKafkaProducer {
    @Autowired
    public KafkaTemplate <String, String> kafkaTemplate;
    public void sendMessage(String message){
        kafkaTemplate.send("t-hello",message);
    }
}
