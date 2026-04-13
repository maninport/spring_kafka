package com.course.kafka.manin.broker.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.broker.message.PersonMessage;
import com.fasterxml.jackson.databind.ObjectMapper;

@Service
public class PersonProducer {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    public void publish(PersonMessage personMessage) {
        try {
            var value = objectMapper.writeValueAsString(personMessage);
            kafkaTemplate.send("t-person-address-custom", value);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

}
