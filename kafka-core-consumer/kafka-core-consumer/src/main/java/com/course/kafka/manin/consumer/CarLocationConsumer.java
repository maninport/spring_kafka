package com.course.kafka.manin.consumer;

import org.slf4j.Logger;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

// @Service
public class CarLocationConsumer {

    private static final Logger LOG = org.slf4j.LoggerFactory.getLogger(CarLocationConsumer.class);

    @KafkaListener(topics = "t-location", groupId = "car-location-all")
    public void listenAll(String message) {
        LOG.info("listenAll() : {}", message);
    }

    @KafkaListener(topics = "t-location", groupId = "car-location-far", containerFactory = "carLocationFarContainerFactory")
    public void listenFar(String message) {
        LOG.info("listenFar() : {}", message);
    }

}
