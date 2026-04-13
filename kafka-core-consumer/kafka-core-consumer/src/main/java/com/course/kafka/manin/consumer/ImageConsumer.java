package com.course.kafka.manin.consumer;

import java.util.logging.Logger;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Image;
import com.fasterxml.jackson.databind.ObjectMapper;

// @Service
public class ImageConsumer {

    private static final Logger LOG = Logger.getLogger(ImageConsumer.class.getName());

    @Autowired
    private ObjectMapper objectMapper;

    @KafkaListener(topics = "t-image", containerFactory = "ImageRetryContainerFactory", concurrency = "2")
    public void listenImage(ConsumerRecord<String, String> record) throws Exception {
        Image image = objectMapper.readValue(record.value(), Image.class);
        if ("svg".equalsIgnoreCase(image.getType())) {
            throw new IllegalArgumentException("SVG images are not allowed");
        }
        LOG.info("Received image: " + record.value() + ", partition: " + record.partition());
    }
}
