package com.course.kafka.manin.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Image;
import com.fasterxml.jackson.databind.ObjectMapper;

// @Service
public class Image2Producer {
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    public void sendImageToPartition(Image image, int partition) {
        try {
            String message = objectMapper.writeValueAsString(image);
            kafkaTemplate.send("t-image-2", partition, image.getType(), message);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
