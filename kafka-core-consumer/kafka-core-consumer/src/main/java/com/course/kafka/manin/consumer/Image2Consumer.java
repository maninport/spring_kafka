package com.course.kafka.manin.consumer;

import java.util.logging.Logger;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.stereotype.Service;
import org.springframework.retry.annotation.Backoff;

import com.course.kafka.manin.entity.Image;
import com.fasterxml.jackson.databind.ObjectMapper;

// @Service
public class Image2Consumer {

    private static final Logger LOG = Logger.getLogger(ImageConsumer.class.getName());

    @Autowired
    private ObjectMapper objectMapper;

    @RetryableTopic(autoCreateTopics = "true", attempts = "4", topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE, backoff = @Backoff(delay = 3000, multiplier = 1.5, maxDelay = 10000, random = true), dltTopicSuffix = "-dead")
    @KafkaListener(topics = "t-image-2", concurrency = "2")
    public void listenImage(ConsumerRecord<String, String> record) throws Exception {
        Image image = objectMapper.readValue(record.value(), Image.class);
        if ("svg".equalsIgnoreCase(image.getType())) {
            throw new IllegalArgumentException("SVG images are not allowed");
        }
        LOG.info("Received image: " + record.value() + ", partition: " + record.partition());
    }
}
