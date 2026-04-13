package com.course.kafka.manin.producer;



import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

// @Service
public class FixedRate2Producer {
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    private static final Logger LOG = LoggerFactory.getLogger(FixedRateProducer.class.getName());

    private int i = 0;
    @Scheduled(fixedRate = 1000) // 1 seconds
    public void sendMessage() {
        i++;
        LOG.info("i is {}" , i);
        kafkaTemplate.send("t-fixedrate-2", "Fixed Rate: " +i);
    }
}
