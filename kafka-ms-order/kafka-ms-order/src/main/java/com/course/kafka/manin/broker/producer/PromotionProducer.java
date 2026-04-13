package com.course.kafka.manin.broker.producer;

import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import com.course.kafka.manin.broker.message.PromotionMessage;

@Service
public class PromotionProducer {

    @Autowired
    private KafkaTemplate<String, PromotionMessage> kafkaTemplate;

    private static final Logger LOG = LoggerFactory.getLogger(PromotionProducer.class);

    public void sendPromotion(PromotionMessage promotionMessage) {
        LOG.info("Sending promotion message: {}", promotionMessage);
        try {
            var sentMes = kafkaTemplate
                    .send("t-commodity-promotion", promotionMessage.getPromotionCode(), promotionMessage)
                    .get(3, TimeUnit.SECONDS);
            LOG.info("Promotion code : {} sent succesfully", sentMes.getProducerRecord().value());
        } catch (Exception e) {
            LOG.error("Error sending promotion message: {}", promotionMessage.getPromotionCode());
        }
        LOG.info("dummy message for promotion {}", promotionMessage.getPromotionCode());
    }

}
