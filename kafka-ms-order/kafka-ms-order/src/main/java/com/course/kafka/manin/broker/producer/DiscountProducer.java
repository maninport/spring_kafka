package com.course.kafka.manin.broker.producer;

import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.broker.message.DiscountMessage;
import com.course.kafka.manin.broker.message.PromotionMessage;

@Service
public class DiscountProducer {

    @Autowired
    private KafkaTemplate<String, DiscountMessage> kafkaTemplate;

    private static final Logger LOG = LoggerFactory.getLogger(DiscountProducer.class);

    public void sendDiscount(DiscountMessage discountMessage) {
        LOG.info("Sending discount message: {}", discountMessage);
        try {
            var sentMes = kafkaTemplate
                    .send("t-commodity-promotion", discountMessage.getDiscountCode(), discountMessage)
                    .get(3, TimeUnit.SECONDS);
            LOG.info("Discount code : {} sent succesfully", sentMes.getProducerRecord().value());
        } catch (Exception e) {
            LOG.error("Error sending discount message: {}", discountMessage.getDiscountCode());
        }
        LOG.info("dummy message for discount {}", discountMessage.getDiscountCode());
    }

}
