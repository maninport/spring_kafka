package com.course.kafka.manin.command.action;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.DiscountMessage;
import com.course.kafka.manin.broker.message.PromotionMessage;
import com.course.kafka.manin.broker.producer.DiscountProducer;
import com.course.kafka.manin.broker.producer.PromotionProducer;

@Component
public class DiscountAction {

    @Autowired
    private DiscountProducer discountProducer;

    public com.course.kafka.manin.broker.message.DiscountMessage convertToMessage(
            com.course.kafka.manin.api.request.DiscountRequest request) {
        return new com.course.kafka.manin.broker.message.DiscountMessage(request.getDiscountCode(),
                request.getDiscountPercentage());
    }

    public void sendDiscountMessage(DiscountMessage discountMessage) {
        discountProducer.sendDiscount(discountMessage);
    }
}
