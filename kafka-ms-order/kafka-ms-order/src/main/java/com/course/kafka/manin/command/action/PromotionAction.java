package com.course.kafka.manin.command.action;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.PromotionMessage;
import com.course.kafka.manin.broker.producer.PromotionProducer;

@Component
public class PromotionAction {

    @Autowired
    private PromotionProducer promotionProducer;

    public com.course.kafka.manin.broker.message.PromotionMessage convertToMessage(
            com.course.kafka.manin.api.request.PromotionRequest request) {
        return new com.course.kafka.manin.broker.message.PromotionMessage(request.getPromotionCode());
    }

    public void sendPromotionMessage(PromotionMessage promotionMessage) {
        promotionProducer.sendPromotion(promotionMessage);
    }
}
