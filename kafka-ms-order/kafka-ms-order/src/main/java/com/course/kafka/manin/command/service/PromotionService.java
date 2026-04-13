package com.course.kafka.manin.command.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.api.request.PromotionRequest;
import com.course.kafka.manin.broker.message.PromotionMessage;
import com.course.kafka.manin.command.action.PromotionAction;

@Service
public class PromotionService {

    @Autowired
    private PromotionAction promotionAction;

    public void processPromotionRequest(PromotionRequest request) {
        PromotionMessage message = promotionAction.convertToMessage(request);
        promotionAction.sendPromotionMessage(message);
    }
}
