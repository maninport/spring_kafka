package com.course.kafka.manin.command.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.api.request.DiscountRequest;
import com.course.kafka.manin.api.request.PromotionRequest;
import com.course.kafka.manin.broker.message.DiscountMessage;
import com.course.kafka.manin.broker.message.PromotionMessage;
import com.course.kafka.manin.command.action.DiscountAction;
import com.course.kafka.manin.command.action.PromotionAction;

@Service
public class DiscountService {

    @Autowired
    private DiscountAction discountAction;

    public void processDiscountRequest(DiscountRequest request) {
        DiscountMessage message = discountAction.convertToMessage(request);
        discountAction.sendDiscountMessage(message);
    }
}
