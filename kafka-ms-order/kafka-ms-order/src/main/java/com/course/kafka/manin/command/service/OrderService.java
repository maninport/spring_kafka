package com.course.kafka.manin.command.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.api.request.OrderRequest;
import com.course.kafka.manin.broker.message.OrderMessage;
import com.course.kafka.manin.command.action.OrderAction;
import com.course.kafka.manin.entity.Order;

@Service
public class OrderService {

    @Autowired
    private OrderAction action;

    public String saveOrder(OrderRequest orderRequest) {
        Order orderEntity = action.convertToOrder(orderRequest);

        action.saveToDatabase(orderEntity);

        orderEntity.getOrderItems().forEach(item -> {
            OrderMessage orderMessage = action.convertToOrderMessage(item);
            action.sendToKafka(orderMessage);
        });

        return orderEntity.getOrderNumber();
    }

}
