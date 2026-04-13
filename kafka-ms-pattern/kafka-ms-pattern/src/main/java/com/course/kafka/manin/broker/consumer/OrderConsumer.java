package com.course.kafka.manin.broker.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.broker.message.OrderMessage;

@Service
public class OrderConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(OrderConsumer.class);

    @KafkaListener(topics = "t-commodity-order")
    public void consume(OrderMessage orderMessage) {
        var totalAmount = orderMessage.getPrice() * orderMessage.getQuantity();
        LOG.info("Order received: {} for item: {}, credit card number: {}, total amount: {}",
                orderMessage.getOrderNumber(),
                orderMessage.getItemName(), orderMessage.getCreditCardNumber(), totalAmount);
    }
}
