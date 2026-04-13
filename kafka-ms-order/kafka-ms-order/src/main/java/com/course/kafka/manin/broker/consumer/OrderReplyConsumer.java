package com.course.kafka.manin.broker.consumer;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class OrderReplyConsumer {

    @KafkaListener(topics = "t-commodity-order-reply")
    public void handleOrderReply(String message) {
        // Process the order reply message
        // For example, log the message or update the order status
        System.out.println("Received order reply: " + message);
    }

}
