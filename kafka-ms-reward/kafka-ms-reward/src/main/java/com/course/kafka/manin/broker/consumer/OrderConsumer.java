package com.course.kafka.manin.broker.consumer;

import java.util.Objects;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.broker.message.OrderMessage;

// @Service
public class OrderConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(OrderConsumer.class);

    @KafkaListener(topics = "t-commodity-order")
    public void handleOrderMessage(ConsumerRecord<String, OrderMessage> orderMessage) {
        var headers = orderMessage.headers();
        var value = orderMessage.value();

        headers.forEach(header -> {
            LOG.info("Header: {} = {}", header.key(), new String(header.value()));
        });
        var bonus = Objects.isNull(headers.lastHeader("surpriseBonus")) ? 0
                : Integer.parseInt(new String(headers.lastHeader("surpriseBonus").value()));
        LOG.info("Received order message: {}, bonus : {}", orderMessage, bonus);
        // Process the order message
        // For example, save the order to the database or notify users
    }

}
