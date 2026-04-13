package com.course.kafka.manin.broker.consumer;

import java.util.Objects;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.broker.message.OrderMessage;
import com.course.kafka.manin.broker.message.OrderReplyMessage;

@Service
public class OrderReplyConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(OrderReplyConsumer.class);

    @KafkaListener(topics = "t-commodity-order")
    @SendTo("t-commodity-order-reply")
    public OrderReplyMessage handleOrderMessage(ConsumerRecord<String, OrderMessage> orderMessage) {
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

        var replyMessage = new OrderReplyMessage("Order processed successfully" +
                value.getOrderNumber() + bonus);
        return replyMessage;
    }

}
