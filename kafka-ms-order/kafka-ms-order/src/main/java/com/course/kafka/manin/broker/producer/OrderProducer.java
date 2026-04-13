package com.course.kafka.manin.broker.producer;

import java.util.ArrayList;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.broker.message.OrderMessage;

@Service
public class OrderProducer {
    @Autowired
    private KafkaTemplate<String, OrderMessage> kafkaTemplate;

    private static final Logger LOG = LoggerFactory.getLogger(OrderProducer.class);

    public void sendOrderMessage(OrderMessage orderMessage) {
        var producerRecord = createProducerRecord(orderMessage);
        kafkaTemplate.send(producerRecord)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        LOG.error("Failed to send message: {}", ex.getMessage());
                    } else {
                        LOG.info("Message sent successfully: {}", orderMessage);
                    }
                });

        LOG.info("Just a dummy message for order {}, item {}", orderMessage.getOrderNumber(),
                orderMessage.getItemName());
    }

    public ProducerRecord<String, OrderMessage> createProducerRecord(OrderMessage orderMessage) {
        var surprisesBonus = StringUtils.startsWith(orderMessage.getOrderLocation(), "A") ? 25 : 15;
        var kafkaHeader = new ArrayList<Header>();
        kafkaHeader.add(new RecordHeader("supriseBonus", Integer.toString(surprisesBonus).getBytes()));
        return new ProducerRecord<>("t-commodity-order", null, orderMessage.getOrderNumber(), orderMessage,
                kafkaHeader);
    }
}
