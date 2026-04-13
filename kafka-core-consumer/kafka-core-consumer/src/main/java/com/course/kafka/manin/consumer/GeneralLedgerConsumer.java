package com.course.kafka.manin.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class GeneralLedgerConsumer {

    private static final Logger LOG = LoggerFactory.getLogger(GeneralLedgerConsumer.class.getName());

    @KafkaListener(topics = "t-general-ledger", id = "consumer-ledger-one")
    public void consumeMessageLedgerOne(String message) {
        LOG.info("consumeMessageLedgerOne() Received General Ledger Entry: " + message);
    }

    @KafkaListener(topics = "t-general-ledger")
    public void consumeMessageLedgerTwo(String msg) {
        LOG.info("consumeMessageLedgerTwo() Received General Ledger Entry: " + msg);
    }
}
