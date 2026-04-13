package com.course.kafka.manin.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class GeneralLedgerProducer {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    public void sendGeneralLedgerEntry(String entry) {
        kafkaTemplate.send("t-general-ledger", entry);
    }
}
