package com.course.kafka.manin.schduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class GeneralLedgerScheduler {

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    private static final Logger LOG = LoggerFactory.getLogger(GeneralLedgerScheduler.class);

    @Scheduled(cron = "0 18 9 * * *")
    public void pause() {
        LOG.info("pause listener");
        registry.getListenerContainer("consumer-ledger-one").pause();
    }

    @Scheduled(cron = "0 20 9 * * *")
    public void resume() {
        LOG.info("resume listener");
        registry.getListenerContainer("consumer-ledger-one").resume();
    }
}
