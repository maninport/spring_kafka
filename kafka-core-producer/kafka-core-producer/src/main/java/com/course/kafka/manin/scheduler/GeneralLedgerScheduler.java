package com.course.kafka.manin.scheduler;

import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.producer.GeneralLedgerProducer;

@Service
public class GeneralLedgerScheduler {

    private static final AtomicInteger COUNTER = new AtomicInteger(0);

    @Autowired
    private GeneralLedgerProducer generalLedgerProducer;

    @Scheduled(fixedRate = 1000)
    public void sendGeneralLedgerEntry() {
        int entryId = COUNTER.incrementAndGet();
        String entry = "General Ledger Entry " + entryId;
        generalLedgerProducer.sendGeneralLedgerEntry(entry);
    }

}
