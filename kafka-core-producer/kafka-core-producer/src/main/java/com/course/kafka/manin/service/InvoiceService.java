package com.course.kafka.manin.service;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Invoice;

@Service
public class InvoiceService {

    private static final AtomicInteger COUNTER = new AtomicInteger();

    public Invoice generateInvoice(String currency) {
        String invoiceNumber = "INV-" + COUNTER.incrementAndGet();
        double amount = Math.round(ThreadLocalRandom.current().nextDouble(100, 1000) * 100.0) / 100.0; // Random amount
                                                                                                       // between 100
                                                                                                       // and 1000
        return new Invoice(invoiceNumber, amount, currency);
    }

}
