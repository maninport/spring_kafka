package com.course.kafka.manin.producer;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.course.kafka.manin.entity.Invoice;
import com.fasterxml.jackson.core.JsonProcessingException;

// @Service
public class InvoiceProducer {
    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    public void sendInvoice(Invoice invoice) {
        try {
            String invoiceJson = objectMapper.writeValueAsString(invoice);
            kafkaTemplate.send("t-invoice", (int) invoice.getAmount() % 2, invoice.getInvoiceNumber(), invoiceJson);
            System.out.println("Sent invoice: " + invoice);
        } catch (JsonProcessingException e) {
            e.printStackTrace();
        }
    }
}
