package com.course.kafka.manin.broker.consumer;

import java.util.logging.Logger;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.broker.message.CdcMessage;
import com.course.kafka.manin.broker.message.MarketingPromotionMessage;
import com.course.kafka.manin.broker.message.MarketingSalesMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;

@Service
public class CdcMarketingConsumer {

    private static final Logger log = Logger.getLogger(CdcMarketingConsumer.class.getName());

    @Autowired
    private ObjectMapper objectMapper;

    @KafkaListener(topics = "t-cdc-marketing.public.mkt_promotions")
    public void listenPromotion(String message) throws JsonMappingException, JsonProcessingException {
        var promotion = objectMapper.readValue(message, new TypeReference<CdcMessage<MarketingPromotionMessage>>() {
        });
        log.info("Received Promotion: " + promotion);
    }

    @KafkaListener(topics = "t-cdc-marketing.public.mkt_sales")
    public void listenSale(String message) throws JsonMappingException, JsonProcessingException {
        var sale = objectMapper.readValue(message, new TypeReference<CdcMessage<MarketingSalesMessage>>() {
        });
        log.info("Received Sale: " + sale);
    }

}
