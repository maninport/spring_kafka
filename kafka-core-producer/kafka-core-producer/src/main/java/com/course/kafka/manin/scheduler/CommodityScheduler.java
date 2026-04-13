package com.course.kafka.manin.scheduler;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import com.course.kafka.manin.entity.Commodity;
import com.course.kafka.manin.producer.CommodityProducer;

// @Component
public class CommodityScheduler {

    private final RestTemplate restTemplate = new RestTemplate();

    // @Autowired
    // private CommodityProducer commodityProducer;

    // @Scheduled(fixedRate = 5000)
    // public void fetchAndSendCommodities() {
    // Commodity[] commodities = restTemplate.getForObject(
    // "http://localhost:8080/api/commodities/v1/all", Commodity[].class);
    // if (commodities != null) {
    // for (Commodity commodity : commodities) {
    // commodityProducer.sendMessage(commodity);
    // }
    // }
    // }
}
