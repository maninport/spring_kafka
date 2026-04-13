package com.course.kafka.manin.scheduler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.CarLocation;
import com.course.kafka.manin.producer.CarLocationProducer;

import jakarta.annotation.PostConstruct;

// @Service
public class CarLocationScheduler {

    private static final Logger LOG = LoggerFactory.getLogger(CarLocationScheduler.class);

    private CarLocation carLocationOne;
    private CarLocation carLocationTwo;
    private CarLocation carLocationThree;

    @Autowired
    private CarLocationProducer carLocationProducer;

    @PostConstruct
    public void init() {
        var now = System.currentTimeMillis();
        carLocationOne = new CarLocation("car-1", now, 0);
        carLocationTwo = new CarLocation("car-2", now, 95);
        carLocationThree = new CarLocation("car-3", now, 110);
    }

    @Scheduled(fixedRate = 10000)
    public void generateAndSendCarLocations() {
        long now = System.currentTimeMillis();

        carLocationOne.setTimestamp(now);
        carLocationOne.setDistance(carLocationOne.getDistance() + 1);

        carLocationTwo.setTimestamp(now);
        carLocationTwo.setDistance(carLocationTwo.getDistance() - 1);

        carLocationThree.setTimestamp(now);
        carLocationThree.setDistance(carLocationThree.getDistance() + 1);

        carLocationProducer.sendCarLocation(carLocationOne);
        LOG.info("Sent: " + carLocationOne);

        carLocationProducer.sendCarLocation(carLocationTwo);
        LOG.info("Sent: " + carLocationTwo);

        carLocationProducer.sendCarLocation(carLocationThree);
        LOG.info("Sent: " + carLocationThree);
    }

}
