package com.course.kafka.manin.service;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Image;

@Service
public class ImageService {

    private static final AtomicInteger COUNTER_IMAGE = new AtomicInteger();

    public Image generateImage(String type) {
        String id = "image-" + COUNTER_IMAGE.incrementAndGet();
        var size = ThreadLocalRandom.current().nextLong(100, 5000); // Random size between 100 and 5000 bytes
        return new Image(id, size, type);
    }

}
