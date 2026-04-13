package com.course.kafka.manin.service;

import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import org.springframework.stereotype.Service;

import com.course.kafka.manin.entity.Commodity;

@Service
public class CommodityService {

    private static final Map<String, Commodity> BASE_COMMODITIES = new HashMap<>();

    private static final String COPPER = "copper";
    private static final String GOLD = "gold";
    private static final double MIN_ADJUSTMENT = 0.95;
    private static final double MAX_ADJUSTMENT = 1.05;

    static {
        var timestamp = System.currentTimeMillis();
        BASE_COMMODITIES.put(COPPER, new Commodity(COPPER, 10_000, "tonne", timestamp));
        BASE_COMMODITIES.put(GOLD, new Commodity(GOLD, 2500, "ounce", timestamp));
    }

    public Commodity generateDummyCommodity(String name) {
        Commodity base = BASE_COMMODITIES.get(name);
        if (base == null) {
            throw new IllegalArgumentException("Commodity name not found: " + name);
        }
        double adjustment = MIN_ADJUSTMENT
                + (MAX_ADJUSTMENT - MIN_ADJUSTMENT) * ThreadLocalRandom.current().nextDouble();
        double adjustedPrice = base.getPrice() * adjustment;
        long timestamp = System.currentTimeMillis();
        return new Commodity(base.getName(), adjustedPrice, base.getMeasurement(), timestamp);
    }

    public List<Commodity> generateDummyCommodity() {
        return BASE_COMMODITIES.keySet().stream()
                .map(this::generateDummyCommodity)
                .collect(Collectors.toList());
    }
}