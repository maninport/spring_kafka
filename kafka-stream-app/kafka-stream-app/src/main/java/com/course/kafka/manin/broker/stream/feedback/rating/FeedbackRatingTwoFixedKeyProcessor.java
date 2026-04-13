package com.course.kafka.manin.broker.stream.feedback.rating;

import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;

import com.course.kafka.manin.broker.message.FeedbackMessage;
import com.course.kafka.manin.broker.message.FeedbackTwoRatingMessage;

public class FeedbackRatingTwoFixedKeyProcessor
        implements FixedKeyProcessor<String, FeedbackMessage, FeedbackTwoRatingMessage> {
    private FixedKeyProcessorContext<String, FeedbackTwoRatingMessage> processorContext;

    private final String stateStoreName;

    private KeyValueStore<String, FeedbackRatingTwoStoreValue> stateStore;

    public FeedbackRatingTwoFixedKeyProcessor(String stateStoreName) {
        if (StringUtils.isBlank(stateStoreName)) {
            throw new IllegalArgumentException("State store name must not be blank");
        }
        this.stateStoreName = stateStoreName;
    }

    @Override
    public void init(FixedKeyProcessorContext<String, FeedbackTwoRatingMessage> context) {
        this.processorContext = context;
        this.stateStore = context.getStateStore(stateStoreName);
    }

    @Override
    public void process(FixedKeyRecord<String, FeedbackMessage> record) {
        var originalValue = record.value();
        var storeValue = Optional.ofNullable(stateStore.get(originalValue.getLocation()))
                .orElse(new FeedbackRatingTwoStoreValue());
        var ratingMap = Optional.ofNullable(storeValue.getRatingMap()).orElse(new TreeMap<Integer, Long>());
        var newCurrentCounting = Optional.ofNullable(ratingMap.get(originalValue.getRating()))
                .orElse(Long.valueOf(0L));
        var newRatingCount = newCurrentCounting.longValue() + 1;

        ratingMap.put(originalValue.getRating(), newRatingCount);

        stateStore.put(originalValue.getLocation(), storeValue);

        var branchRatingMessage = new FeedbackTwoRatingMessage();
        branchRatingMessage.setLocation(originalValue.getLocation());
        branchRatingMessage.setRatingMap(ratingMap);
        branchRatingMessage.setAverageRating(calculateAverageRating(ratingMap));
        processorContext.forward(record.withValue(branchRatingMessage));
    }

    private double calculateAverageRating(Map<Integer, Long> ratingMap) {
        var totalRating = ratingMap.entrySet().stream()
                .mapToDouble(entry -> entry.getKey() * entry.getValue())
                .sum();
        var totalFeedback = ratingMap.values().stream()
                .mapToLong(Long::longValue)
                .sum();
        return totalFeedback == 0 ? 0 : Math.round(totalRating / totalFeedback * 10.0) / 10.0;
    }
}
