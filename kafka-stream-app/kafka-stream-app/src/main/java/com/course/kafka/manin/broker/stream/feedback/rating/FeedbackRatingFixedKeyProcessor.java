package com.course.kafka.manin.broker.stream.feedback.rating;

import java.util.Optional;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueStore;

import com.course.kafka.manin.broker.message.FeedbackMessage;
import com.course.kafka.manin.broker.message.FeedbackOneRatingMessage;

public class FeedbackRatingFixedKeyProcessor
        implements FixedKeyProcessor<String, FeedbackMessage, FeedbackOneRatingMessage> {

    private FixedKeyProcessorContext<String, FeedbackOneRatingMessage> context;

    private final String storeName;

    private KeyValueStore<String, FeedbackRatingOneStoreValue> ratingStateStore;

    public FeedbackRatingFixedKeyProcessor(String storeName) {
        if (StringUtils.isEmpty(storeName)) {
            throw new IllegalArgumentException("Store name must not be empty");
        }
        this.storeName = storeName;
    }

    @Override
    public void init(FixedKeyProcessorContext<String, FeedbackOneRatingMessage> context) {
        this.context = context;

        this.ratingStateStore = context.getStateStore(storeName);
    }

    @Override
    public void process(FixedKeyRecord<String, FeedbackMessage> record) {
        var originalValue = record.value();

        var storeValue = Optional.ofNullable(ratingStateStore.get(record.value().getLocation()))
                .orElse(new FeedbackRatingOneStoreValue());

        var newSumRating = originalValue.getRating() + storeValue.getSumRating();
        var newCount = storeValue.getCountRating() + 1;

        storeValue.setSumRating(newSumRating);
        storeValue.setCountRating(newCount);

        ratingStateStore.put(record.value().getLocation(), storeValue);

        var branchRating = new FeedbackOneRatingMessage();
        branchRating.setLocation(originalValue.getLocation());

        var averageRating = Math.round((double) newSumRating / newCount * 10.0) / 10.0;
        branchRating.setAverageRating(averageRating);

        context.forward(record.withValue(branchRating));
    }

}
