package com.course.kafka.manin.broker.stream.customer.preference;

import org.apache.kafka.streams.kstream.Aggregator;

import com.course.kafka.manin.broker.message.CustomerPreferenceAggregateMessage;
import com.course.kafka.manin.broker.message.CustomerPreferenceWishlistMessage;

public class CustomerPreferenceWishlistAggregator
        implements Aggregator<String, CustomerPreferenceWishlistMessage, CustomerPreferenceAggregateMessage> {

    @Override
    public CustomerPreferenceAggregateMessage apply(String key, CustomerPreferenceWishlistMessage value,
            CustomerPreferenceAggregateMessage aggregate) {
        aggregate.putWishlistItems(value.getItemName(), value.getWishlistDatetime());
        return aggregate;
    }

}
