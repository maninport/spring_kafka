package com.course.kafka.manin.broker.stream.customer.preference;

import org.apache.kafka.streams.kstream.Aggregator;

import com.course.kafka.manin.broker.message.CustomerPreferenceAggregateMessage;
import com.course.kafka.manin.broker.message.CustomerPreferenceShoppingCartMessage;

public class CustomerPreferenceShoppingCartAggregator
        implements Aggregator<String, CustomerPreferenceShoppingCartMessage, CustomerPreferenceAggregateMessage> {

    @Override
    public CustomerPreferenceAggregateMessage apply(String key, CustomerPreferenceShoppingCartMessage value,
            CustomerPreferenceAggregateMessage aggregate) {
        aggregate.putShoppingCartItems(value.getItemName(), value.getCartDatetime());
        return aggregate;
    }

}
