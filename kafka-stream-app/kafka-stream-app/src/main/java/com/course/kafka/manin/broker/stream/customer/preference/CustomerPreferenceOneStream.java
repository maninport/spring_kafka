package com.course.kafka.manin.broker.stream.customer.preference;

import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.CustomerPreferenceAggregateMessage;
import com.course.kafka.manin.broker.message.CustomerPreferenceShoppingCartMessage;
import com.course.kafka.manin.broker.message.CustomerPreferenceWishlistMessage;

// @Component
public class CustomerPreferenceOneStream {

        private static final CustomerPreferenceShoppingCartAggregator SHOPPING_CART_AGGREGATOR = new CustomerPreferenceShoppingCartAggregator();
        private static final CustomerPreferenceWishlistAggregator WISHLIST_AGGREGATOR = new CustomerPreferenceWishlistAggregator();

        @Autowired
        void processCustomerPreferences(StreamsBuilder builder) {
                // Logic to process customer preferences
                // This could involve reading from a Kafka topic, processing the data,
                // and possibly writing results to another topic or database.
                var stringSerde = org.apache.kafka.common.serialization.Serdes.String();
                var shoppingCartSerde = new JsonSerde<>(CustomerPreferenceShoppingCartMessage.class);
                var wishlistSerde = new JsonSerde<>(CustomerPreferenceWishlistMessage.class);
                var aggregateSerde = new JsonSerde<>(CustomerPreferenceAggregateMessage.class);

                var groupedShoppingCart = builder.stream("t-commodity-customer-preference-shopping-cart",
                                Consumed.with(stringSerde, shoppingCartSerde))
                                .groupByKey();

                var groupedWishlist = builder.stream("t-commodity-customer-preference-wishlist",
                                Consumed.with(stringSerde, wishlistSerde))
                                .groupByKey();

                var customerPreferenceStream = groupedShoppingCart
                                .cogroup(SHOPPING_CART_AGGREGATOR)
                                .cogroup(groupedWishlist, WISHLIST_AGGREGATOR)
                                .aggregate(() -> new CustomerPreferenceAggregateMessage(),
                                                Materialized.with(stringSerde, aggregateSerde))
                                .toStream();
                customerPreferenceStream.to("t-commodity-customer-preference-all",
                                Produced.with(stringSerde, aggregateSerde));
        }

}
