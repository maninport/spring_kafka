package com.course.kafka.manin.broker.stream.customer.purchase;

import java.util.List;

import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

// @Component
public class CustomerPurchaseTwoStream {

    @Autowired
    void processCustomerPurchaseStream(StreamsBuilder builder) {
        // This method will be used to process customer purchase streams.
        // Implementation details will be added later.
        var stringSerde = org.apache.kafka.common.serialization.Serdes.String();
        var topics = List.of("t-commodity-customer-purchase-mobile", "t-commodity-customer-purchase-web");
        builder.stream(topics, Consumed.with(stringSerde, stringSerde))
                .to("t-commodity-customer-purchase-all");

    }

}
