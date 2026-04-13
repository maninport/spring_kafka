package com.course.kafka.manin.broker.stream.customer.purchase;

import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

// @Component
public class CustomerPurchaseOneStream {

    @Autowired
    void processCustomerPurchaseStream(StreamsBuilder builder) {
        // This method will be used to process customer purchase streams.
        // Implementation details will be added later.
        var stringSerde = org.apache.kafka.common.serialization.Serdes.String();
        var mobileStream = builder.stream("t-commodity-customer-purchase-mobile",
                Consumed.with(stringSerde, stringSerde));
        var webStream = builder.stream("t-commodity-customer-purchase-web", Consumed.with(stringSerde, stringSerde));

        mobileStream.merge(webStream)
                .to("t-commodity-customer-purchase-all");
    }

}
