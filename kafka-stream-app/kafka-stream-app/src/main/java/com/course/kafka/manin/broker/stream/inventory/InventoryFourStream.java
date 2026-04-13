package com.course.kafka.manin.broker.stream.inventory;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.InventoryMessage;
import com.course.kafka.manin.util.InventoryTimestampExtractor;

// @Component
public class InventoryFourStream {

    @Autowired
    void kstreamInventoryFour(StreamsBuilder builder) {
        var stringSerdes = Serdes.String();
        var inventorySerdes = new JsonSerde<>(InventoryMessage.class);
        var inventoryTimestampExtractor = new InventoryTimestampExtractor();

        builder.stream("t-commodity-inventory",
                Consumed.with(stringSerdes, inventorySerdes, inventoryTimestampExtractor, null))
                .to("t-commodity-inventory-four",
                        Produced.with(stringSerdes, inventorySerdes));
    }

}
