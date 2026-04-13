package com.course.kafka.manin.broker.stream.inventory;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.InventoryMessage;

// @Component
public class InventoryTwoStream {

        @Autowired
        void kstreamInventory(StreamsBuilder builder) {
                var stringSerdes = Serdes.String();
                var longSerdes = Serdes.Long();
                var inventorySerdes = new JsonSerde<>(InventoryMessage.class);

                builder.stream("t-commodity-inventory", Consumed.with(stringSerdes, inventorySerdes))
                                .mapValues((key, inventory) -> inventory.getType().equalsIgnoreCase("ADD")
                                                ? inventory.getQuantity()
                                                : -1 * inventory.getQuantity())
                                .groupByKey()
                                .aggregate(() -> 0L, (aggKey, newValue, aggValue) -> aggValue + newValue,
                                                Materialized.with(stringSerdes, longSerdes))
                                .toStream()
                                .to("t-commodity-inventory-total-two", Produced.with(stringSerdes, longSerdes));
        }

}
