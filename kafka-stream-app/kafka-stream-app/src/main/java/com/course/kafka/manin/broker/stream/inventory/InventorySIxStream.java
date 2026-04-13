package com.course.kafka.manin.broker.stream.inventory;

import java.time.Duration;
import java.time.Instant;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serdes.StringSerde;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.WindowedSerdes;
import org.apache.kafka.streams.kstream.internals.TimeWindow;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.InventoryMessage;
import com.course.kafka.manin.util.InventoryTimestampExtractor;

// @Component
public class InventorySIxStream {

    @Autowired
    void kstreamInventoryFour(StreamsBuilder builder) {
        var stringSerdes = Serdes.String();
        var inventorySerdes = new JsonSerde<>(InventoryMessage.class);
        var inventoryTimestampExtractor = new InventoryTimestampExtractor();
        var longSerdes = Serdes.Long();
        var windowLength = Duration.ofHours(1l);
        var windowSerdes = WindowedSerdes.timeWindowedSerdeFrom(String.class, windowLength.toMillis());
        var hopLength = Duration.ofMinutes(20l);

        builder.stream("t-commodity-inventory",
                Consumed.with(stringSerdes, inventorySerdes, inventoryTimestampExtractor, null))
                .mapValues((k, v) -> v.getType().equalsIgnoreCase("ADD") ? v.getQuantity() : -1 * v.getQuantity())
                .groupByKey()
                .windowedBy(TimeWindows.ofSizeWithNoGrace(windowLength).advanceBy(hopLength))
                .reduce(Long::sum, Materialized.with(stringSerdes, longSerdes))
                .toStream()
                .peek((k, v) -> {
                    var startTime = Instant.ofEpochMilli(k.window().start());
                    var endTime = Instant.ofEpochMilli(k.window().end());

                    System.out.println(
                            "key=" + k.key() + ", startTime=" + startTime + ", endTime=" + endTime + ", value=" + v);
                })
                .to("t-commodity-inventory-six", Produced.with(windowSerdes, longSerdes));
    }

}
