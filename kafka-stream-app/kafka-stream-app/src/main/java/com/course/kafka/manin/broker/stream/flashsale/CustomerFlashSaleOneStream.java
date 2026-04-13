package com.course.kafka.manin.broker.stream.flashsale;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.FlashSaleVoteMessage;

// @Component
public class CustomerFlashSaleOneStream {

    @Autowired
    void flashSaleOneStream(StreamsBuilder builder) {
        var stringSerdes = Serdes.String();
        var flashSaleSerde = new JsonSerde<>(FlashSaleVoteMessage.class);

        builder.stream("t-commodity-flashsale-vote",
                Consumed.with(stringSerdes, flashSaleSerde))
                .map((key, value) -> KeyValue.pair(value.getCustomerId(), value.getItemName()))
                .to("t-commodity-flashsale-vote-user-item");

        builder.table("t-commodity-flashsale-vote-user-item",
                Consumed.with(stringSerdes, stringSerdes))
                .groupBy((key, value) -> KeyValue.pair(value, value)).count()
                .toStream()
                .to("t-commodity-flashsale-vote-one-result");
    }

}
