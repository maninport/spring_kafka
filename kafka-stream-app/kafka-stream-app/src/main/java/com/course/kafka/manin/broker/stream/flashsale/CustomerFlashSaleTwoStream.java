package com.course.kafka.manin.broker.stream.flashsale;

import java.time.OffsetDateTime;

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
public class CustomerFlashSaleTwoStream {

    @SuppressWarnings("deprecation")
    @Autowired
    void flashSaleTwoStream(StreamsBuilder builder) {
        var stringSerdes = Serdes.String();
        var flashSaleSerde = new JsonSerde<>(FlashSaleVoteMessage.class);
        var startDate = OffsetDateTime.now().plusMinutes(2);
        var endDate = startDate.plusMinutes(5);

        builder.stream("t-commodity-flashsale-vote",
                Consumed.with(stringSerdes, flashSaleSerde))
                .transformValues(() -> new FlashSaleVoteTwoTransformer(startDate, endDate))
                .filter((key, transformedValue) -> transformedValue != null)
                .map((key, value) -> KeyValue.pair(value.getCustomerId(), value.getItemName()))
                .to("t-commodity-flashsale-vote-user-item");

        builder.table("t-commodity-flashsale-vote-user-item",
                Consumed.with(stringSerdes, stringSerdes))
                .groupBy((key, value) -> KeyValue.pair(value, value)).count()
                .toStream()
                .to("t-commodity-flashsale-vote-two-result");
    }

}
