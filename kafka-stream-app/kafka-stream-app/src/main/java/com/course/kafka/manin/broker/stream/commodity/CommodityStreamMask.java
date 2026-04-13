package com.course.kafka.manin.broker.stream.commodity;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Printed;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.OrderMessage;
import com.course.kafka.manin.util.CommodityUtils;

// @Component
public class CommodityStreamMask {

    @Autowired
    void maskCreditCardStream(StreamsBuilder streamsBuilder) {
        var jsonSerde = new JsonSerde<>(OrderMessage.class);
        KStream<String, OrderMessage> input = streamsBuilder.stream("t-commodity-order",
                Consumed.with(Serdes.String(), jsonSerde));
        KStream<String, OrderMessage> output = input.mapValues(CommodityUtils::maskCreditCard);

        output.to("t-commodity-order-masked", Produced.with(Serdes.String(), jsonSerde));

        input.print(Printed.<String, OrderMessage>toSysOut().withLabel("Original Stream"));
        output.print(Printed.<String, OrderMessage>toSysOut().withLabel("Masked Credit Card Stream"));
    }

}
