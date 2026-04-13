package com.course.kafka.manin.broker.stream.promotion;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Printed;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.PromotionMessage;
import com.course.kafka.manin.broker.serde.PromotionMessageSerde;

// @Component
public class StreamPromotionCustomJsonSerdeUpperCase {

    @Autowired
    void upperCasePromotionStream(StreamsBuilder streamsBuilder) {
        var jsonSerde = new PromotionMessageSerde();
        KStream<String, PromotionMessage> input = streamsBuilder.stream("t-commodity-promotion",
                Consumed.with(Serdes.String(), jsonSerde));
        KStream<String, PromotionMessage> output = input.mapValues(this::upperCase);

        output.to("t-commodity-promotion-uppercase", Produced.with(Serdes.String(), jsonSerde));

        input.print(Printed.<String, PromotionMessage>toSysOut().withLabel("JSON Custom SerDE Original Stream"));
        output.print(Printed.<String, PromotionMessage>toSysOut().withLabel("JSON Custom SerDE UpperCase Stream"));
        // return input;
    }

    PromotionMessage upperCase(PromotionMessage message) {
        // Assuming the message is a JSON string, you can implement the logic to convert
        // it to uppercase
        message.setPromotionCode(message.getPromotionCode().toUpperCase());
        return message;
    }

}
