package com.course.kafka.manin.broker.stream.promotion;

import java.util.stream.Stream;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Printed;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class StreamPromotionUpperCase {

    // @Bean
    public KStream<String, String> upperCasePromotionStream(StreamsBuilder streamsBuilder) {
        KStream<String, String> input = streamsBuilder.stream("t-commodity-promotion",
                Consumed.with(Serdes.String(), Serdes.String()));
        KStream<String, String> output = input.mapValues(value -> value.toUpperCase());

        output.to("t-commodity-promotion-upper-case");

        input.print(Printed.<String, String>toSysOut().withLabel("Original Stream"));
        output.print(Printed.<String, String>toSysOut().withLabel("UpperCase Stream"));
        return input;
    }
}
