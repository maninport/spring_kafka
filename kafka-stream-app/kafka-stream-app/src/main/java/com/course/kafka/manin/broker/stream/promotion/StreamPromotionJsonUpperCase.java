package com.course.kafka.manin.broker.stream.promotion;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Printed;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.PromotionMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

// @Component
public class StreamPromotionJsonUpperCase {

    @Autowired
    private ObjectMapper objectMapper;

    private static final Logger LOG = LoggerFactory.getLogger(StreamPromotionJsonUpperCase.class);

    // @Autowired
    void upperCasePromotionStream(StreamsBuilder streamsBuilder) {
        KStream<String, String> input = streamsBuilder.stream("t-commodity-promotion",
                Consumed.with(Serdes.String(), Serdes.String()));
        KStream<String, String> output = input.mapValues(this::upperCase);

        output.to("t-commodity-promotion-uppercase");

        input.print(Printed.<String, String>toSysOut().withLabel("JSON Original Stream"));
        output.print(Printed.<String, String>toSysOut().withLabel("JSON UpperCase Stream"));
    }

    String upperCase(String message) {
        try {
            PromotionMessage promotionMessage = objectMapper.readValue(message, PromotionMessage.class);
            promotionMessage.setPromotionCode(promotionMessage.getPromotionCode().toUpperCase());
            return objectMapper.writeValueAsString(promotionMessage);
        } catch (JsonProcessingException e) {
            LOG.error("Error processing promotion message", e);
            return ""; // Fallback to original value in case of error
        }
    }
}
