package com.course.kafka.manin.broker.stream.feedback;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collector;
import java.util.stream.Collectors;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.ValueMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.FeedbackMessage;

// @Component
public class FeedbackTwoStream {

    private static final Set<String> GOOD_WORDS = Set.of("good", "happy", "helpful");

    @Autowired
    void feedbackOneStream(StreamsBuilder builder) {
        var stringSerdes = Serdes.String();
        var feedbackSerdes = new JsonSerde<>(FeedbackMessage.class);

        var feedbackStream = builder.stream("t-commodity-feedback",
                Consumed.with(stringSerdes, feedbackSerdes))
                .flatMap((k, v) -> Arrays.asList(v.getFeedback()
                        .replaceAll("[^a-zA-Z ]", "")
                        .toLowerCase().split("\\s+"))
                        .stream().filter(word -> GOOD_WORDS.contains(word))
                        .distinct()
                        .map(word -> KeyValue.pair(v.getLocation(), word))
                        .collect(Collectors.toList()));
        feedbackStream.to("t-commodity-feedback-two-good");

    }

}
