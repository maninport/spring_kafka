package com.course.kafka.manin.broker.stream.feedback;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collector;
import java.util.stream.Collectors;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.ValueMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.FeedbackMessage;

// @Component
public class FeedbackOneStream {

    private static final Set<String> GOOD_WORDS = Set.of("good", "happy", "helpful");

    @Autowired
    void feedbackOneStream(StreamsBuilder builder) {
        var stringSerdes = Serdes.String();
        var feedbackSerdes = new JsonSerde<>(FeedbackMessage.class);

        var feedbackStream = builder.stream("t-commodity-feedback",
                Consumed.with(stringSerdes, feedbackSerdes))
                .flatMapValues(mapperGoodWord());
        feedbackStream.to("t-commodity-feedback-one-good");

    }

    ValueMapper<FeedbackMessage, Iterable<String>> mapperGoodWord() {
        return feedback -> java.util.Arrays.asList(feedback.getFeedback().toLowerCase()
                .split("\\s+"))
                .stream().filter(GOOD_WORDS::contains).distinct()
                .collect(Collectors.toList());
    }

}
