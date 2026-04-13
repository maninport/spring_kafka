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
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KeyValueMapper;
import org.apache.kafka.streams.kstream.Predicate;
import org.apache.kafka.streams.kstream.Repartitioned;
import org.apache.kafka.streams.kstream.ValueMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.FeedbackMessage;

// @Component
public class FeedbackSixStream {

    private static final Set<String> GOOD_WORDS = Set.of("good", "happy", "helpful");
    private static final Set<String> BAD_WORDS = Set.of("angry", "sad", "bad");

    @Autowired
    void feedbackOneStream(StreamsBuilder builder) {
        var stringSerdes = Serdes.String();
        var feedbackSerdes = new JsonSerde<>(FeedbackMessage.class);

        var feedbackStream = builder.stream("t-commodity-feedback",
                Consumed.with(stringSerdes, feedbackSerdes));

        feedbackStream.flatMap(splitWords())
                .split()
                .branch(isGoodWord(), Branched.withConsumer(ks -> {
                    ks.repartition(Repartitioned.as("t-commodity-feedback-six-good"))
                            .groupByKey().count().toStream().to("t-commodity-feedback-six-good-count");
                    ks.groupBy((key, value) -> value)
                            .count().toStream().to("t-commodity-feedback-six-good-count-word");
                }))
                .branch(isBadWord(), Branched.withConsumer(ks -> {
                    ks.repartition(Repartitioned.as("t-commodity-feedback-six-bad"))
                            .groupByKey().count().toStream().to("t-commodity-feedback-six-bad-count");
                    ks.groupBy((key, value) -> value)
                            .count().toStream().to("t-commodity-feedback-six-bad-count-word");
                }));

    }

    Predicate<? super String, ? super String> isGoodWord() {
        return (key, value) -> GOOD_WORDS.contains(value);
    }

    Predicate<? super String, ? super String> isBadWord() {
        return (key, value) -> BAD_WORDS.contains(value);
    }

    KeyValueMapper<String, FeedbackMessage, Iterable<KeyValue<String, String>>> splitWords() {
        return (key, value) -> Arrays.asList(value.getFeedback()
                .replaceAll("[^a-zA-Z]", " ")
                .toLowerCase().split("\\s+"))
                .stream()
                .distinct()
                .map(word -> KeyValue.pair(value.getLocation(), word))
                .collect(Collectors.toList());
    }

}
