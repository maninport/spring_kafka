package com.course.kafka.manin.broker.stream.feedback.rating;

import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.FeedbackMessage;
import com.course.kafka.manin.broker.message.FeedbackOneRatingMessage;

// @Component
public class FeedbackRatingOneStream {

    @Autowired
    void kstreamFeedbackRatingOne(StreamsBuilder builder) {
        var stringSerdes = org.apache.kafka.common.serialization.Serdes.String();
        var feedbackSerdes = new JsonSerde<>(FeedbackMessage.class);
        var feedbackRatingOneSerdes = new JsonSerde<>(FeedbackOneRatingMessage.class);
        var feedbackRatingStoreSerdes = new JsonSerde<>(FeedbackRatingOneStoreValue.class);
        var stateStoreName = "feedbackRatingOneStateStore";

        var storeSupplier = Stores.inMemoryKeyValueStore(stateStoreName);
        var storeBuilder = Stores.keyValueStoreBuilder(storeSupplier, stringSerdes, feedbackRatingStoreSerdes);
        builder.addStateStore(storeBuilder);

        builder.stream("t-commodity-feedback", Consumed.with(stringSerdes, feedbackSerdes))
                .processValues(() -> new FeedbackRatingFixedKeyProcessor(stateStoreName), stateStoreName)
                .to("t-commodity-feedback-rating-one",
                        Produced.with(stringSerdes, feedbackRatingOneSerdes));
    }

}
