package com.course.kafka.manin.broker.stream.webdesign;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Printed;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.WebColorLayoutVoteMessage;
import com.course.kafka.manin.broker.message.WebColorVoteMessage;
import com.course.kafka.manin.broker.message.WebLayoutVoteMessage;
import com.course.kafka.manin.util.WebColorVoteExtractor;
import com.course.kafka.manin.util.WebLayoutExtractor;

// @Component
public class WebColorVoteDesignStreamThree {
        private WebColorLayoutVoteMessage joined(String color, String layout) {
                var result = new WebColorLayoutVoteMessage();
                result.setColor(color);
                result.setLayout(layout);
                return result;
        }

        @Autowired
        void kstreamWebColorVote(StreamsBuilder builder) {
                var stringSerdes = Serdes.String();
                var webColorSerdes = new JsonSerde<>(WebColorVoteMessage.class);
                var webLayoutSerdes = new JsonSerde<>(WebLayoutVoteMessage.class);
                var designSerdes = new JsonSerde<>(WebColorLayoutVoteMessage.class);

                var colorStream = builder.stream("t-commodity-web-vote-color",
                                Consumed.with(stringSerdes, webColorSerdes, new WebColorVoteExtractor(), null))
                                .mapValues((k, v) -> v.getColor())
                                .toTable();

                var layoutStream = builder.stream("t-commodity-web-vote-layout",
                                Consumed.with(stringSerdes, webLayoutSerdes, new WebLayoutExtractor(), null))
                                .mapValues((k, v) -> v.getLayout())
                                .toTable();

                var joinTable = colorStream.outerJoin(layoutStream, this::joined,
                                Materialized.with(stringSerdes, designSerdes));
                joinTable.toStream().to("t-commodity-web-vote-three-result");
                joinTable.groupBy((k, v) -> KeyValue.pair(v.getColor(), v.getColor()))
                                .count().toStream()
                                .print(Printed.<String, Long>toSysOut().withLabel("Color Count three"));

                joinTable.groupBy((k, v) -> KeyValue.pair(v.getLayout(), v.getLayout()))
                                .count().toStream()
                                .print(Printed.<String, Long>toSysOut().withLabel("Layout Count three"));
        }
}
