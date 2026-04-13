package com.course.kafka.manin.broker.stream.commodity;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Printed;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.function.ServerResponse.StreamBuilder;

import com.course.kafka.manin.broker.message.OrderMessage;
import com.course.kafka.manin.broker.message.OrderPatternMessage;
import com.course.kafka.manin.broker.message.OrderRewardMessage;
import com.course.kafka.manin.util.CommodityUtils;

// @Component
public class CommoditySinkStreamThree {

        @Autowired
        void commodityOrderStream(StreamsBuilder builder) {
                var jsonSerde = new JsonSerde<>(OrderMessage.class);
                var patternSerde = new JsonSerde<>(OrderPatternMessage.class);
                var rewardSerde = new JsonSerde<>(OrderRewardMessage.class);
                KStream<String, OrderMessage> input = builder.stream("t-commodity-order",
                                Consumed.with(Serdes.String(), jsonSerde));

                KStream<String, OrderMessage> maskedStream = input.mapValues(CommodityUtils::maskCreditCard);
                maskedStream
                                .mapValues(CommodityUtils::convertToPattern)
                                .split()
                                .branch(CommodityUtils.isPlastic(),
                                                Branched.<String, OrderPatternMessage>withConsumer(
                                                                stream -> stream.to("t-commodity-pattern-three-plastic",
                                                                                Produced.with(Serdes.String(),
                                                                                                patternSerde))))
                                .defaultBranch(Branched.<String, OrderPatternMessage>withConsumer(
                                                stream -> stream.to("t-commodity-pattern-three-nonplastic",
                                                                Produced.with(Serdes.String(), patternSerde))));

                maskedStream.filter(CommodityUtils.isHighValueOrder())
                                .filterNot(CommodityUtils.isCheap())
                                .map(CommodityUtils.mapToRewardChangeKey())
                                .to("t-commodity-reward-three", Produced.with(Serdes.String(), rewardSerde));

                maskedStream
                                .selectKey(CommodityUtils.generateKey())
                                .to("t-commodity-storage-three", Produced.with(Serdes.String(), jsonSerde));
        }

}
