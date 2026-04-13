package com.course.kafka.manin.broker.stream.commodity;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Printed;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.function.ServerResponse.StreamBuilder;

import com.course.kafka.manin.broker.message.OrderMessage;
import com.course.kafka.manin.broker.message.OrderPatternMessage;
import com.course.kafka.manin.broker.message.OrderRewardMessage;
import com.course.kafka.manin.util.CommodityUtils;

// @Component
public class CommoditySinkStreamFour {

        private static final Logger logger = org.slf4j.LoggerFactory.getLogger(CommoditySinkStreamFour.class);

        void reportFraud(OrderMessage order) {
                logger.warn("Fraud detected for order: {}", order);
        }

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
                                                                stream -> stream.to("t-commodity-pattern-four-plastic",
                                                                                Produced.with(Serdes.String(),
                                                                                                patternSerde))))
                                .defaultBranch(Branched.<String, OrderPatternMessage>withConsumer(
                                                stream -> stream.to("t-commodity-pattern-four-nonplastic",
                                                                Produced.with(Serdes.String(), patternSerde))));

                maskedStream.filter(CommodityUtils.isHighValueOrder())
                                .filterNot(CommodityUtils.isCheap())
                                .map(CommodityUtils.mapToRewardChangeKey())
                                .to("t-commodity-reward-four", Produced.with(Serdes.String(), rewardSerde));

                maskedStream
                                .selectKey(CommodityUtils.generateKey())
                                .to("t-commodity-storage-four", Produced.with(Serdes.String(), jsonSerde));

                maskedStream.filter((k, v) -> v.getOrderLocation().toLowerCase().startsWith("c"))
                                .foreach((key, value) -> reportFraud(value));
        }

}
