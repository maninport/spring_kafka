package com.course.kafka.manin.broker.stream.orderpayment;

import java.time.Duration;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.JoinWindows;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.StreamJoined;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.OnlineOrderMessage;
import com.course.kafka.manin.broker.message.OnlineOrderPaymentMessage;
import com.course.kafka.manin.broker.message.OnlinePaymentMessage;
import com.course.kafka.manin.util.OnlineOrderTimeExtractor;
import com.course.kafka.manin.util.OnlinePaymentTimeExtractor;

// @Component
public class OrderPaymentThreeStream {

        private OnlineOrderPaymentMessage joined(OnlineOrderMessage order, OnlinePaymentMessage payment) {
                var result = new OnlineOrderPaymentMessage();
                if (order != null) {
                        result.setOnlineOrderNumber(order.getOnlineOrderNumber());
                        result.setOrderDateTime(order.getOrderDateTime());
                        result.setUsername(order.getUsername());
                        result.setTotalAmount(order.getTotalAmount());
                }

                if (payment != null) {
                        result.setPaymentDateTime(payment.getPaymentDateTime());
                        result.setPaymentMethod(payment.getPaymentMethod());
                        result.setPaymentNumber(payment.getPaymentNumber());
                }
                return result;
        }

        @Autowired
        void kstreamOrderPayment(StreamsBuilder builder) {
                var stringSerdes = Serdes.String();
                var orderSerdes = new JsonSerde<>(OnlineOrderMessage.class);
                var paymentSerdes = new JsonSerde<>(OnlinePaymentMessage.class);
                var orderPaymentSerdes = new JsonSerde<>(OnlineOrderPaymentMessage.class);

                var orderStream = builder.stream("t-commodity-online-order",
                                Consumed.with(stringSerdes, orderSerdes, new OnlineOrderTimeExtractor(), null));

                var paymentStream = builder.stream("t-commodity-online-payment",
                                Consumed.with(stringSerdes, paymentSerdes, new OnlinePaymentTimeExtractor(), null));

                orderStream.outerJoin(paymentStream, this::joined,
                                JoinWindows.ofTimeDifferenceWithNoGrace(Duration.ofHours(1l)),
                                StreamJoined.with(stringSerdes, orderSerdes, paymentSerdes))
                                .to("t-commodity-join-order-payment-three",
                                                Produced.with(stringSerdes, orderPaymentSerdes));
        }

}
