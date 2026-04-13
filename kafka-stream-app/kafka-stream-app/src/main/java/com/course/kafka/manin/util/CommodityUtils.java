package com.course.kafka.manin.util;

import java.security.KeyPair;
import java.util.Base64;

import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.KeyValueMapper;
import org.apache.kafka.streams.kstream.Predicate;

import com.course.kafka.manin.broker.message.OrderMessage;
import com.course.kafka.manin.broker.message.OrderPatternMessage;
import com.course.kafka.manin.broker.message.OrderRewardMessage;

public class CommodityUtils {

    public static OrderMessage maskCreditCard(OrderMessage input) {
        String cc = input.getCreditCardNumber();
        String masked = cc;
        if (cc != null && cc.length() >= 12) {
            masked = "****-****-*****" + cc.substring(12);
        }
        return new OrderMessage(
                input.getOrderLocation(),
                input.getOrderNumber(),
                masked,
                input.getOrderDateTime(),
                input.getItemName(),
                input.getPrice(),
                input.getQuantity());
    }

    public static OrderPatternMessage convertToPattern(OrderMessage input) {
        long totalItemAmount = (long) input.getPrice() * input.getQuantity();
        return new OrderPatternMessage(
                input.getItemName(),
                input.getOrderLocation(),
                input.getOrderNumber(),
                input.getOrderDateTime(),
                totalItemAmount);
    }

    public static OrderRewardMessage convertToReward(OrderMessage input) {
        return new OrderRewardMessage(
                input.getOrderLocation(),
                input.getOrderNumber(),
                input.getOrderDateTime(),
                input.getItemName(),
                input.getPrice(),
                input.getQuantity());
    }

    public static Predicate<String, OrderMessage> isHighValueOrder() {
        return (key, value) -> value.getQuantity() > 200;
    }

    public static Predicate<String, OrderPatternMessage> isPlastic() {
        return (key, value) -> value.getItemName().toLowerCase().startsWith("plastic");
    }

    public static Predicate<String, OrderMessage> isCheap() {
        return (key, value) -> value.getPrice() < 100;
    }

    public static KeyValueMapper<String, OrderMessage, String> generateKey() {
        return (key, value) -> Base64.getEncoder().encodeToString(
                (value.getOrderNumber()).getBytes());
    }

    public static KeyValueMapper<String, OrderMessage, KeyValue<String, OrderRewardMessage>> mapToRewardChangeKey() {
        return (key, value) -> KeyValue.pair(value.getOrderLocation(), convertToReward(value));
    }

}
