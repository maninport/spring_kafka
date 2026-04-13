package com.course.kafka.manin.command.action;

import java.time.OffsetDateTime;
import java.util.Random;

import org.apache.commons.lang3.RandomStringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.api.request.OrderRequest;
import com.course.kafka.manin.broker.message.OrderMessage;
import com.course.kafka.manin.broker.producer.OrderProducer;
import com.course.kafka.manin.entity.Order;
import com.course.kafka.manin.entity.OrderItem;
import com.course.kafka.manin.repository.OrderItemRepository;
import com.course.kafka.manin.repository.OrderRepository;

@Component
public class OrderAction {

    @Autowired
    private OrderProducer orderProducer;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OrderItemRepository orderItemRepository;

    public Order convertToOrder(OrderRequest orderRequest) {

        var order = new Order();
        order.setCreditCardNumber(orderRequest.getCreditCardNumber());
        order.setOrderLocation(orderRequest.getOrderLocation());
        order.setOrderDateTime(OffsetDateTime.now());
        order.setOrderNumber(RandomStringUtils.randomAlphanumeric(10).toUpperCase());

        var orderItems = orderRequest.getItems().stream().map(itemRequest -> {
            OrderItem item = new OrderItem();
            item.setItemName(itemRequest.getItemName());
            item.setPrice(itemRequest.getPrice());
            item.setQuantity(itemRequest.getQuantity());
            item.setOrder(order);
            return item;
        }).toList();

        order.setOrderItems(orderItems);
        return order;
    }

    public void saveToDatabase(Order orderEntity) {
        orderRepository.save(orderEntity);
        orderEntity.getOrderItems().forEach(orderItemRepository::save);
    }

    public OrderMessage convertToOrderMessage(OrderItem item) {
        var orderMessage = new OrderMessage();
        orderMessage.setPrice(item.getPrice());
        orderMessage.setQuantity(item.getQuantity());
        orderMessage.setItemName(item.getItemName());
        orderMessage.setOrderLocation(item.getOrder().getOrderLocation());
        orderMessage.setOrderNumber(item.getOrder().getOrderNumber());
        orderMessage.setCreditCardNumber(item.getOrder().getCreditCardNumber());
        orderMessage.setOrderDateTime(item.getOrder().getOrderDateTime());
        return orderMessage;
    }

    public void sendToKafka(OrderMessage orderMessage) {
        orderProducer.sendOrderMessage(orderMessage);
    }

}
