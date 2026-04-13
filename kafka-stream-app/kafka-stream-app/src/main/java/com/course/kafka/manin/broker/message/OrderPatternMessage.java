package com.course.kafka.manin.broker.message;

import java.time.OffsetDateTime;

import com.fasterxml.jackson.annotation.JsonFormat;

public class OrderPatternMessage {
    private String itemName;

    private String orderLocation;

    private String orderNumber;

    @JsonFormat(pattern = "yyyy-MM-dd'T'HH:mm:ssZ")
    private OffsetDateTime orderDate;

    private long totalItemAmount;

    public OrderPatternMessage() {
    }

    public OrderPatternMessage(String itemName, String orderLocation, String orderNumber, OffsetDateTime orderDate,
            long totalItemAmount) {
        this.itemName = itemName;
        this.orderLocation = orderLocation;
        this.orderNumber = orderNumber;
        this.orderDate = orderDate;
        this.totalItemAmount = totalItemAmount;
    }

    public String getItemName() {
        return itemName;
    }

    public void setItemName(String itemName) {
        this.itemName = itemName;
    }

    public String getOrderLocation() {
        return orderLocation;
    }

    public void setOrderLocation(String orderLocation) {
        this.orderLocation = orderLocation;
    }

    public String getOrderNumber() {
        return orderNumber;
    }

    public void setOrderNumber(String orderNumber) {
        this.orderNumber = orderNumber;
    }

    public OffsetDateTime getOrderDate() {
        return orderDate;
    }

    public void setOrderDate(OffsetDateTime orderDate) {
        this.orderDate = orderDate;
    }

    public long getTotalItemAmount() {
        return totalItemAmount;
    }

    public void setTotalItemAmount(long totalItemAmount) {
        this.totalItemAmount = totalItemAmount;
    }

    @Override
    public String toString() {
        return "OrderPatternMessage{" +
                "itemName='" + itemName + '\'' +
                ", orderLocation='" + orderLocation + '\'' +
                ", orderNumber='" + orderNumber + '\'' +
                ", orderDate=" + orderDate +
                ", totalItemAmount=" + totalItemAmount +
                '}';
    }
}
