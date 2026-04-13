package com.course.kafka.manin.api.request;

import java.util.List;

public class OrderRequest {

    private String orderLocation;
    private String creditCardNumber;
    private List<OrderItemRequest> items;

    public OrderRequest() {
    }

    public OrderRequest(String orderLocation, String creditCardNumber, List<OrderItemRequest> orderItems) {
        this.orderLocation = orderLocation;
        this.creditCardNumber = creditCardNumber;
        this.items = orderItems;
    }

    public String getOrderLocation() {
        return orderLocation;
    }

    public void setOrderLocation(String orderLocation) {
        this.orderLocation = orderLocation;
    }

    public String getCreditCardNumber() {
        return creditCardNumber;
    }

    public void setCreditCardNumber(String creditCardNumber) {
        this.creditCardNumber = creditCardNumber;
    }

    @Override
    public String toString() {
        return "OrderRequest{" +
                "orderLocation='" + orderLocation + '\'' +
                ", creditCardNumber='" + creditCardNumber + '\'' +
                ", orderItems=" + items +
                '}';
    }

    public List<OrderItemRequest> getItems() {
        return items;
    }

    public void setItems(List<OrderItemRequest> items) {
        this.items = items;
    }

}
