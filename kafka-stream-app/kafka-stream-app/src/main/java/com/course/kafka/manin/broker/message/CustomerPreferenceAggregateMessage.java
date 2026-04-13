package com.course.kafka.manin.broker.message;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;

public class CustomerPreferenceAggregateMessage {
    private Map<String, String> shoppingCart;
    private Map<String, String> wishlist;

    public CustomerPreferenceAggregateMessage() {
        this.shoppingCart = new HashMap<>();
        this.wishlist = new HashMap<>();
    }

    public CustomerPreferenceAggregateMessage(Map<String, String> shoppingCart, Map<String, String> wishlist) {
        this.shoppingCart = shoppingCart;
        this.wishlist = wishlist;
    }

    public void putShoppingCartItems(String itemName, OffsetDateTime timestamp) {
        this.shoppingCart.put(itemName, DateTimeFormatter.ISO_DATE_TIME.format(timestamp));
    }

    public void putWishlistItems(String itemName, OffsetDateTime timestamp) {
        this.wishlist.put(itemName, DateTimeFormatter.ISO_DATE_TIME.format(timestamp));
    }

    public Map<String, String> getShoppingCart() {
        return shoppingCart;
    }

    public void setShoppingCart(Map<String, String> shoppingCart) {
        this.shoppingCart = shoppingCart;
    }

    public Map<String, String> getWishlist() {
        return wishlist;
    }

    public void setWishlist(Map<String, String> wishlist) {
        this.wishlist = wishlist;
    }

    @Override
    public String toString() {
        return "CustomerPerferenceAggregateMessage{" +
                "shoppingCart=" + shoppingCart +
                ", wishlist=" + wishlist +
                '}';
    }
}
