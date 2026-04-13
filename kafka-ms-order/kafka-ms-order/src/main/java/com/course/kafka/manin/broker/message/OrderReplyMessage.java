package com.course.kafka.manin.broker.message;

public class OrderReplyMessage {
    private String replyMessage;

    public OrderReplyMessage() {
    }

    public OrderReplyMessage(String replyMessage) {
        this.replyMessage = replyMessage;
    }

    public String getReplyMessage() {
        return replyMessage;
    }

    public void setReplyMessage(String replyMessage) {
        this.replyMessage = replyMessage;
    }

    // toString method for logging purposes
    @Override
    public String toString() {
        return "OrderReplyMessage{" +
                "replyMessage='" + replyMessage + '\'' +
                '}';
    }
}
