package com.course.kafka.manin.broker.message;

public class WebColorLayoutVoteMessage {
    private String color;
    private String layout;

    public String getColor() {
        return color;
    }

    public void setColor(String color) {
        this.color = color;
    }

    public String getLayout() {
        return layout;
    }

    public void setLayout(String layout) {
        this.layout = layout;
    }

    @Override
    public String toString() {
        return "WebColorLayoutVoteMessage [color=" + color + ", layout=" + layout + "]";
    }

}
