package com.course.kafka.manin.broker.message;

public class FeedbackOneRatingMessage {

    private String location;
    private double averageRating;

    public FeedbackOneRatingMessage() {
    }

    public FeedbackOneRatingMessage(String location, double averageRating) {
        this.location = location;
        this.averageRating = averageRating;
    }

    public String getLocation() {
        return location;
    }

    public void setLocation(String location) {
        this.location = location;
    }

    public double getAverageRating() {
        return averageRating;
    }

    public void setAverageRating(double averageRating) {
        this.averageRating = averageRating;
    }

    @Override
    public String toString() {
        return "FeedbackOneRatingMessage{" +
                "location='" + location + '\'' +
                ", averageRating=" + averageRating +
                '}';
    }

}
