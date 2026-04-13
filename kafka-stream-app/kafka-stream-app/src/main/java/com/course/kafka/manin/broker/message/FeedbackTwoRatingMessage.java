package com.course.kafka.manin.broker.message;

import java.util.Map;

public class FeedbackTwoRatingMessage {
    private String location;
    private double averageRating;
    private Map<Integer, Long> ratingMap;

    public FeedbackTwoRatingMessage() {
    }

    public FeedbackTwoRatingMessage(String location, double averageRating, Map<Integer, Long> ratingMap) {
        this.location = location;
        this.averageRating = averageRating;
        this.ratingMap = ratingMap;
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

    public Map<Integer, Long> getRatingMap() {
        return ratingMap;
    }

    public void setRatingMap(Map<Integer, Long> ratingMap) {
        this.ratingMap = ratingMap;
    }

    @Override
    public String toString() {
        return "FeedbackTwoRatingMessage{" +
                "location='" + location + '\'' +
                ", averageRating=" + averageRating +
                ", ratingMap=" + ratingMap +
                '}';
    }
}
