package com.course.kafka.manin.broker.stream.feedback.rating;

public class FeedbackRatingOneStoreValue {
    private long sumRating;
    private long countRating;

    public FeedbackRatingOneStoreValue() {
    }

    public FeedbackRatingOneStoreValue(long sumRating, long countRating) {
        this.sumRating = sumRating;
        this.countRating = countRating;
    }

    public long getSumRating() {
        return sumRating;
    }

    public void setSumRating(long sumRating) {
        this.sumRating = sumRating;
    }

    public long getCountRating() {
        return countRating;
    }

    public void setCountRating(long countRating) {
        this.countRating = countRating;
    }

    @Override
    public String toString() {
        return "FeedbackRatingOneStoreValue{" +
                "sumRating=" + sumRating +
                ", countRating=" + countRating +
                '}';
    }
}
