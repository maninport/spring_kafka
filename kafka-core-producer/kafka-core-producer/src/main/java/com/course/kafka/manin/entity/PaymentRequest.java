package com.course.kafka.manin.entity;

import java.time.LocalDate;

public class PaymentRequest {

    private int amount;
    private String currency;
    private String bankAccNumber;
    private String notes;
    private LocalDate paymentDate;

    public PaymentRequest() {
    }

    public PaymentRequest(int amount, String currency, String bankAccNumber, String notes, LocalDate paymentDate) {
        this.amount = amount;
        this.currency = currency;
        this.bankAccNumber = bankAccNumber;
        this.notes = notes;
        this.paymentDate = paymentDate;
    }

    public int getAmount() {
        return amount;
    }

    public void setAmount(int amount) {
        this.amount = amount;
    }

    public String getCurrency() {
        return currency;
    }

    public void setCurrency(String currency) {
        this.currency = currency;
    }

    public String getBankAccNumber() {
        return bankAccNumber;
    }

    public void setBankAccNumber(String bankAccNumber) {
        this.bankAccNumber = bankAccNumber;
    }

    public String getNotes() {
        return notes;
    }

    public void setNotes(String notes) {
        this.notes = notes;
    }

    public LocalDate getPaymentDate() {
        return paymentDate;
    }

    public void setPaymentDate(LocalDate paymentDate) {
        this.paymentDate = paymentDate;
    }

    @Override
    public String toString() {
        return "PaymentRequest{" +
                "amount=" + amount +
                ", currency='" + currency + '\'' +
                ", bankAccNumber='" + bankAccNumber + '\'' +
                ", notes='" + notes + '\'' +
                ", paymentDate=" + paymentDate +
                '}';
    }
}
