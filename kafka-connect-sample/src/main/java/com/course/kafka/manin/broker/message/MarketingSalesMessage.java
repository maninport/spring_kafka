package com.course.kafka.manin.broker.message;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

@JsonNaming(com.fasterxml.jackson.databind.PropertyNamingStrategies.SnakeCaseStrategy.class)
@JsonIgnoreProperties(ignoreUnknown = true)
public class MarketingSalesMessage {
    private int salesId;
    private int salesAmount;
    private String salesCurrency;

    @JsonProperty("sales_date")
    private int salesEpochDay;

    private String customerEmail;

    public int getSalesId() {
        return salesId;
    }

    public void setSalesId(int salesId) {
        this.salesId = salesId;
    }

    public int getSalesAmount() {
        return salesAmount;
    }

    public void setSalesAmount(int salesAmount) {
        this.salesAmount = salesAmount;
    }

    public String getSalesCurrency() {
        return salesCurrency;
    }

    public void setSalesCurrency(String salesCurrency) {
        this.salesCurrency = salesCurrency;
    }

    public int getSalesEpochDay() {
        return salesEpochDay;
    }

    public void setSalesEpochDay(int salesEpochDay) {
        this.salesEpochDay = salesEpochDay;
    }

    public String getCustomerEmail() {
        return customerEmail;
    }

    public void setCustomerEmail(String customerEmail) {
        this.customerEmail = customerEmail;
    }

    @Override
    public String toString() {
        return "MarketingSalesMessage [salesId=" + salesId + ", salesAmount=" + salesAmount + ", salesCurrency="
                + salesCurrency + ", salesEpochDay=" + salesEpochDay + ", customerEmail=" + customerEmail + "]";
    }

}
