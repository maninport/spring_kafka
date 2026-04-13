package com.course.kafka.manin.broker.message;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.annotation.JsonNaming;

@JsonNaming(com.fasterxml.jackson.databind.PropertyNamingStrategies.SnakeCaseStrategy.class)
@JsonIgnoreProperties(ignoreUnknown = true)
public class CdcPayloadMessage<T> {
    private T before;
    private T after;
    private CdcSourceMessage source;
    private String op;

    public T getBefore() {
        return before;
    }

    public void setBefore(T before) {
        this.before = before;
    }

    public T getAfter() {
        return after;
    }

    public void setAfter(T after) {
        this.after = after;
    }

    public CdcSourceMessage getSource() {
        return source;
    }

    public void setSource(CdcSourceMessage source) {
        this.source = source;
    }

    public String getOp() {
        return op;
    }

    public void setOp(String op) {
        this.op = op;
    }

    @Override
    public String toString() {
        return "CdcPayloadMessage [before=" + before + ", after=" + after + ", source=" + source + ", op=" + op + "]";
    }

}
