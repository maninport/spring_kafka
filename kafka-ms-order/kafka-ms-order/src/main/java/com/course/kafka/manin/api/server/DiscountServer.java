package com.course.kafka.manin.api.server;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import com.course.kafka.manin.api.request.DiscountRequest;
import com.course.kafka.manin.api.request.PromotionRequest;
import com.course.kafka.manin.command.service.DiscountService;
import com.course.kafka.manin.command.service.PromotionService;
import org.springframework.web.bind.annotation.PostMapping;

@RestController
public class DiscountServer {

    @Autowired
    private DiscountService discountService;

    @PostMapping(value = "/api/discount", consumes = "application/json", produces = "application/json")
    public ResponseEntity<String> postMethodName(@RequestBody DiscountRequest entity) {
        // TODO: process POST request
        discountService.processDiscountRequest(entity);

        return new ResponseEntity<>(entity.getDiscountCode(), HttpStatus.CREATED);
    }

}
