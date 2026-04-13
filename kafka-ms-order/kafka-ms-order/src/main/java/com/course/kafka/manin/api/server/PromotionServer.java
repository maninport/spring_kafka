package com.course.kafka.manin.api.server;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import com.course.kafka.manin.api.request.PromotionRequest;
import com.course.kafka.manin.command.service.PromotionService;
import org.springframework.web.bind.annotation.PostMapping;

@RestController
public class PromotionServer {

    @Autowired
    private PromotionService promotionService;

    @PostMapping(value = "/api/promotion", consumes = "application/json", produces = "application/json")
    public ResponseEntity<String> postMethodName(@RequestBody PromotionRequest entity) {
        // TODO: process POST request
        promotionService.processPromotionRequest(entity);

        return new ResponseEntity<>(entity.getPromotionCode(), HttpStatus.CREATED);
    }

}
