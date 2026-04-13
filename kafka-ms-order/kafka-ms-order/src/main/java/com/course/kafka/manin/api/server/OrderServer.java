package com.course.kafka.manin.api.server;

import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.course.kafka.manin.api.request.OrderRequest;
import com.course.kafka.manin.api.response.OrderResponse;
import com.course.kafka.manin.command.service.OrderService;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

@RestController
@RequestMapping("/api/order")
public class OrderServer {

    @Autowired
    private OrderService orderService;

    @PostMapping(value = "", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<OrderResponse> postMethodName(@RequestBody OrderRequest entity) {
        // 1.save order
        var orderNumber = orderService.saveOrder(entity);

        // 2.construct response
        var orderResponse = new OrderResponse(orderNumber);

        // 3.return response
        ResponseEntity<OrderResponse> responseEntity = ResponseEntity.ok().body(orderResponse);

        return responseEntity;
    }

}
