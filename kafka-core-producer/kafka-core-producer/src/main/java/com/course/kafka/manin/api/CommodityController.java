package com.course.kafka.manin.api;

import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;

import com.course.kafka.manin.entity.Commodity;
import com.course.kafka.manin.service.CommodityService;

import java.util.List;

import org.springframework.beans.factory.annotation.Autowired;

@RestController
@RequestMapping("/api/commodities/v1")
public class CommodityController {

    @Autowired
    private CommodityService commodityService;

    @GetMapping("/all")
    public List<Commodity> getAllCommodities() {
        return commodityService.generateDummyCommodity();
    }

    @GetMapping("/example")
    public String requestMethodName(@RequestParam String param) {
        return param;
    }
}
