package com.course.kafka.manin.command.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.api.request.SubscriptionPurchaseRequest;
import com.course.kafka.manin.command.action.SubscriptionPurchaseAction;

@Service
public class SubscriptionPurchaseService {

	@Autowired
	private SubscriptionPurchaseAction action;

	public void createPurchase(SubscriptionPurchaseRequest request) {
		action.publishToKafka(request);
	}

}
