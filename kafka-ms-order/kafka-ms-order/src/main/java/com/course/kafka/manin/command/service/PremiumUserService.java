package com.course.kafka.manin.command.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.api.request.PremiumUserRequest;
import com.course.kafka.manin.command.action.PremiumUserAction;

@Service
public class PremiumUserService {

	@Autowired
	private PremiumUserAction action;

	public void createUser(PremiumUserRequest request) {
		action.publishToKafka(request);
	}

}
