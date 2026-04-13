package com.course.kafka.manin.command.action;

import java.time.OffsetDateTime;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.api.request.CustomerPreferenceShoppingCartRequest;
import com.course.kafka.manin.api.request.CustomerPreferenceWishlistRequest;
import com.course.kafka.manin.broker.message.CustomerPreferenceShoppingCartMessage;
import com.course.kafka.manin.broker.message.CustomerPreferenceWishlistMessage;
import com.course.kafka.manin.broker.producer.CustomerPreferenceProducer;

@Component
public class CustomerPreferenceAction {

	@Autowired
	private CustomerPreferenceProducer producer;

	public void publishShoppingCart(CustomerPreferenceShoppingCartRequest request) {
		var message = new CustomerPreferenceShoppingCartMessage(request.getCustomerId(), request.getItemName(),
				request.getCartAmount(), OffsetDateTime.now());

		producer.publishShoppingCart(message);
	}

	public void publishWishlist(CustomerPreferenceWishlistRequest request) {
		var message = new CustomerPreferenceWishlistMessage(request.getCustomerId(), request.getItemName(),
				OffsetDateTime.now());

		producer.publishWishlist(message);
	}

}
