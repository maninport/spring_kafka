package com.course.kafka.manin.repository;

import com.course.kafka.manin.entity.OrderItem;
import org.springframework.data.jpa.repository.JpaRepository;

public interface OrderItemRepository extends JpaRepository<OrderItem, Integer> {

    // Additional query methods can be defined here if needed

}
