package com.course.kafka.manin.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import com.course.kafka.manin.entity.Order;

public interface OrderRepository extends JpaRepository<Order, Integer> {

    // Additional query methods can be defined here if needed

}
