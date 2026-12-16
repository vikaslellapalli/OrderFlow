package com.vikas.orderflow.orderservice.repository;

import com.vikas.orderflow.orderservice.entity.OrderSaga;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface OrderSagaRepository
        extends JpaRepository<OrderSaga, UUID> {
}