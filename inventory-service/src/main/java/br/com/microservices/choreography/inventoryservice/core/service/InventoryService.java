package br.com.microservices.choreography.inventoryservice.core.service;

import br.com.microservices.choreography.inventoryservice.config.exception.ValidationException;
import br.com.microservices.choreography.inventoryservice.core.dto.Event;
import br.com.microservices.choreography.inventoryservice.core.dto.History;
import br.com.microservices.choreography.inventoryservice.core.dto.Order;
import br.com.microservices.choreography.inventoryservice.core.dto.OrderProduct;
import br.com.microservices.choreography.inventoryservice.core.enums.ESagaStatus;
import br.com.microservices.choreography.inventoryservice.core.model.Inventory;
import br.com.microservices.choreography.inventoryservice.core.model.OrderInventory;
import br.com.microservices.choreography.inventoryservice.core.producer.KafkaProducer;
import br.com.microservices.choreography.inventoryservice.core.repository.InventoryRepository;
import br.com.microservices.choreography.inventoryservice.core.repository.OrderInventoryRepository;
import br.com.microservices.choreography.inventoryservice.core.saga.SagaExecutionController;
import br.com.microservices.choreography.inventoryservice.core.utils.JsonUtil;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
@Slf4j
@AllArgsConstructor
public class InventoryService {

    private static final String CURRENT_SOURCE = "INVENTORY_SERVICE";

    private final InventoryRepository inventoryRepository;
    private final OrderInventoryRepository orderInventoryRepository;
    private final SagaExecutionController sagaExecutionController;

    public void updateInventory(Event event) {
        try {
            checkCurrentValidation(event);
            createOrderInventory(event);
            updateAvailabilityQuantityInventory(event.getPayload());
            handleSuccess(event);
        } catch(Exception exception) {
            log.error("Error trying to update inventory: ", exception);
            handleFailCurrentNotExecuted(event, exception.getMessage());
        }
        sagaExecutionController.handleSaga(event);
    }

    public void rollbackInventory(Event event) {
        event.setStatus(ESagaStatus.FAIL);
        event.setSource(CURRENT_SOURCE);
        try {
            returnInventoryToPreviousValues(event);
            addHistory(event, "Rollback executed for inventory!");
        } catch(Exception exception) {
            addHistory(event, "Rollback not executed for inventory: ".concat(exception.getMessage()));
        }
        sagaExecutionController.handleSaga(event);
    }

    private void checkCurrentValidation(Event event) {
        if(orderInventoryRepository.existsByOrderIdAndTransactionId(event.getPayload().getId(),
                                                                    event.getPayload().getTransactionId())) {
            throw new ValidationException("There is another transaction for this validation!");
        }
    }

    private void createOrderInventory(Event event) {
        event
                .getPayload()
                .getProducts()
                .forEach(product -> {
                    Inventory inventory = findInventoryByProductCode(product.getProduct().getCode());
                    OrderInventory orderInventory = createOrderInventory(event, product, inventory);
                    orderInventoryRepository.save(orderInventory);
                });
    }

    private Inventory findInventoryByProductCode(String productCode) {
        return inventoryRepository
                .findByProductCode(productCode)
                .orElseThrow(() -> new ValidationException("Inventory not found for product informed!"));
    }

    private OrderInventory createOrderInventory(Event event, OrderProduct orderProduct, Inventory inventory) {
        return OrderInventory
                .builder()
                .inventory(inventory)
                .oldQuantity(inventory.getAvailableQuantity())
                .orderQuantity(orderProduct.getQuantity())
                .newQuantity(inventory.getAvailableQuantity() - orderProduct.getQuantity())
                .orderId(event.getPayload().getId())
                .transactionId(event.getPayload().getTransactionId())
                .build();
    }

    private void updateAvailabilityQuantityInventory(Order order) {
        order
                .getProducts()
                .forEach(product -> {
                    Inventory inventory = findInventoryByProductCode(product.getProduct().getCode());
                    checkAvailabilityQuantityInventory(inventory.getAvailableQuantity(), product.getQuantity());
                    inventory.setAvailableQuantity(inventory.getAvailableQuantity() - product.getQuantity());
                    inventoryRepository.save(inventory);
                });
    }

    private void checkAvailabilityQuantityInventory(Integer availableQuantity, Integer orderQuantity) {
        if(orderQuantity > availableQuantity) {
            throw  new ValidationException("Product quantity in order is greater than quantity available!");
        }
    }

    private void handleSuccess(Event event) {
        event.setStatus(ESagaStatus.SUCCESS);
        event.setSource(CURRENT_SOURCE);
        addHistory(event, "Inventory updated successfully!");
    }

    private void addHistory(Event event, String message) {
        History history = History
                .builder()
                .source(event.getSource())
                .status(event.getStatus())
                .message(message)
                .createdAt(LocalDateTime.now())
                .build();
        event.addToHistory(history);
    }

    private void handleFailCurrentNotExecuted(Event event, String message) {
        event.setStatus(ESagaStatus.ROLLBACK_PENDING);
        event.setSource(CURRENT_SOURCE);
        addHistory(event, "Fail to update inventory: ".concat(message));
    }

    private void returnInventoryToPreviousValues(Event event) {
        orderInventoryRepository
                .findByOrderIdAndTransactionId(event.getPayload().getId(), event.getPayload().getTransactionId())
                .forEach(orderInventory -> {
                    Inventory inventory = orderInventory.getInventory();
                    inventory.setAvailableQuantity(orderInventory.getOldQuantity());
                    inventoryRepository.save(inventory);
                    log.info("Restored inventory for order {}, from {} to {}", event.getPayload().getId(),
                             orderInventory.getNewQuantity(), inventory.getAvailableQuantity());
                });
    }

}