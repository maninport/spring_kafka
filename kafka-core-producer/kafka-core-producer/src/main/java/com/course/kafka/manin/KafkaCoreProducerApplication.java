package com.course.kafka.manin;

import java.time.LocalDate;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

import com.course.kafka.manin.entity.Employee;
import com.course.kafka.manin.entity.FoodOrder;
import com.course.kafka.manin.entity.Image;
import com.course.kafka.manin.entity.PaymentRequest;
import com.course.kafka.manin.entity.PurchaseRequest;
import com.course.kafka.manin.entity.SimpleNumber;
import com.course.kafka.manin.producer.CounterProducer;
import com.course.kafka.manin.producer.Employee2JsonProducer;
import com.course.kafka.manin.producer.EmployeeJsonProducer;
import com.course.kafka.manin.producer.FoodOrderProducer;
import com.course.kafka.manin.producer.HelloKafkaProducer;
import com.course.kafka.manin.producer.Image2Producer;
import com.course.kafka.manin.producer.ImageProducer;
import com.course.kafka.manin.producer.InvoiceProducer;
import com.course.kafka.manin.producer.KafkaKeyProducer;
import com.course.kafka.manin.producer.PaymentRequestProducer;
import com.course.kafka.manin.producer.PurchaseRequestProducer;
import com.course.kafka.manin.producer.SimpleNumberProducer;
import com.course.kafka.manin.service.ImageService;
import com.course.kafka.manin.service.InvoiceService;

@SpringBootApplication
@EnableScheduling
public class KafkaCoreProducerApplication implements CommandLineRunner {

    public static void main(String[] args) {
        SpringApplication.run(KafkaCoreProducerApplication.class, args);
    }

    // @Autowired
    // private HelloKafkaProducer helloKafkaProducer;

    // @Autowired
    // private KafkaKeyProducer kafkaKeyProducer;

    // @Autowired
    // private Employee2JsonProducer employeeJsonProducer;

    // @Autowired
    // private CounterProducer counterProducer;
    // @Autowired
    // private PurchaseRequestProducer purchaseRequestProducer;
    // @Autowired
    // private PaymentRequestProducer paymentRequestProducer;

    // @Autowired
    // private FoodOrderProducer foodOrderProducer;

    // @Autowired
    // private SimpleNumberProducer simpleNumberProducer;

    // @Autowired
    // private ImageService imageService;

    // @Autowired
    // private ImageProducer imageProducer;

    // @Autowired
    // private InvoiceService invoiceService;

    // @Autowired
    // private InvoiceProducer invoiceProducer;

    // @Autowired
    // private ImageService imageService;

    // @Autowired
    // private Image2Producer image2Producer;

    @Override
    public void run(String... args) throws Exception {
        // for (int i = 1; i <= 10_000; i++) {
        // String key = "key-" + i;
        // String body = "Message number " + i + " - " +
        // ThreadLocalRandom.current().nextInt(1000);
        // kafkaKeyProducer.sendMessage(key, body);
        // }
        // for (int i = 1; i <= 5; i++) {
        // Employee employee = new Employee();
        // employee.setEmployeeId(UUID.randomUUID().toString());
        // ;
        // employee.setName("Employee-" + i);
        // employee.setBirthDate(LocalDate.now().minusDays(i));
        // employeeJsonProducer.sendMessage(employee);
        // }
        // counterProducer.sendCounter(100);
        // Create and send three PurchaseRequest objects
        // PurchaseRequest pr1 = new PurchaseRequest();
        // pr1.setRequestId(UUID.randomUUID());
        // pr1.setRequestNumber("PR-001");

        // PurchaseRequest pr2 = new PurchaseRequest();
        // pr2.setRequestId(UUID.randomUUID());
        // pr2.setRequestNumber("PR-002");

        // PurchaseRequest pr3 = new PurchaseRequest();
        // pr3.setRequestId(UUID.randomUUID());
        // pr3.setRequestNumber("PR-003");

        // purchaseRequestProducer.sendPurchaseRequest(pr1);
        // purchaseRequestProducer.sendPurchaseRequest(pr2);
        // purchaseRequestProducer.sendPurchaseRequest(pr3);

        // purchaseRequestProducer.sendPurchaseRequest(pr1);

        // PaymentRequest logic

        // PaymentRequest pay1 = new PaymentRequest(100, "USD", "1234567890", "Payment
        // for Order 1", LocalDate.now());
        // PaymentRequest pay2 = new PaymentRequest(200, "USD", "5264525252", "Payment
        // for Order 2", LocalDate.now());
        // PaymentRequest pay3 = new PaymentRequest(300, "USD", "7518346865", "Payment
        // for Order 3", LocalDate.now());
        // PaymentRequest pay4 = new PaymentRequest(400, "USD", "4328972256", "Payment
        // for Order 4", LocalDate.now());
        // PaymentRequest pay5 = new PaymentRequest(500, "USD", "1975324523", "Payment
        // for Order 5", LocalDate.now());
        // PaymentRequest pay6 = new PaymentRequest(600, "USD", "1752828291", "Payment
        // for Order 6", LocalDate.now());

        // paymentRequestProducer.sendPaymentRequest(pay1);
        // paymentRequestProducer.sendPaymentRequest(pay2);
        // paymentRequestProducer.sendPaymentRequest(pay3);
        // paymentRequestProducer.sendPaymentRequest(pay4);
        // paymentRequestProducer.sendPaymentRequest(pay5);
        // paymentRequestProducer.sendPaymentRequest(pay6);

        // // Publish 2 of them again
        // paymentRequestProducer.sendPaymentRequest(pay2);
        // paymentRequestProducer.sendPaymentRequest(pay5);

        // var chicken = new FoodOrder(2, "Chicken");
        // var fish = new FoodOrder(10, "Fish");
        // var pizza = new FoodOrder(5, "Pizza");

        // foodOrderProducer.sendFoodOrder(chicken);
        // foodOrderProducer.sendFoodOrder(fish);
        // foodOrderProducer.sendFoodOrder(pizza);

        // for (int i = 100; i < 103; i++) {
        // var simpleNumber = new SimpleNumber(i);
        // simpleNumberProducer.sendSimpleNumber(simpleNumber);
        // }

        // Generate six images with required types
        // Image img1 = imageService.generateImage("jpg");
        // Image img2 = imageService.generateImage("svg");
        // Image img3 = imageService.generateImage("png");
        // Image img4 = imageService.generateImage("gif");
        // Image img5 = imageService.generateImage("bmp");
        // Image img6 = imageService.generateImage("webp");

        // // Send first three images to partition 0
        // imageProducer.sendImageToPartition(img1, 0);
        // imageProducer.sendImageToPartition(img2, 0);
        // imageProducer.sendImageToPartition(img3, 0);

        // // Send the rest to partition 1
        // imageProducer.sendImageToPartition(img4, 1);
        // imageProducer.sendImageToPartition(img5, 1);
        // imageProducer.sendImageToPartition(img6, 1);

        // for (int i = 0; i < 10; i++) {
        // String currency = (i % 2 == 0) ? "USD" : "EUR";
        // var invoice = invoiceService.generateInvoice(currency);
        // if (i > 5) {
        // invoice.setAmount(0d);
        // }
        // invoiceProducer.sendInvoice(invoice);
        // }

        // Generate six images with required types
        // Image img1 = imageService.generateImage("jpg");
        // Image img2 = imageService.generateImage("svg");
        // Image img3 = imageService.generateImage("png");
        // Image img4 = imageService.generateImage("gif");
        // Image img5 = imageService.generateImage("bmp");
        // Image img6 = imageService.generateImage("webp");

        // // Send first three images to partition 0
        // image2Producer.sendImageToPartition(img1, 0);
        // image2Producer.sendImageToPartition(img2, 0);
        // image2Producer.sendImageToPartition(img3, 0);

        // // Send the rest to partition 1
        // image2Producer.sendImageToPartition(img4, 1);
        // image2Producer.sendImageToPartition(img5, 1);
        // image2Producer.sendImageToPartition(img6, 1);

    }

}
