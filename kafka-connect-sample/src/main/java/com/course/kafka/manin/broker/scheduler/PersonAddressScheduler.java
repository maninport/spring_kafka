package com.course.kafka.manin.broker.scheduler;

import java.util.ArrayList;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.course.kafka.manin.broker.message.AddressMessage;
import com.course.kafka.manin.broker.message.PersonMessage;
import com.course.kafka.manin.broker.producer.PersonProducer;

import net.datafaker.Faker;

@Service
public class PersonAddressScheduler {

    Faker faker = new Faker();

    @Autowired
    PersonProducer personProducer;

    AddressMessage generateAddresses() {
        var address = new AddressMessage();
        address.setAddressId(faker.number().numberBetween(1, 90000));
        address.setAddress(faker.address().fullAddress());
        address.setCity(faker.address().city());
        address.setPostalCode(faker.address().zipCode());
        return address;
    }

    PersonMessage generatePerson() {
        var person = new PersonMessage();
        var addresses = new ArrayList<AddressMessage>();
        person.setPersonId(faker.number().numberBetween(1, 90000));
        person.setFullName(faker.name().fullName());
        person.setEmail(faker.internet().emailAddress());
        person.setAddresses(addresses);

        for (int i = 0; i < faker.number().numberBetween(1, 4); i++) {
            addresses.add(generateAddresses());
        }

        return person;
    }

    @Scheduled(fixedRate = 5000)
    public void publishPerson() {
        var person = generatePerson();
        personProducer.publish(person);
        System.out.println("Published Person: " + person);
    }

}
