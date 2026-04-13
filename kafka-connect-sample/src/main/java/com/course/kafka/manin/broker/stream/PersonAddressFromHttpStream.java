package com.course.kafka.manin.broker.stream;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KeyValueMapper;
import org.apache.kafka.streams.kstream.Produced;
import org.slf4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.course.kafka.manin.broker.message.KafkaConnectAddressMessageSnakeCase;
import com.course.kafka.manin.broker.message.KafkaConnectMessage;
import com.course.kafka.manin.broker.message.KafkaConnectPersonMessageSnakeCase;
import com.course.kafka.manin.broker.message.KafkaConnectPersonTargetMessage;
import com.course.kafka.manin.broker.schema.KafkaConnectPersonAddressTargetKey;
import com.course.kafka.manin.broker.schema.KafkaConnectPersonAddressTargetValue;
import com.fasterxml.jackson.databind.ObjectMapper;

@Component
public class PersonAddressFromHttpStream {

    public static final Logger LOG = LoggerFactory.getLogger(PersonAddressFromHttpStream.class);

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    void kStreamPersonAddressFromHttpStream(StreamsBuilder streamsBuilder) {
        // Implementation will be added in the future
        var sourceStream = streamsBuilder.stream("t-commodity-person-http");

        var targetStream = sourceStream.flatMap(expandPersonAddress());
        targetStream.to("t-commodity-person-address-from-http",
                Produced.with(Serdes.String(), Serdes.String()));
    }

    private KeyValueMapper expandPersonAddress() {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'expandPersonAddress'");
    }

    private String generateTargetKey(int addressId) {
        var msg = new KafkaConnectMessage<>();
        msg.setSchema(KafkaConnectPersonAddressTargetKey.instance());
        msg.setPayload(addressId);

        return objectMapper.writeValueAsString(msg);
    }

    private String generateTargetValue(KafkaConnectPersonMessageSnakeCase person,
            KafkaConnectAddressMessageSnakeCase address) {
        var targetMessage = new KafkaConnectPersonTargetMessage();
        targetMessage.setPersonId(person.getPersonId());
        targetMessage.setFullName(person.getFullName());
        targetMessage.setEmail(person.getEmail());
        targetMessage.setAddressId(address.getAddressId());
        targetMessage.setAddress(address.getAddress());
        targetMessage.setCity(address.getCity());
        targetMessage.setPostalCode(address.getPostalCode());

        var msg = new KafkaConnectMessage<>();
        msg.setSchema(KafkaConnectPersonAddressTargetValue.instance());
        msg.setPayload(targetMessage);

        return objectMapper.writeValueAsString(msg);
    }

}
