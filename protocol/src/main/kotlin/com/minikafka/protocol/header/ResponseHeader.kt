package com.minikafka.protocol.header

import com.minikafka.protocol.types.KafkaWritable

object ResponseHeader {

    fun write(writable: KafkaWritable, correlationId: Int, headerVersion: Short) {
        writable.writeInt32(correlationId)
        if (headerVersion >= 1) {
            writable.writeEmptyTaggedFields()
        }
    }
}
