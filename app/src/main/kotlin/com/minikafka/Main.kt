package com.minikafka

import com.minikafka.server.BrokerConfig
import com.minikafka.server.BrokerServer

fun main(args: Array<String>) {
    val config = parseArgs(args)
    val server = BrokerServer(config)

    Runtime.getRuntime().addShutdownHook(Thread {
        println("Shutting down Mini-Kafka broker...")
        server.shutdown()
    })

    server.start()
    println("Mini-Kafka broker started on ${config.host}:${config.port}")
}

private fun parseArgs(args: Array<String>): BrokerConfig {
    var host = "localhost"
    var port = 9092
    var dataDir = "/tmp/mini-kafka-logs"

    var i = 0
    while (i < args.size) {
        when (args[i]) {
            "--host" -> { host = args[++i] }
            "--port" -> { port = args[++i].toInt() }
            "--data-dir" -> { dataDir = args[++i] }
        }
        i++
    }

    return BrokerConfig(host = host, port = port, dataDir = dataDir)
}
