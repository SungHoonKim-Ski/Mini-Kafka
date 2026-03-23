package com.minikafka.rest

import com.minikafka.server.BrokerConfig
import com.minikafka.server.BrokerServer
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import org.slf4j.LoggerFactory

/**
 * Mini-Kafka REST Proxy 진입점.
 *
 * 단일 프로세스 안에서 두 개의 서버를 실행하는 듀얼 서버 아키텍처를 사용합니다:
 * 1. **Kafka 브로커** ([BrokerServer]): Kafka 프로토콜(TCP)을 처리하며, 기본 포트 9092에서 동작합니다.
 * 2. **HTTP REST 프록시** (Ktor/Netty): Kafka 작업을 HTTP/JSON으로 노출하며, 기본 포트 8080에서 동작합니다.
 *
 * REST 프록시는 [KafkaClientManager]를 통해 같은 프로세스 내의 브로커에 Kafka 클라이언트 프로토콜로 연결합니다.
 * 이 구조 덕분에 외부 Kafka 클러스터 없이 단독 실행이 가능하면서도, 표준 Kafka 클라이언트와 호환됩니다.
 *
 * 명령줄 인수:
 * - `--broker-port <port>`: Kafka 브로커 포트 (기본값: 9092)
 * - `--http-port <port>`: HTTP REST 프록시 포트 (기본값: 8080)
 * - `--data-dir <path>`: 로그 데이터 디렉토리 (기본값: /tmp/mini-kafka-logs)
 */
fun main(args: Array<String>) {
    val logger = LoggerFactory.getLogger("RestProxyMain")

    val config = parseArgs(args)
    val startTimeMs = System.currentTimeMillis()

    // Start the mini-kafka broker in-process
    val brokerConfig = BrokerConfig(port = config.brokerPort, dataDir = config.dataDir)
    val brokerServer = BrokerServer(brokerConfig)
    brokerServer.start()
    logger.info("Mini-Kafka broker started on port {}", config.brokerPort)

    // Wait briefly for broker to be ready
    Thread.sleep(500)

    // Create Kafka client manager
    val kafkaClientManager = KafkaClientManager("localhost:${config.brokerPort}")

    // Start Ktor HTTP server
    val httpServer = embeddedServer(Netty, port = config.httpPort) {
        restProxyModule(kafkaClientManager, config.brokerPort, config.httpPort, startTimeMs)
    }

    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info("Shutting down REST proxy...")
        httpServer.stop(1000, 5000)
        kafkaClientManager.close()
        brokerServer.shutdown()
        logger.info("REST proxy stopped")
    })

    logger.info("REST proxy HTTP server starting on port {}", config.httpPort)
    httpServer.start(wait = true)
}

/**
 * REST 프록시 설정.
 *
 * @property brokerPort Kafka 브로커 TCP 포트
 * @property httpPort HTTP REST 프록시 포트
 * @property dataDir Kafka 로그 데이터 저장 디렉토리
 */
private data class RestProxyConfig(
    val brokerPort: Int = 9092,
    val httpPort: Int = 8080,
    val dataDir: String = "/tmp/mini-kafka-logs"
)

/**
 * 명령줄 인수를 파싱하여 [RestProxyConfig]를 반환합니다.
 *
 * @param args 명령줄 인수 배열
 * @return 파싱된 설정
 */
private fun parseArgs(args: Array<String>): RestProxyConfig {
    var brokerPort = 9092
    var httpPort = 8080
    var dataDir = "/tmp/mini-kafka-logs"

    var i = 0
    while (i < args.size) {
        when (args[i]) {
            "--broker-port" -> { brokerPort = args[++i].toInt() }
            "--http-port" -> { httpPort = args[++i].toInt() }
            "--data-dir" -> { dataDir = args[++i] }
        }
        i++
    }

    return RestProxyConfig(brokerPort = brokerPort, httpPort = httpPort, dataDir = dataDir)
}
