plugins {
    application
}

application {
    mainClass.set("com.minikafka.rest.RestProxyMainKt")
}

val ktorVersion = "2.3.8"

dependencies {
    implementation(project(":server"))

    // Ktor
    implementation("io.ktor:ktor-server-core:$ktorVersion")
    implementation("io.ktor:ktor-server-netty:$ktorVersion")
    implementation("io.ktor:ktor-server-content-negotiation:$ktorVersion")
    implementation("io.ktor:ktor-serialization-jackson:$ktorVersion")
    implementation("io.ktor:ktor-server-cors:$ktorVersion")
    implementation("io.ktor:ktor-server-status-pages:$ktorVersion")
    implementation("io.ktor:ktor-server-openapi:$ktorVersion")
    implementation("io.ktor:ktor-server-swagger:$ktorVersion")

    // Kafka clients
    implementation("org.apache.kafka:kafka-clients:3.7.0")

    // Logging
    implementation("ch.qos.logback:logback-classic:1.5.3")
}
