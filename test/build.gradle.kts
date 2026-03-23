dependencies {
    testImplementation(project(":server"))
    testImplementation(project(":app"))
    testImplementation(project(":protocol"))
    testImplementation(project(":storage"))
    testImplementation("org.apache.kafka:kafka-clients:3.7.0")
    testImplementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.8.0")
    testImplementation("org.awaitility:awaitility-kotlin:4.2.0")
    testImplementation("io.netty:netty-buffer:4.1.107.Final")
}
