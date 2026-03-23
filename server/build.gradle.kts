dependencies {
    implementation(project(":protocol"))
    implementation(project(":storage"))
    implementation("io.netty:netty-all:4.1.107.Final")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.8.0")
    implementation("org.slf4j:slf4j-api:2.0.12")
    implementation("ch.qos.logback:logback-classic:1.5.3")
}
