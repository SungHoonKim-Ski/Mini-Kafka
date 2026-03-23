plugins {
    application
}

application {
    mainClass.set("com.minikafka.MainKt")
}

dependencies {
    implementation(project(":server"))
    implementation("ch.qos.logback:logback-classic:1.5.3")
}
