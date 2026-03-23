package com.minikafka.server.network

import com.minikafka.server.BrokerConfig
import com.minikafka.server.handler.RequestRouter
import io.netty.bootstrap.ServerBootstrap
import io.netty.channel.ChannelInitializer
import io.netty.channel.ChannelOption
import io.netty.channel.nio.NioEventLoopGroup
import io.netty.channel.socket.SocketChannel
import io.netty.channel.socket.nio.NioServerSocketChannel
import io.netty.handler.codec.LengthFieldBasedFrameDecoder
import org.slf4j.LoggerFactory

class KafkaServerBootstrap(
    private val config: BrokerConfig,
    private val requestRouter: RequestRouter
) {

    private val logger = LoggerFactory.getLogger(KafkaServerBootstrap::class.java)

    private val bossGroup = NioEventLoopGroup(1)
    private val workerGroup = NioEventLoopGroup()

    fun start() {
        val bootstrap = ServerBootstrap()
        bootstrap.group(bossGroup, workerGroup)
            .channel(NioServerSocketChannel::class.java)
            .option(ChannelOption.SO_BACKLOG, 128)
            .childOption(ChannelOption.SO_KEEPALIVE, true)
            .childHandler(object : ChannelInitializer<SocketChannel>() {
                override fun initChannel(ch: SocketChannel) {
                    ch.pipeline().addLast(
                        // Kafka frames: 4-byte big-endian length prefix followed by payload.
                        // Parameters: maxFrameLength=100MB, lengthFieldOffset=0,
                        // lengthFieldLength=4, lengthAdjustment=0, initialBytesToStrip=4
                        // (strip the length prefix itself so downstream sees only the payload).
                        LengthFieldBasedFrameDecoder(104_857_600, 0, 4, 0, 4),
                        KafkaRequestDecoder(),
                        KafkaRequestHandler(requestRouter),
                        KafkaResponseEncoder()
                    )
                }
            })

        val future = bootstrap.bind(config.host, config.port).sync()
        logger.info("Kafka broker started on {}:{}", config.host, config.port)
        future.channel().closeFuture().addListener {
            logger.info("Kafka broker channel closed")
        }
    }

    fun shutdown() {
        logger.info("Shutting down Kafka broker")
        workerGroup.shutdownGracefully()
        bossGroup.shutdownGracefully()
    }
}
