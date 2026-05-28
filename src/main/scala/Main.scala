import com.rabbitmq.client.{CancelCallback, Channel, Connection, ConnectionFactory, DeliverCallback}
import io.github.cdimascio.dotenv.Dotenv

import java.nio.charset.StandardCharsets
import java.util.logging.Logger
import scala.util.Try

final case class AppConfig(
    host: String,
    port: Int,
    username: String,
    password: String,
    virtualHost: String,
    exchange: String,
    queue: String,
    bindingKey: String,
    durableQueue: Boolean,
    autoAck: Boolean
)

object AppConfig:
  def fromResolver(resolve: String => Option[String]): Either[String, AppConfig] =
    val host = resolve("RABBITMQ_HOST").getOrElse("localhost")
    val username = resolve("RABBITMQ_USERNAME").getOrElse("guest")
    val password = resolve("RABBITMQ_PASSWORD").getOrElse("guest")
    val virtualHost = resolve("RABBITMQ_VHOST").getOrElse("/")
    val exchange = resolve("RABBITMQ_EXCHANGE").getOrElse("notifications")
    val queue = resolve("RABBITMQ_QUEUE").getOrElse("notification-service")
    val bindingKey = resolve("RABBITMQ_BINDING_KEY").getOrElse("notification.*")

    for
      port <- parseInt(resolve("RABBITMQ_PORT").getOrElse("5672"), "RABBITMQ_PORT")
      durableQueue <- parseBoolean(resolve("RABBITMQ_DURABLE_QUEUE").getOrElse("true"), "RABBITMQ_DURABLE_QUEUE")
      autoAck <- parseBoolean(resolve("RABBITMQ_AUTO_ACK").getOrElse("true"), "RABBITMQ_AUTO_ACK")
    yield AppConfig(
      host = host,
      port = port,
      username = username,
      password = password,
      virtualHost = virtualHost,
      exchange = exchange,
      queue = queue,
      bindingKey = bindingKey,
      durableQueue = durableQueue,
      autoAck = autoAck
    )

  private def parseInt(value: String, key: String): Either[String, Int] =
    Try(value.toInt).toEither.left.map(_ => s"$key must be a valid integer, got '$value'")

  private def parseBoolean(value: String, key: String): Either[String, Boolean] =
    value.toLowerCase match
      case "true"  => Right(true)
      case "false" => Right(false)
      case _        => Left(s"$key must be true or false, got '$value'")

object Main:
  private val logger = Logger.getLogger("notification-service")

  @main def run(): Unit =
    val dotenv = Dotenv.configure().ignoreIfMalformed().ignoreIfMissing().load()
    val resolve = (key: String) => Option(System.getenv(key)).orElse(Option(dotenv.get(key)))

    AppConfig.fromResolver(resolve) match
      case Left(error) =>
        logger.severe(s"Invalid configuration: $error")
      case Right(config) =>
        startConsumer(config)

  private def startConsumer(config: AppConfig): Unit =
    logger.info(
      s"Connecting to RabbitMQ host=${config.host}:${config.port}, vhost=${config.virtualHost}, exchange=${config.exchange}, queue=${config.queue}, bindingKey=${config.bindingKey}"
    )

    val factory = ConnectionFactory()
    factory.setHost(config.host)
    factory.setPort(config.port)
    factory.setUsername(config.username)
    factory.setPassword(config.password)
    factory.setVirtualHost(config.virtualHost)

    val connection: Connection = factory.newConnection("notification-service-consumer")
    val channel: Channel = connection.createChannel()

    channel.exchangeDeclare(config.exchange, "topic", true)
    channel.queueDeclare(config.queue, config.durableQueue, false, false, null)
    channel.queueBind(config.queue, config.exchange, config.bindingKey)

    val deliverCallback: DeliverCallback = (_, delivery) =>
      val body = String(delivery.getBody, StandardCharsets.UTF_8)
      val routingKey = delivery.getEnvelope.getRoutingKey
      logger.info(s"Received message routingKey=$routingKey payload=$body")

    val cancelCallback: CancelCallback = _ =>
      logger.warning("Consumer cancelled by broker")

    channel.basicConsume(config.queue, config.autoAck, deliverCallback, cancelCallback)

    logger.info("Consumer started. Waiting for messages...")

    Runtime.getRuntime.addShutdownHook(Thread(() =>
      logger.info("Shutting down RabbitMQ consumer...")
      if channel.isOpen then channel.close()
      if connection.isOpen then connection.close()
    ))

    while true do Thread.sleep(60000)
