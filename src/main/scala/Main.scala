import com.rabbitmq.client.{CancelCallback, Channel, Connection, ConnectionFactory, DeliverCallback}
import io.github.cdimascio.dotenv.Dotenv
import upickle.default.*

import java.nio.charset.StandardCharsets
import java.util.Properties
import java.util.concurrent.CountDownLatch
import java.util.logging.Logger
import javax.mail.internet.{InternetAddress, MimeMessage}
import javax.mail.{Message, Session, Transport}
import scala.util.Try

final case class EmailMessage(to: String, subject: String, body: String) derives ReadWriter

final case class SmtpConfig(host: String, port: Int, from: String)

object SmtpConfig:
  def fromResolver(resolve: String => Option[String]): Either[String, SmtpConfig] =
    val host = resolve("SMTP_HOST").getOrElse("localhost")
    val from = resolve("SMTP_FROM").getOrElse("notifications@example.com")
    Try(resolve("SMTP_PORT").getOrElse("1025").toInt)
      .toEither
      .left.map(_ => "SMTP_PORT must be a valid integer")
      .map(port => SmtpConfig(host, port, from))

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

    (AppConfig.fromResolver(resolve), SmtpConfig.fromResolver(resolve)) match
      case (Right(appConfig), Right(smtpConfig)) =>
        startConsumer(appConfig, smtpConfig)
      case (Left(err), _) =>
        logger.severe(s"Invalid RabbitMQ configuration: $err")
      case (_, Left(err)) =>
        logger.severe(s"Invalid SMTP configuration: $err")

  private def sendEmail(smtpConfig: SmtpConfig, msg: EmailMessage): Try[Unit] =
    Try {
      val props = Properties()
      props.put("mail.smtp.host", smtpConfig.host)
      props.put("mail.smtp.port", smtpConfig.port.toString)
      val session = Session.getInstance(props)
      val message = MimeMessage(session)
      message.setFrom(InternetAddress(smtpConfig.from))
      message.setRecipients(Message.RecipientType.TO, msg.to)
      message.setSubject(msg.subject, "UTF-8")
      message.setText(msg.body, "UTF-8")
      Transport.send(message)
    }

  private def startConsumer(config: AppConfig, smtpConfig: SmtpConfig): Unit =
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
      val raw = String(delivery.getBody, StandardCharsets.UTF_8)
      val routingKey = delivery.getEnvelope.getRoutingKey
      Try(read[EmailMessage](raw)) match
        case scala.util.Success(msg) =>
          logger.info(s"Received message routingKey=$routingKey to=${msg.to} subject=${msg.subject}")
          sendEmail(smtpConfig, msg) match
            case scala.util.Success(_) =>
              logger.info(s"Email sent to=${msg.to} subject=${msg.subject}")
            case scala.util.Failure(err) =>
              logger.severe(s"Failed to send email to=${msg.to} error=${err.getMessage}")
        case scala.util.Failure(err) =>
          logger.warning(s"Failed to parse message routingKey=$routingKey error=${err.getMessage} raw=$raw")

    val cancelCallback: CancelCallback = _ =>
      logger.warning("Consumer cancelled by broker")

    channel.basicConsume(config.queue, config.autoAck, deliverCallback, cancelCallback)

    logger.info("Consumer started. Waiting for messages...")

    val latch = CountDownLatch(1)

    Runtime.getRuntime.addShutdownHook(Thread(() =>
      logger.info("Shutting down RabbitMQ consumer...")
      if channel.isOpen then channel.close()
      if connection.isOpen then connection.close()
      latch.countDown()
    ))

    latch.await()
