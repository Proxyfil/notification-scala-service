// For more information on writing tests, see
// https://scalameta.org/munit/docs/getting-started.html
class MySuite extends munit.FunSuite {
  test("AppConfig should load defaults when env is empty") {
    val obtained = AppConfig.fromResolver(_ => None)

    assertEquals(
      obtained,
      Right(
        AppConfig(
          host = "localhost",
          port = 5672,
          username = "guest",
          password = "guest",
          virtualHost = "/",
          exchange = "notifications",
          queue = "notification-service",
          bindingKey = "notification.*",
          durableQueue = true,
          autoAck = true
        )
      )
    )
  }

  test("AppConfig should reject invalid RABBITMQ_PORT") {
    val obtained = AppConfig.fromResolver {
      case "RABBITMQ_PORT" => Some("abc")
      case _                => None
    }

    assert(obtained.isLeft)
  }
}
