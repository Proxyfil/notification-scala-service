## Notification service (RabbitMQ consumer)

This service connects to RabbitMQ, declares a topic exchange and queue, binds the queue with `notification.*`, then logs all received messages.

### Configuration

Copy `.env.example` to `.env` and adjust values.

### Run

- `sbt run`

### Environment variables

- `RABBITMQ_HOST` (default: `localhost`)
- `RABBITMQ_PORT` (default: `5672`)
- `RABBITMQ_USERNAME` (default: `guest`)
- `RABBITMQ_PASSWORD` (default: `guest`)
- `RABBITMQ_VHOST` (default: `/`)
- `RABBITMQ_EXCHANGE` (default: `notifications`)
- `RABBITMQ_QUEUE` (default: `notification-service`)
- `RABBITMQ_BINDING_KEY` (default: `notification.*`)
- `RABBITMQ_DURABLE_QUEUE` (default: `true`)
- `RABBITMQ_AUTO_ACK` (default: `true`)
