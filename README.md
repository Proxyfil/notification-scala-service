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

### SMTP environment variables

- `SMTP_HOST` (default: `localhost`)
- `SMTP_PORT` (default: `1025`)
- `SMTP_FROM` (default: `notifications@example.com`)

### Run with Docker

```bash
docker compose up --build
```

Démarre trois services :
- RabbitMQ management : http://localhost:15672 (guest / guest)
- Mailpit (visualisation des emails) : http://localhost:8025

### Format des messages RabbitMQ

Les messages doivent être du JSON avec les champs suivants :

```json
{
  "to": "destinataire@example.com",
  "subject": "Sujet de l'email",
  "body": "Contenu de l'email"
}
```

Les messages mal formés sont loggés en warning et ignorés.

### Envoyer un message test

Via l'UI RabbitMQ (`http://localhost:15672`) : Exchanges → `notifications` → Publish message, routing key `notification.email`.

Via curl :

```bash
curl -u guest:guest -X POST http://localhost:15672/api/exchanges/%2F/notifications/publish \
  -H "Content-Type: application/json" \
  -d '{
    "routing_key": "notification.email",
    "payload": "{\"to\":\"test@example.com\",\"subject\":\"Hello\",\"body\":\"Ça marche !\"}",
    "payload_encoding": "string",
    "properties": {}
  }'
```

L'email apparaît ensuite dans Mailpit : `http://localhost:8025`
