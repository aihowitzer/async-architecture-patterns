# async-architecture-patterns

> Opinionated, production-tested patterns for event-driven Node.js systems that hold up under real load.

[![Node.js](https://img.shields.io/badge/Node.js-18+-339933?style=flat-square&logo=node.js&logoColor=white)](https://nodejs.org)
[![TypeScript](https://img.shields.io/badge/TypeScript-5+-3178C6?style=flat-square&logo=typescript&logoColor=white)](https://typescriptlang.org)
[![RabbitMQ](https://img.shields.io/badge/RabbitMQ-3.x+-FF6600?style=flat-square&logo=rabbitmq&logoColor=white)](https://rabbitmq.com)
[![License](https://img.shields.io/badge/license-MIT-blue?style=flat-square)](LICENSE)
[![Author](https://img.shields.io/badge/by-aihowitzer.com-FF6A00?style=flat-square)](https://aihowitzer.com)

---

## What this is

Not a framework. Not a library.

A collection of **battle-tested patterns** with working code, real explanations, and honest trade-offs — for building async Node.js systems that don't fall apart when traffic hits.

Every pattern here comes from real production systems I've debugged, refactored, or built from scratch. Some of these patterns exist because I've seen what happens when you *don't* use them.

---

## Patterns

| # | Pattern | Problem it solves |
|---|---------|-------------------|
| 01 | [Reliable Consumer](#01-reliable-consumer) | Messages lost on crash, ack before processing |
| 02 | [Dead Letter Pipeline](#02-dead-letter-pipeline) | Silent message loss, no failure visibility |
| 03 | [Exponential Backoff Retry](#03-exponential-backoff-retry) | Hammering a failing downstream, infinite loops |
| 04 | [Outbox Pattern](#04-outbox-pattern) | DB write + message publish out of sync |
| 05 | [Consumer Backpressure](#05-consumer-backpressure) | Memory explosion under load |
| 06 | [Graceful Shutdown](#06-graceful-shutdown) | Messages lost on deploy, torn transactions |
| 07 | [Correlation ID Propagation](#07-correlation-id-propagation) | Can't trace a request across services |
| 08 | [Circuit Breaker](#08-circuit-breaker) | Cascading failures when downstream is slow |
| 09 | [Idempotent Consumer](#09-idempotent-consumer) | Duplicate processing on retry |
| 10 | [Saga Pattern](#10-saga-pattern) | Distributed transactions across microservices |

---

## 01 Reliable Consumer

**The problem:** Your consumer crashes mid-processing. The message is lost because you acked too early — or it loops forever because you nacked with requeue.

```typescript
// ❌ What AI generates
channel.consume('orders', async (msg) => {
  channel.ack(msg) // ← acked before processing. crash = lost message
  await processOrder(JSON.parse(msg.content.toString()))
})

// ❌ Also common
channel.consume('orders', async (msg) => {
  try {
    await processOrder(JSON.parse(msg.content.toString()))
    channel.ack(msg)
  } catch (err) {
    channel.nack(msg) // ← requeue=true by default. infinite loop
  }
})

// ✅ Reliable pattern
channel.consume('orders', async (msg) => {
  if (!msg) return

  const payload = JSON.parse(msg.content.toString())
  const attemptCount = (msg.properties.headers['x-death']?.[0]?.count ?? 0) + 1

  try {
    await processOrder(payload)
    channel.ack(msg)
  } catch (err) {
    logger.error({ event: 'order.processing.failed', orderId: payload.orderId, attemptCount, err })

    if (attemptCount >= MAX_RETRIES) {
      channel.nack(msg, false, false) // → dead letter queue, no requeue
    } else {
      channel.nack(msg, false, true)  // → requeue for retry
    }
  }
})
```

---

## 02 Dead Letter Pipeline

**The problem:** Messages fail and disappear. Nobody knows. DLQ fills up silently for weeks.

```typescript
// ✅ Set up DLQ at queue declaration time
await channel.assertQueue('orders.processing', {
  durable: true,
  arguments: {
    'x-dead-letter-exchange': 'orders.dlx',
    'x-dead-letter-routing-key': 'orders.failed',
    'x-message-ttl': 86400000, // 24h max life
    'x-max-length': 10000,     // prevent unbounded growth
  }
})

// Dead letter exchange + queue
await channel.assertExchange('orders.dlx', 'direct', { durable: true })
await channel.assertQueue('orders.failed', { durable: true })
await channel.bindQueue('orders.failed', 'orders.dlx', 'orders.failed')

// Monitor DLQ depth — alert when it grows
setInterval(async () => {
  const q = await channel.checkQueue('orders.failed')
  if (q.messageCount > DLQ_ALERT_THRESHOLD) {
    logger.error({ event: 'dlq.overflow', queue: 'orders.failed', depth: q.messageCount })
    await sendAlert(`DLQ overflow: ${q.messageCount} failed messages`)
  }
}, 60_000)
```

---

## 03 Exponential Backoff Retry

**The problem:** Downstream service is slow. Your consumer hammers it 1000 times/second and makes it worse.

```typescript
// ✅ Exponential backoff with jitter
async function withRetry<T>(
  fn: () => Promise<T>,
  options = { maxAttempts: 5, baseDelayMs: 1000, maxDelayMs: 30000 }
): Promise<T> {
  for (let attempt = 1; attempt <= options.maxAttempts; attempt++) {
    try {
      return await fn()
    } catch (err) {
      if (attempt === options.maxAttempts) throw err

      // Exponential backoff + jitter to avoid thundering herd
      const exponential = options.baseDelayMs * Math.pow(2, attempt - 1)
      const jitter = Math.random() * 1000
      const delay = Math.min(exponential + jitter, options.maxDelayMs)

      logger.warn({ event: 'retry.scheduled', attempt, delay, error: err.message })
      await sleep(delay)
    }
  }
  throw new Error('unreachable')
}

// Usage
await withRetry(() => callPaymentService(order), {
  maxAttempts: 5,
  baseDelayMs: 500,
  maxDelayMs: 15000,
})
```

---

## 04 Outbox Pattern

**The problem:** You save to DB and publish a message. One succeeds, one fails. Your system is now inconsistent.

```typescript
// ❌ Race condition — DB saved, message never published
await db.orders.save(order)         // success
await channel.publish('orders', msg) // fails — order exists but nobody knows

// ✅ Outbox pattern — atomically write event to DB, publish separately
// Step 1: Save order + outbox event in one transaction
await db.transaction(async (trx) => {
  await trx.orders.save(order)
  await trx.outbox.insert({
    id: uuid(),
    topic: 'orders.created',
    payload: JSON.stringify(order),
    status: 'pending',
    created_at: new Date(),
  })
})

// Step 2: Outbox worker polls and publishes
// (runs separately, retries on failure, marks published)
async function outboxWorker() {
  const pending = await db.outbox.findAll({ status: 'pending', limit: 100 })
  for (const event of pending) {
    try {
      await channel.publish(event.topic, Buffer.from(event.payload))
      await db.outbox.update(event.id, { status: 'published', published_at: new Date() })
    } catch (err) {
      logger.error({ event: 'outbox.publish.failed', outboxId: event.id, err })
    }
  }
}
```

---

## 05 Consumer Backpressure

**The problem:** Queue has 50,000 messages. Your consumer pulls them all into memory. Server runs out of RAM. Everything dies.

```typescript
// ❌ No prefetch — pulls all messages, memory explodes
channel.consume('orders', handler)

// ✅ Prefetch limits in-flight messages to what you can handle
await channel.prefetch(10) // process max 10 messages at a time

channel.consume('orders', async (msg) => {
  await processOrder(msg) // next message only fetched after ack/nack
  channel.ack(msg)
})
```

---

## 06 Graceful Shutdown

**The problem:** Deploy happens. Process killed. 12 in-flight messages torn mid-processing. Data inconsistent.

```typescript
// ✅ Drain in-flight messages before exit
let isShuttingDown = false
let inFlightCount = 0

async function shutdown(signal: string) {
  logger.info({ event: 'shutdown.initiated', signal })
  isShuttingDown = true

  // Stop accepting new messages
  await channel.cancel(consumerTag)

  // Wait for in-flight to complete (max 30s)
  const deadline = Date.now() + 30_000
  while (inFlightCount > 0 && Date.now() < deadline) {
    logger.info({ event: 'shutdown.draining', inFlight: inFlightCount })
    await sleep(500)
  }

  await channel.close()
  await connection.close()
  logger.info({ event: 'shutdown.complete' })
  process.exit(0)
}

process.on('SIGTERM', () => shutdown('SIGTERM'))
process.on('SIGINT',  () => shutdown('SIGINT'))
```

---

## 07 Correlation ID Propagation

**The problem:** A request touches 4 services. Something fails. You have no idea which service, which request, or what the chain looked like.

```typescript
// ✅ Generate at entry point, carry through every hop
import { AsyncLocalStorage } from 'async_hooks'

const storage = new AsyncLocalStorage<{ correlationId: string }>()

// Express middleware
app.use((req, res, next) => {
  const correlationId = req.headers['x-correlation-id'] as string || uuid()
  res.setHeader('x-correlation-id', correlationId)
  storage.run({ correlationId }, next)
})

// Logger always includes it
const logger = {
  info: (data: object) => console.log(JSON.stringify({
    ...data,
    correlationId: storage.getStore()?.correlationId,
    timestamp: new Date().toISOString(),
  }))
}

// Propagate into RabbitMQ messages
channel.publish(exchange, routingKey, Buffer.from(JSON.stringify(payload)), {
  headers: { 'x-correlation-id': storage.getStore()?.correlationId }
})

// Extract in consumer
channel.consume(queue, (msg) => {
  const correlationId = msg.properties.headers['x-correlation-id']
  storage.run({ correlationId }, () => processMessage(msg))
})
```

---

## 08 Circuit Breaker

**The problem:** Payment service goes down. Every order attempt waits 30s for timeout. Thread pool exhausted. Everything else goes down too.

```typescript
// ✅ Circuit breaker — fail fast when downstream is unhealthy
class CircuitBreaker {
  private failures = 0
  private lastFailure = 0
  private state: 'closed' | 'open' | 'half-open' = 'closed'

  constructor(
    private threshold = 5,
    private cooldownMs = 30_000
  ) {}

  async call<T>(fn: () => Promise<T>): Promise<T> {
    if (this.state === 'open') {
      if (Date.now() - this.lastFailure > this.cooldownMs) {
        this.state = 'half-open'
      } else {
        throw new Error('Circuit open — downstream unhealthy, failing fast')
      }
    }
    try {
      const result = await fn()
      this.onSuccess()
      return result
    } catch (err) {
      this.onFailure()
      throw err
    }
  }

  private onSuccess() { this.failures = 0; this.state = 'closed' }
  private onFailure() {
    this.failures++
    this.lastFailure = Date.now()
    if (this.failures >= this.threshold) this.state = 'open'
  }
}

const paymentBreaker = new CircuitBreaker(5, 30_000)
await paymentBreaker.call(() => paymentService.charge(order))
```

---

## 09 Idempotent Consumer

**The problem:** Network blip causes a message to be delivered twice. Order created twice. Customer charged twice.

```typescript
// ✅ Track processed message IDs — skip duplicates
async function processMessage(msg: ConsumeMessage) {
  const messageId = msg.properties.messageId

  // Check if already processed
  const alreadyProcessed = await redis.get(`processed:${messageId}`)
  if (alreadyProcessed) {
    logger.info({ event: 'message.duplicate.skipped', messageId })
    channel.ack(msg) // ack it — we've handled it before
    return
  }

  await processOrder(JSON.parse(msg.content.toString()))

  // Mark as processed with TTL (keep for 24h to catch late duplicates)
  await redis.set(`processed:${messageId}`, '1', 'EX', 86400)
  channel.ack(msg)
}
```

---

## 10 Saga Pattern

**The problem:** Order requires: reserve inventory → charge payment → send confirmation. Payment succeeds, confirmation fails. Now you have a charged customer with no order.

```typescript
// ✅ Saga with compensating transactions
class OrderSaga {
  private completedSteps: string[] = []

  async execute(order: Order) {
    try {
      await this.step('inventory.reserve',
        () => inventoryService.reserve(order),
        () => inventoryService.release(order) // compensate
      )
      await this.step('payment.charge',
        () => paymentService.charge(order),
        () => paymentService.refund(order)    // compensate
      )
      await this.step('confirmation.send',
        () => emailService.sendConfirmation(order),
        () => emailService.sendCancellation(order) // compensate
      )
    } catch (err) {
      logger.error({ event: 'saga.failed', orderId: order.id, failedAt: err.step })
      await this.compensate()
      throw err
    }
  }

  private async step(name: string, action: () => Promise<any>, compensate: () => Promise<any>) {
    await action()
    this.completedSteps.push(name)
    // store compensate fn for rollback
  }

  private async compensate() {
    // run compensating transactions in reverse order
    for (const step of [...this.completedSteps].reverse()) {
      await this.compensations[step]()
    }
  }
}
```

---

## Want these patterns implemented in your system?

Reading patterns is one thing. Retrofitting them into a live production codebase with real constraints is another.

**[→ Book a free 30-min audit at aihowitzer.com](https://aihowitzer.com)**

I'll look at your actual system, identify which patterns are missing, and fix it — fixed-price, no fluff.

---

## License

MIT © [AI Howitzer](https://aihowitzer.com)
