import { Injectable, Logger, type OnModuleDestroy } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { Kafka, logLevel, type Producer } from 'kafkajs';
import type { DlqRecord } from './dlq';

/**
 * Publica el mensaje original en `<topic>.dlq`.
 *
 * Usa un productor propio (kafkajs directo) para no depender del `ClientKafka`
 * de cada app: notification-service no tenía productor y así los cuatro
 * consumidores comparten el mismo camino. `allowAutoTopicCreation: false`
 * respeta la política del repo: si la DLQ no existe, falla ruidosamente en vez
 * de crear un topic fantasma de 1 partición.
 */
@Injectable()
export class DlqPublisherService implements OnModuleDestroy {
  private readonly logger = new Logger(DlqPublisherService.name);
  private readonly kafka: Kafka;
  private producerPromise: Promise<Producer> | null = null;

  constructor(config: ConfigService) {
    const clientId = config.get<string>('KAFKA_CLIENT_ID') ?? 'poc-consumer';
    const brokers = (config.getOrThrow<string>('KAFKA_BROKERS') ?? '')
      .split(',')
      .map((broker) => broker.trim())
      .filter((broker) => broker.length > 0);

    this.kafka = new Kafka({
      // Sufijo propio: el productor no comparte clientId con el consumidor.
      clientId: `${clientId}-dlq`,
      brokers,
      logLevel: logLevel.ERROR,
    });
  }

  async publish(record: DlqRecord): Promise<void> {
    const producer = await this.getProducer();
    await producer.send(record);
  }

  async onModuleDestroy(): Promise<void> {
    if (!this.producerPromise) return;

    const producer = await this.producerPromise.catch(() => null);
    this.producerPromise = null;
    await producer?.disconnect().catch(() => undefined);
  }

  // Conexión perezosa: el productor se conecta recién cuando hay algo que
  // mandar a la DLQ, no al arrancar la app.
  private getProducer(): Promise<Producer> {
    if (!this.producerPromise) {
      this.producerPromise = this.connect();
    }
    return this.producerPromise;
  }

  private async connect(): Promise<Producer> {
    const producer = this.kafka.producer({ allowAutoTopicCreation: false });
    await producer.connect();
    this.logger.log('Productor de DLQ conectado');
    return producer;
  }
}
