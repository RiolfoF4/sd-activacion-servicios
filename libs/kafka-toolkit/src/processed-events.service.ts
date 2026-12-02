import { Injectable, Logger, type OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { InjectConnection, InjectModel } from '@nestjs/mongoose';
import type { ClientSession, Connection, Model } from 'mongoose';
import { ProcessedEvent } from './processed-event.schema';
import {
  runOnce,
  type ProcessedEventMetadata,
  type RunOnceOutcome,
} from './run-once';

export type { ProcessedEventMetadata, RunOnceOutcome } from './run-once';

/**
 * Idempotencia de consumidores Kafka sobre MongoDB.
 *
 * `runOnce` registra el `eventId` y ejecuta el efecto de negocio en la MISMA
 * transacción (ver `run-once.ts`). Este servicio solo aporta la conexión, el
 * modelo y el consumer group de la app anfitriona.
 */
@Injectable()
export class ProcessedEventsService implements OnModuleInit {
  private readonly logger = new Logger(ProcessedEventsService.name);

  constructor(
    @InjectModel(ProcessedEvent.name)
    private readonly processedEventModel: Model<ProcessedEvent>,

    @InjectConnection()
    private readonly connection: Connection,

    private readonly config: ConfigService,
  ) {}

  async onModuleInit(): Promise<void> {
    // El índice único tiene que existir antes de consumir el primer evento.
    await this.processedEventModel.init();
  }

  /**
   * Chequeo barato previo. Sirve para evitar trabajo caro (por ejemplo, una
   * espera simulada) cuando el evento ya se procesó. No reemplaza al insert
   * único: entre el chequeo y la transacción el evento puede procesarse igual.
   */
  async hasProcessed(eventId: string): Promise<boolean> {
    const exists = await this.processedEventModel.exists({ eventId });
    return exists !== null;
  }

  async runOnce<T>(
    metadata: ProcessedEventMetadata,
    effect: (session: ClientSession) => Promise<T>,
  ): Promise<RunOnceOutcome<T>> {
    return runOnce(
      {
        model: this.processedEventModel,
        connection: this.connection,
        consumerGroup: this.config.get<string>('KAFKA_GROUP_ID') ?? 'unknown',
        logger: this.logger,
      },
      metadata,
      effect,
    );
  }
}
