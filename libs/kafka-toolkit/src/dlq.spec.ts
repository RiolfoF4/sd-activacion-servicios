import {
  buildDlqRecord,
  DLQ_HEADERS,
  dlqTopicFor,
  MAX_DLQ_REASON_LENGTH,
} from './dlq';

const failedAt = new Date('2026-12-02T03:00:00.000Z');

function build(overrides: Partial<Parameters<typeof buildDlqRecord>[0]> = {}) {
  return buildDlqRecord({
    topic: 'billing.events',
    partition: 2,
    offset: '17',
    consumerGroup: 'activation-api',
    eventId: 'evt-1',
    eventType: 'BillingAccountCreated',
    attempts: 4,
    error: new Error('Cast to string failed'),
    message: {
      key: Buffer.from('cliente-1'),
      value: Buffer.from('{"eventId":"evt-1"}'),
      headers: { 'x-original': 'si' },
    },
    failedAt,
    ...overrides,
  });
}

describe('buildDlqRecord', () => {
  it('publica en <topic>.dlq conservando key, value y headers originales', () => {
    const record = build();

    expect(record.topic).toBe('billing.events.dlq');
    expect(dlqTopicFor('activation.requested')).toBe(
      'activation.requested.dlq',
    );

    const [message] = record.messages;
    expect(message.key?.toString()).toBe('cliente-1');
    expect(message.value?.toString()).toBe('{"eventId":"evt-1"}');
    expect(message.headers['x-original']).toBe('si');
  });

  it('agrega los headers que ubican el mensaje y el grupo que falló', () => {
    const headers = build().messages[0].headers;

    expect(headers[DLQ_HEADERS.reason]).toBe('Cast to string failed');
    expect(headers[DLQ_HEADERS.errorName]).toBe('Error');
    expect(headers[DLQ_HEADERS.originTopic]).toBe('billing.events');
    expect(headers[DLQ_HEADERS.originPartition]).toBe('2');
    expect(headers[DLQ_HEADERS.originOffset]).toBe('17');
    expect(headers[DLQ_HEADERS.consumerGroup]).toBe('activation-api');
    expect(headers[DLQ_HEADERS.attempts]).toBe('4');
    expect(headers[DLQ_HEADERS.eventId]).toBe('evt-1');
    expect(headers[DLQ_HEADERS.eventType]).toBe('BillingAccountCreated');
    expect(headers[DLQ_HEADERS.failedAt]).toBe('2026-12-02T03:00:00.000Z');
  });

  it('recorta un motivo demasiado largo', () => {
    const reason = 'x'.repeat(MAX_DLQ_REASON_LENGTH + 50);

    const headers = build({ error: new Error(reason) }).messages[0].headers;

    expect(String(headers[DLQ_HEADERS.reason])).toHaveLength(
      MAX_DLQ_REASON_LENGTH + 1,
    );
  });

  it('funciona con errores que no son Error', () => {
    const headers = build({ error: 'texto plano' }).messages[0].headers;

    expect(headers[DLQ_HEADERS.reason]).toBe('texto plano');
    expect(headers[DLQ_HEADERS.errorName]).toBe('Error');
  });

  it('serializa el value que Nest ya parseó (objeto) y la key string', () => {
    // Es lo que entrega KafkaContext.getMessage(): Nest parsea el JSON antes
    // de llamar al handler, así que el value llega como objeto.
    const record = build({
      message: {
        key: 'cliente-1',
        value: { eventId: 'evt-1', payload: { planId: 'PLAN-1' } },
        headers: {},
      },
    });

    expect(record.messages[0].value).toBe(
      '{"eventId":"evt-1","payload":{"planId":"PLAN-1"}}',
    );
    expect(record.messages[0].key).toBe('cliente-1');
  });

  it('un mensaje sin value viaja como null', () => {
    const record = build({ message: { key: 'cliente-1' } });

    expect(record.messages[0].value).toBeNull();
    expect(record.messages[0].key).toBe('cliente-1');
  });
});
