import { describe, it, expect } from '@jest/globals';
import { validateIncomingEvent, ValidationError } from '../../../src/events/model.js';

describe('validateIncomingEvent', () => {
  const valid = {
    eventId: 'evt-001',
    accessPointId: 'ap-main-1',
    type: 'PASS',
    occurredAt: '2026-11-28T10:00:00.000Z',
    payload: { door: 1 },
  };

  it('принимает корректно сформированное событие', () => {
    expect(validateIncomingEvent(valid)).toEqual(valid);
  });

  it('отклоняет тело, не являющееся объектом', () => {
    expect(() => validateIncomingEvent('string')).toThrow(ValidationError);
    expect(() => validateIncomingEvent('string')).toThrow('body');
  });

  it('отклоняет отсутствующий eventId', () => {
    expect(() => validateIncomingEvent({ ...valid, eventId: undefined })).toThrow('eventId');
  });

  it('отклоняет eventId длиннее 64', () => {
    expect(() => validateIncomingEvent({ ...valid, eventId: 'x'.repeat(65) })).toThrow('eventId');
  });

  it('отклоняет eventId с недопустимыми символами', () => {
    expect(() => validateIncomingEvent({ ...valid, eventId: 'evt 001' })).toThrow('eventId');
  });

  it('отклоняет пустой accessPointId', () => {
    expect(() => validateIncomingEvent({ ...valid, accessPointId: '' })).toThrow('accessPointId');
  });

  it('отклоняет type с недопустимыми символами', () => {
    expect(() => validateIncomingEvent({ ...valid, type: 'PASS-DOOR' })).toThrow('type');
  });

  it('отклоняет occurredAt не в формате ISO', () => {
    expect(() => validateIncomingEvent({ ...valid, occurredAt: 'not-a-date' })).toThrow('occurredAt');
  });

  it('отклоняет payload размером более 8192 байт', () => {
    const big = { ...valid, payload: { blob: 'x'.repeat(8193) } };
    expect(() => validateIncomingEvent(big)).toThrow('payload');
  });

  it('по умолчанию payload = {} при отсутствии', () => {
    const { payload, ...rest } = valid;
    expect(validateIncomingEvent(rest).payload).toEqual({});
  });
});