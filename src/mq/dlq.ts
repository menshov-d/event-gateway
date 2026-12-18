import { type Mq } from './connection.js';
import { INBOUND_DLQ_QUEUE, INBOUND_QUEUE } from './topology.js';

// Re-drive: возвращает до `limit` сообщений из DLQ обратно во входную очередь
// `events.inbound` для повторной обработки — например, после устранения причины
// сбоя (был недоступен БД/зависимость). Возвращает число фактически перенесённых
// сообщений.
//
// Использует выделенный служебный канал mq.reports (не consumer), чтобы не
// мешать потоку чтения/ack консьюмера.
export async function redriveDlq(mq: Mq, limit: number): Promise<number> {
    const channel = mq.reports;
    let moved = 0;
    for (let i = 0; i < limit; i++) {
        const msg = await channel.get(INBOUND_DLQ_QUEUE, { noAck: false });
        if (!msg) break;
        channel.sendToQueue(INBOUND_QUEUE, msg.content, {
            persistent: true,
            contentType: msg.properties.contentType,
            messageId: msg.properties.messageId,
            headers: msg.properties.headers,
        });
        channel.ack(msg);
        moved++;
    }
    return moved;
}
